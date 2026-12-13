"""基准备份的断点续传。

要验证的承诺只有一条：**中断之后接着收，得到的数据文件与一次收完逐字节
相同**，而且续传只发生在同一份快照上——主库换了快照（或服务重启过）时
必须整份重传，不能把两份快照拼成一个"看起来完整"的文件。

续传的身份是服务端下发的**快照 token**。这一点是踩坑换来的：最初用
``checkpoint_lsn`` 判断"是不是同一份快照"，而 ``snapshot_file`` 每次调用
都会先跑一次 checkpoint，``checkpoint_lsn`` 因此每次都会前进（库完全没变
也一样），判据永远为 false，续传永远不命中。测试里因此专门钉了一条
"新快照必须整份重传"。

为什么这条值得单独钉：基准备份是整个复制链里唯一"整份数据文件"级别的
传输，一个 TB 级的副本中断一次就要从头再传，代价是线性时间；但续传做错
比不做更危险（拼出坏文件、把未校验的前缀当已确认），所以既要证明它省了
字节，也要证明它没省掉正确性。
"""

from __future__ import annotations

import os

from lumendb.engine.database import Database
from lumendb.errors import StorageError
from lumendb.replication import WALClient, WALServer


def _make_primary(tmp_path):
    primary = Database(tmp_path / "primary", checkpoint_wal_bytes=0)
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)")
    for i in range(60):
        primary.execute_one(f"INSERT INTO t VALUES ({i}, 'padding-for-size-{i}')")
    return primary


def _cached_token(server) -> str:
    """服务端当前缓存的那份快照的 token——真实中断时进度文件里就是它。"""
    token = server._snapshot_token
    assert token is not None, "服务端没有缓存快照，无法模拟中断"
    return token


def _snapshot_bytes(server) -> bytes:
    """服务端缓存里那份快照的字节——也就是客户端这一轮应该收到的内容。

    不能拿"上一次备份得到的文件"当期望值：``snapshot_file`` 每次都先
    checkpoint，``checkpoint_lsn`` 每次都会前进，连库完全没变时两次快照
    也差在头部那个字段上。所以**任何两份独立快照都不会逐字节相同**，
    只有"续传复用同一份缓存"才谈得上逐字节相等。
    """
    snapshot = server._snapshot
    assert snapshot is not None
    with open(snapshot["path"], "rb") as fh:
        return fh.read()


def _interrupt(target, full: bytes, cut: int, token: str) -> None:
    """把"传到一半断了"落成现场：part 文件 + 带快照 token 的进度文件。"""
    part = target.with_name(target.name + ".part")
    sidecar = target.with_name(target.name + ".part.progress")
    part.write_bytes(full[:cut])
    sidecar.write_text(f"{token} {cut} 0", encoding="utf-8")


class TestResumableBaseBackup:
    def test_resume_receives_only_the_tail(self, tmp_path):
        """中断后接着收：只补剩余字节，结果与一次收完逐字节相同。"""
        primary = _make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            client = WALClient(server.host, server.port)
            target = tmp_path / "base.data"
            base_lsn = client.backup_to(target)
            full = target.read_bytes()
            token = _cached_token(server)

            target.unlink()
            half = len(full) // 2
            _interrupt(target, full, half, token)

            resumed = WALClient(server.host, server.port)
            again = resumed.backup_to(target, resume=True)
            assert again == base_lsn
            assert resumed.last_backup_resume_ok is True
            assert resumed.last_backup_resume_offset == half
            assert resumed.last_backup_total_bytes == len(full)
            # 只收到了后半段，不是整份。
            assert resumed.last_backup_received_bytes == len(full) - half
            assert target.read_bytes() == full
            assert not (tmp_path / "base.data.part").exists()
            assert not (tmp_path / "base.data.part.progress").exists()
        finally:
            server.stop()
            primary.close()

    def test_resume_is_refused_when_the_snapshot_changed(self, tmp_path):
        """主库换了快照（有新提交 → 重新拷一份）后，旧前缀不再属于它：整份重传。"""
        primary = _make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            client = WALClient(server.host, server.port)
            target = tmp_path / "base.data"
            base_lsn = client.backup_to(target)
            full = target.read_bytes()
            old_token = _cached_token(server)
            target.unlink()

            # 主库继续提交，并把旧快照从缓存里顶掉（下一次备份才会发生，
            # 这里先制造"缓存里的 token 已经变了"）。
            for i in range(100, 140):
                primary.execute_one(f"INSERT INTO t VALUES ({i}, 'later-{i}')")
            WALClient(server.host, server.port).backup_to(tmp_path / "newer.data")
            assert _cached_token(server) != old_token

            _interrupt(target, full, len(full) // 2, old_token)

            resumed = WALClient(server.host, server.port)
            new_lsn = resumed.backup_to(target, resume=True)
            assert new_lsn > base_lsn
            # 主库不接受旧 token 的续传。
            assert resumed.last_backup_resume_ok is False
            assert resumed.last_backup_resume_offset == 0
            assert resumed.last_backup_received_bytes == len(target.read_bytes())
            # 结果必须是"新快照的完整内容"，不是旧前缀 + 新尾巴。
            assert target.read_bytes() == _snapshot_bytes(server)
        finally:
            server.stop()
            primary.close()

    def test_progress_file_bounds_trust_the_recorded_offset(self, tmp_path):
        """文件比进度多出半块时，从进度说的位置续，不把半块当已确认。

        崩在 ``write()`` 与写进度之间时 part 会比进度长。按文件大小续会
        让服务端跳过那半块——半块本身没校验过（CRC 是按块算的），跳过后
        文件中间就少一截且没人发现。所以续传点只认进度文件。
        """
        primary = _make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            target = tmp_path / "base.data"
            WALClient(server.host, server.port).backup_to(target)
            full = target.read_bytes()
            token = _cached_token(server)
            target.unlink()

            quarter = len(full) // 4
            part = target.with_name("base.data.part")
            sidecar = target.with_name("base.data.part.progress")
            # 文件里写了半份，但进度只认了 1/4。
            part.write_bytes(full[: quarter * 2])
            sidecar.write_text(f"{token} {quarter} 0", encoding="utf-8")

            client = WALClient(server.host, server.port)
            client.backup_to(target, resume=True)
            assert client.last_backup_resume_offset == quarter
            assert target.read_bytes() == full
        finally:
            server.stop()
            primary.close()

    def test_corrupt_progress_file_falls_back_to_a_full_copy(self, tmp_path):
        """进度文件坏掉时退化成整份重传，而不是猜一个偏移。"""
        primary = _make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            target = tmp_path / "base.data"
            WALClient(server.host, server.port).backup_to(target)
            full = target.read_bytes()
            target.unlink()

            part = target.with_name("base.data.part")
            sidecar = target.with_name("base.data.part.progress")
            part.write_bytes(full[: len(full) // 3])
            sidecar.write_text("not-a-token", encoding="utf-8")

            client = WALClient(server.host, server.port)
            client.backup_to(target, resume=True)
            assert client.last_backup_resume_offset == 0
            assert client.last_backup_received_bytes == len(full)
            assert target.read_bytes() == _snapshot_bytes(server)
        finally:
            server.stop()
            primary.close()

    def test_resume_off_by_default_leaves_no_part_files(self, tmp_path):
        """默认不开续传：正常路径不留残片；没有残片时 resume=True 也等价于整份收。"""
        primary = _make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            target = tmp_path / "base.data"
            WALClient(server.host, server.port).backup_to(target)
            part = target.with_name("base.data.part")
            sidecar = target.with_name("base.data.part.progress")
            # 正常路径本来就不留残片。
            assert not part.exists()
            assert not sidecar.exists()
            # 没有残片时 resume=True 也等价于整份收。
            client = WALClient(server.host, server.port)
            client.backup_to(target, resume=True)
            assert client.last_backup_resume_ok is False
            assert client.last_backup_resume_offset == 0
        finally:
            server.stop()
            primary.close()

    def test_resume_failure_keeps_the_pieces_for_the_next_attempt(self, tmp_path):
        """resume=True 失败时保留残片与进度，下一次才续得上。"""
        primary = _make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            target = tmp_path / "base.data"
            WALClient(server.host, server.port).backup_to(target)
            full = target.read_bytes()
            token = _cached_token(server)
            target.unlink()
            _interrupt(target, full, len(full) // 2, token)

            # 用坏端口模拟"连不上"：失败但不清残片。
            broken = WALClient("127.0.0.1", 1, timeout=0.2)
            try:
                broken.backup_to(target, resume=True)
            except (OSError, StorageError):
                pass
            else:  # pragma: no cover - 坏端口不该成功
                raise AssertionError("连不上主库却报告成功")
            assert (tmp_path / "base.data.part").exists()
            assert (tmp_path / "base.data.part.progress").exists()

            # 换了新快照也一样：残片还在，续传请求会带着旧 token 过去。
            resumed = WALClient(server.host, server.port)
            resumed.backup_to(target, resume=True)
            assert resumed.last_backup_resume_ok is True
            assert target.read_bytes() == full
        finally:
            server.stop()
            primary.close()

    def test_resumed_file_opens_as_a_replica(self, tmp_path):
        """续传拼出来的文件必须真的能当副本打开并读到数据。"""
        primary = _make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            target = tmp_path / "base.data"
            WALClient(server.host, server.port).backup_to(target)
            full = target.read_bytes()
            token = _cached_token(server)
            target.unlink()
            cut = len(full) // 2
            _interrupt(target, full, cut, token)

            WALClient(server.host, server.port).backup_to(target, resume=True)
            replica_dir = tmp_path / "replica"
            replica_dir.mkdir()
            target.rename(replica_dir / "lumendb.data")
            db = Database(replica_dir, read_only=True, checkpoint_wal_bytes=0)
            try:
                assert db.execute_one("SELECT COUNT(*) FROM t").rows == [(60,)]
            finally:
                db.close()
        finally:
            server.stop()
            primary.close()

    def test_snapshot_cache_keeps_only_one_copy(self, tmp_path):
        """缓存只留一份：新快照顶掉旧的，旧临时文件被删掉。"""
        primary = _make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            target = tmp_path / "base.data"
            WALClient(server.host, server.port).backup_to(target)
            first = server._snapshot
            assert first is not None
            first_path = first["path"]

            WALClient(server.host, server.port).backup_to(tmp_path / "second.data")
            second = server._snapshot
            assert second is not None
            assert second["token"] != first["token"]
            assert not os.path.exists(first_path)
        finally:
            server.stop()
            primary.close()
            # stop() 把最后那份也收走。
            assert not os.path.exists(second["path"])


class TestSnapshotIdentityAcrossRestarts:
    def test_server_restart_forces_a_full_copy(self, tmp_path):
        """服务端重启后缓存没了：旧 token 不被认，整份重传。

        这条是"宁可多传，不能拼"的直接证据——重启前后的两份快照字节不同
        （checkpoint_lsn 前进），把旧前缀接上去就是坏文件。
        """
        primary = _make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            target = tmp_path / "base.data"
            WALClient(server.host, server.port).backup_to(target)
            full = target.read_bytes()
            old_token = _cached_token(server)
            target.unlink()
        finally:
            server.stop()

        server = WALServer(primary).start()
        try:
            _interrupt(target, full, len(full) // 2, old_token)
            client = WALClient(server.host, server.port)
            client.backup_to(target, resume=True)
            assert client.last_backup_resume_ok is False
            assert client.last_backup_received_bytes == len(target.read_bytes())
            assert target.read_bytes() == _snapshot_bytes(server)
        finally:
            server.stop()
            primary.close()


class TestRejoinResume:
    def test_rejoin_resumes_a_half_finished_download(self, tmp_path):
        """目录里只有半份下载时不归档，接着收完。"""
        from lumendb.replication import Replica

        primary = _make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            full = tmp_path / "base.data"
            WALClient(server.host, server.port).backup_to(full)
            data = full.read_bytes()
            token = _cached_token(server)
            full.unlink()

            target = tmp_path / "replica"
            target.mkdir()
            _interrupt(target / "lumendb.data", data, len(data) // 2, token)

            replica, archived = Replica.rejoin_from_server(
                server.host, server.port, target, resume=True
            )
            try:
                assert archived is None
                assert (target / "lumendb.data").read_bytes() == data
            finally:
                replica.close()
        finally:
            server.stop()
            primary.close()

    def test_rejoin_without_resume_still_archives(self, tmp_path):
        """不开续传时半份下载照样归档——保持原来的"重新加入必须全量"语义。"""
        from lumendb.replication import Replica

        primary = _make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            full = tmp_path / "base.data"
            WALClient(server.host, server.port).backup_to(full)
            data = full.read_bytes()
            full.unlink()

            target = tmp_path / "replica"
            target.mkdir()
            (target / "lumendb.data.part").write_bytes(data[:100])

            replica, archived = Replica.rejoin_from_server(
                server.host, server.port, target
            )
            try:
                assert archived is not None
                assert (archived / "lumendb.data.part").exists()
                assert (target / "lumendb.data").exists()
            finally:
                replica.close()
        finally:
            server.stop()
            primary.close()
