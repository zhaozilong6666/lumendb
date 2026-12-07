"""重建（rebase）在"数据文件已换 / 未换"两个窗口崩溃：恢复后必须能继续追。

这块的写序是：

    写 rebase.intent → 原子替换数据文件 → 替换账本 → 重开 → 写 marker → 删 intent

两个崩溃窗口的后果完全不同：

* **换文件之前**崩：数据文件还是旧的，断点也不动 → 重放是幂等的，试一次就好；
* **换文件之后、写 marker 之前**崩：数据文件是新的（已经到 ``checkpoint_lsn``），
  而 marker 还停在旧值。此时若主库已经把中间那段 WAL 回收掉——而重建本来就是
  为了绕开"WAL 被回收"——副本会卡死在"取不到那条记录"上，除非它能自己认出
  "数据文件已经是新的"。

判定"到底换没换"不能看 `meta.checkpoint_lsn`（主库不跑 checkpoint 时它不推进，
实测踩过），只能看 ``lumendb.data.rebase.tmp`` 还在不在：``atomic_replace``
成功会把 staged 文件吃掉。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.integrity import check_open_database
from lumendb.replication.replica import Replica
from lumendb.replication.wal_stream import WALServer


def _setup(tmp_path):
    primary = Database(tmp_path / "primary")
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    for i in range(60):
        primary.execute_one(f"INSERT INTO t VALUES ({i})")
    server = WALServer(primary, slot_dir=tmp_path / "slots").start()
    replica = Replica.bootstrap_from_server(
        server.host, server.port, tmp_path / "replica", replica_id="r1"
    )
    return primary, server, replica


def _drop_in_memory(replica) -> None:
    """模拟进程被杀：不刷页、不写 marker，直接放掉句柄与目录锁。"""
    db = replica.db
    for page_id in list(getattr(db.bp, "_dirty", ())):
        db.bp._dirty.discard(page_id)
    try:
        db.wal._pending.clear()  # type: ignore[union-attr]
    except Exception:
        pass
    try:
        if not db.disk._fh.closed:
            db.disk._fh.close()
    except Exception:
        pass
    try:
        wal_fh = getattr(db.wal, "_fh", None)
        if wal_fh is not None:
            wal_fh.close()
    except Exception:
        pass
    try:
        db.disk._lock.release()
    except Exception:
        pass


def test_crash_after_data_swap_heals_and_resumes(tmp_path):
    """换完数据文件、还没来得及写 marker 就崩：重启必须认出镜像并抬高断点。"""
    primary, server, replica = _setup(tmp_path)
    try:
        for i in range(60, 80):
            primary.execute_one(f"INSERT INTO t VALUES ({i})")
        replica.replicate_from_server(server.host, server.port, replica_id="r1")
        assert replica.execute_one("SELECT count(*) FROM t").rows == [(80,)]
        stale_applied = replica.applied_lsn

        for i in range(80, 100):
            primary.execute_one(f"INSERT INTO t VALUES ({i})")
        # 主库 checkpoint 回收旧 WAL：这正是"必须重建"的那种局面——自愈之后
        # 副本不该再去要这段已经不存在的记录。
        primary.checkpoint()

        original = Replica._write_marker

        def boom(self):
            raise RuntimeError("power cut before marker")

        Replica._write_marker = boom
        try:
            with pytest.raises(RuntimeError):
                replica.rebase_from_server(server.host, server.port, replica_id="r1")
        finally:
            Replica._write_marker = original

        # 现场：数据文件已经换成新镜像，marker 还停在旧值，staged 已被 rename 吃掉。
        assert (tmp_path / "replica" / "rebase.intent").exists()
        assert not (tmp_path / "replica" / "lumendb.data.rebase.tmp").exists()
        assert (tmp_path / "replica" / "replica.lsn").read_text().split()[0] == str(
            stale_applied
        )
        _drop_in_memory(replica)

        resumed = Replica(tmp_path / "replica")
        try:
            assert resumed.recovered_from_rebase, "没有认出'数据镜像已是新的'"
            assert resumed.applied_lsn > stale_applied
            assert resumed.execute_one("SELECT count(*) FROM t").rows == [(100,)]
            # 自愈之后还能继续追（不需要主库那段被回收的 WAL）。
            for i in range(100, 110):
                primary.execute_one(f"INSERT INTO t VALUES ({i})")
            resumed.replicate_from_server(server.host, server.port, replica_id="r1")
            assert resumed.execute_one("SELECT count(*) FROM t").rows == [(110,)]
            report = check_open_database(resumed.db)
            assert report.ok, [f.detail for f in report.findings]
        finally:
            resumed.db.close()
    finally:
        server.stop()
        primary.close()


def test_crash_before_data_swap_keeps_checkpoint_and_retries(tmp_path):
    """换文件之前崩：数据文件还是旧的，断点不能动，重试一次就该成功。"""
    primary, server, replica = _setup(tmp_path)
    try:
        for i in range(60, 80):
            primary.execute_one(f"INSERT INTO t VALUES ({i})")
        replica.replicate_from_server(server.host, server.port, replica_id="r1")
        applied_before = replica.applied_lsn

        for i in range(80, 90):
            primary.execute_one(f"INSERT INTO t VALUES ({i})")

        from lumendb.replication import _atomic

        original = _atomic.atomic_replace

        def fail_on_data(src, dst, **kwargs):
            if str(dst).endswith("lumendb.data"):
                raise RuntimeError("power cut before swap")
            return original(src, dst, **kwargs)

        # rebase 里用的是 `from ._atomic import atomic_replace`，改模块属性不生效，
        # 所以直接改 replica 模块里的名字。
        import lumendb.replication.replica as replica_module

        replica_module.atomic_replace = fail_on_data
        try:
            with pytest.raises(RuntimeError):
                replica.rebase_from_server(server.host, server.port, replica_id="r1")
        finally:
            replica_module.atomic_replace = original

        assert (tmp_path / "replica" / "lumendb.data.rebase.tmp").exists()
        _drop_in_memory(replica)

        resumed = Replica(tmp_path / "replica")
        try:
            assert not resumed.recovered_from_rebase
            assert resumed.applied_lsn == applied_before, "没换文件就不该抬高断点"
            assert resumed.execute_one("SELECT count(*) FROM t").rows == [(80,)]
            # 重试一次重建，这次让它成功。
            resumed.rebase_from_server(server.host, server.port, replica_id="r1")
            assert resumed.execute_one("SELECT count(*) FROM t").rows == [(90,)]
        finally:
            resumed.db.close()
    finally:
        server.stop()
        primary.close()


def test_clean_incremental_rebase_keeps_indexes_consistent(tmp_path):
    """**不崩溃**的增量重建也必须产出可用副本——点查得到、结构干净。

    这条是实测踩出来的产品 bug：B+ 树页的 ``pageLSN`` 被整页赋值覆盖回旧值
    （新页永远是 0），于是"只传 pageLSN > base_lsn 的页"的增量备份**整片跳过
    索引页**。重建后的副本：顺序扫描能扫到行，走索引点查查不到——
    `test_crash_after_data_swap_heals_and_resumes` 里 fsck 报的就是这个。
    """
    primary, server, replica = _setup(tmp_path)
    try:
        for i in range(60, 80):
            primary.execute_one(f"INSERT INTO t VALUES ({i})")
        replica.replicate_from_server(server.host, server.port, replica_id="r1")
        for i in range(80, 100):
            primary.execute_one(f"INSERT INTO t VALUES ({i})")

        replica.rebase_from_server(server.host, server.port, replica_id="r1")

        assert replica.execute_one("SELECT count(*) FROM t").rows == [(100,)]
        # 点查（走主键索引）必须能看到新行
        assert replica.execute_one("SELECT id FROM t WHERE id = 90").rows == [(90,)]
        assert replica.execute_one("SELECT id FROM t WHERE id = 85").rows == [(85,)]
        report = check_open_database(replica.db)
        assert report.ok, [f.detail for f in report.findings]
    finally:
        server.stop()
        primary.close()
