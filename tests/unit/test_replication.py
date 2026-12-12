"""只读副本的物理 WAL 应用测试。"""

from __future__ import annotations

import base64
import shutil
import threading
import time

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError, RedirectError, StorageError, TransactionError
from lumendb.replication import (
    PromotionFence,
    Replica,
    ReplicationMonitor,
    WALClient,
    WALServer,
)
from lumendb.replication.wal_stream import (
    _crc32,
    _decode_blob,
    _record_from_json,
    _record_to_json,
)
from lumendb.storage.commit_ledger import CommitLedger
from lumendb.storage.pager import DiskManager
from lumendb.storage.page import PageType
from lumendb.storage.wal import LogRecord, LogType


def make_primary(tmp_path):
    return Database(tmp_path / "primary", checkpoint_wal_bytes=0)


class TestReplicationWalStream:
    def test_record_crc_roundtrip_and_legacy_record(self):
        rec = LogRecord(10, 3, LogType.UPDATE, b"before/after")
        payload = _record_to_json(rec)
        assert _record_from_json(payload) == rec

        # 旧 WAL 记录 has_crc=False；复制到接收端后仍应保留旧编码长度。
        old = LogRecord(10, 3, LogType.UPDATE, b"before/after", has_crc=False)
        old_payload = _record_to_json(old)
        decoded_old = _record_from_json(old_payload)
        assert decoded_old == old
        assert decoded_old.has_crc is False

        # 旧版服务端不带 crc 字段时仍兼容。
        legacy = dict(payload)
        legacy.pop("crc")
        assert _record_from_json(legacy) == rec

        # 更老的服务端连 has_crc 都没有：不能默认成 True，否则本地重编码
        # 会多出 4 字节 CRC，破坏与后续记录的 LSN 连续性。
        older = LogRecord(10, 3, LogType.UPDATE, b"before/after", has_crc=False)
        bare = {
            "type": "record",
            "lsn": older.lsn,
            "xid": older.xid,
            "rtype": int(older.rtype),
            "payload": base64.b64encode(older.payload).decode("ascii"),
        }
        decoded_bare = _record_from_json(bare)
        assert decoded_bare.has_crc is False
        assert len(decoded_bare.encode()) == len(older.encode())

    def test_record_crc_rejects_a_corrupted_network_payload(self):
        rec = LogRecord(10, 3, LogType.UPDATE, b"before/after")
        payload = _record_to_json(rec)
        corrupted = dict(payload)
        corrupted["payload"] = base64.b64encode(b"tampered").decode("ascii")
        with pytest.raises(StorageError, match="CRC"):
            _record_from_json(corrupted)

    def test_transfer_blob_crc_rejects_a_corrupted_page(self):
        raw = b"\x00" * 4096
        good = {
            "data": base64.b64encode(raw).decode("ascii"),
            "crc": _crc32(raw),
        }
        assert _decode_blob(good, what="page") == raw
        bad = dict(good, crc=(good["crc"] ^ 0xFFFFFFFF))
        with pytest.raises(StorageError, match="CRC"):
            _decode_blob(bad, what="page")


class TestReplica:
    def test_replica_refuses_a_corrupted_marker(self, tmp_path):
        path = tmp_path / "replica"
        path.mkdir()
        (path / "replica.lsn").write_text("garbage", encoding="utf-8")
        with pytest.raises(StorageError, match="进度文件损坏"):
            Replica(path)

    def test_disk_manager_ensure_page_extends_with_free_pages(self, tmp_path):
        dm = DiskManager(tmp_path / "lumendb.data")
        try:
            dm.ensure_page(4)
            assert dm.num_pages == 5
            assert dm.meta.next_page_id >= 5
            page = dm.read_page(4)
            assert page[0] == 0  # PageType.FREE
        finally:
            dm.close()

    def test_replica_rejects_a_gap_in_the_wal_stream(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        try:
            base = replica.applied_lsn
            first = LogRecord(base + 1, 7, LogType.BEGIN, b"")
            replica.apply([first])
            gap = LogRecord(first.lsn + 500, 7, LogType.COMMIT, b"")
            with pytest.raises(StorageError, match="不连续"):
                replica.apply([gap])
            assert replica.applied_lsn == first.lsn
        finally:
            replica.db.close()
            primary.close()

    def test_bootstrap_apply_and_read_only(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        primary.execute_one("INSERT INTO t VALUES (1, 'a'), (2, 'b')")

        replica = Replica.bootstrap(primary, tmp_path / "replica")
        assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(2,)]
        with pytest.raises(NotSupportedError, match="只读副本拒绝写入"):
            replica.execute_one("INSERT INTO t VALUES (3, 'c')")

        primary.execute_one("INSERT INTO t VALUES (3, 'c')")
        assert replica.lag_lsn(primary) > 0
        applied = replica.apply_from_primary(primary)
        assert applied > 0
        assert replica.lag_lsn(primary) == 0
        assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(3,)]
        primary.close()
        replica.db.close()

    def test_apply_new_pages_after_checkpoint(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        for i in range(100):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'before-{i}')")
        replica = Replica.bootstrap(primary, tmp_path / "replica")

        for i in range(100, 220):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'after-{i}')")
        replica.apply_from_primary(primary)
        assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(220,)]
        primary.close()
        replica.db.close()

    def test_apply_new_pages_without_primary_page_fallback(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        for i in range(120):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'v{i}')")
        records = list(primary.wal.iter_records(replica.applied_lsn + 1))
        assert replica.apply(records, primary=None) > 0
        assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(120,)]
        primary.close()
        replica.db.close()

    def test_replication_stream_requires_token(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        server = WALServer(primary, token="s3cret").start()
        replica = None
        try:
            with pytest.raises(StorageError, match="认证"):
                WALClient(server.host, server.port).status()
            replica = Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / "replica", token="s3cret"
            )
            primary.execute_one("INSERT INTO t VALUES (1)")
            assert (
                replica.replicate_from_server(
                    server.host,
                    server.port,
                    token="s3cret",
                )
                > 0
            )
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(1,)]
        finally:
            if replica is not None:
                replica.db.close()
            server.stop()
            primary.close()

    def test_redirect_points_client_to_new_primary(self, tmp_path):
        primary_one = make_primary(tmp_path)
        primary_two = Database(tmp_path / "primary2", checkpoint_wal_bytes=0)
        primary_two.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        primary_two.execute_one("INSERT INTO t VALUES (1)")
        target = WALServer(primary_two).start()
        redirect = WALServer(
            primary_one, redirect_to=(target.host, target.port)
        ).start()
        try:
            with pytest.raises(RedirectError) as caught:
                WALClient(redirect.host, redirect.port).status()
            assert (caught.value.host, caught.value.port) == (
                target.host,
                target.port,
            )
            status = WALClient(target.host, target.port).status()
            assert status["current_lsn"] > 0
        finally:
            redirect.stop()
            target.stop()
            primary_one.close()
            primary_two.close()

    def test_backup_stream_auto_acks_new_slot(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        primary.execute_one("INSERT INTO t VALUES (1)")
        slots = tmp_path / "slots"
        server = WALServer(primary, slot_dir=slots).start()
        try:
            from lumendb.replication.wal_stream import WALClient

            base = WALClient(
                server.host, server.port, replica_id="new-replica"
            ).backup_to(tmp_path / "base.data")
            assert (slots / "new-replica.confirmed").exists()
            assert primary.wal.retain_lsn == base
        finally:
            server.stop()
            primary.close()

    def test_incremental_rebase_after_wal_gap(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        for i in range(100):
            primary.execute_one(f"INSERT INTO t VALUES ({i})")
        server = WALServer(primary, slot_dir=tmp_path / "slots").start()
        replica = None
        try:
            replica = Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / "replica", replica_id="r1"
            )
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(100,)]
            base = replica.applied_lsn
            for i in range(100, 120):
                primary.execute_one(f"INSERT INTO t VALUES ({i})")
            replica.replicate_from_server(server.host, server.port, replica_id="r1")
            for i in range(120, 140):
                primary.execute_one(f"INSERT INTO t VALUES ({i})")
            checkpoint_lsn = replica.rebase_from_server(
                server.host, server.port, replica_id="r1"
            )
            assert checkpoint_lsn > base
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(140,)]
            for i in range(140, 150):
                primary.execute_one(f"INSERT INTO t VALUES ({i})")
            replica.replicate_from_server(server.host, server.port, replica_id="r1")
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(150,)]
        finally:
            if replica is not None:
                replica.db.close()
            server.stop()
            primary.close()

    def test_drop_replica_slot_recomputes_retain(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        primary.execute_one("INSERT INTO t VALUES (1)")
        slots = tmp_path / "slots"
        server = WALServer(primary, slot_dir=slots).start()
        try:
            from lumendb.replication.wal_stream import WALClient

            first = WALClient(
                server.host, server.port, replica_id="first"
            ).backup_to(tmp_path / "first.data")
            second = WALClient(
                server.host, server.port, replica_id="second"
            ).backup_to(tmp_path / "second.data")
            assert server.list_slots() == {"first": first, "second": second}
            assert primary.wal.retain_lsn == min(first, second)
            assert server.drop_slot("first") is True
            assert primary.wal.retain_lsn == second
            assert not (slots / "first.confirmed").exists()
            assert server.drop_slot("second") is True
            assert primary.wal.retain_lsn == 0
        finally:
            server.stop()
            primary.close()

    def test_multiple_replica_slots_retain_minimum(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        slots = tmp_path / "slots"
        server = WALServer(primary, slot_dir=slots).start()
        r1 = r2 = None
        try:
            r1 = Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / "r1", replica_id="r1"
            )
            r2 = Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / "r2", replica_id="r2"
            )
            for i in range(20):
                primary.execute_one(f"INSERT INTO t VALUES ({i})")
            r1.replicate_from_server(server.host, server.port, replica_id="r1")
            r2.replicate_from_server(
                server.host, server.port, replica_id="r2", max_records=1000
            )
            assert r1.execute_one("SELECT COUNT(*) FROM t").rows == [(20,)]
            assert r2.execute_one("SELECT COUNT(*) FROM t").rows == [(20,)]
            assert primary.wal.retain_lsn == min(
                r1.applied_lsn, r2.applied_lsn
            )
            assert (slots / "r1.confirmed").exists()
            assert (slots / "r2.confirmed").exists()
            remote_slots = WALClient(server.host, server.port).slots()
            assert remote_slots == {"r1": r1.applied_lsn, "r2": r2.applied_lsn}
        finally:
            for replica in (r1, r2):
                if replica is not None:
                    replica.db.close()
            server.stop()
            primary.close()

        reopened = Database(tmp_path / "primary", checkpoint_wal_bytes=0)
        try:
            server = WALServer(reopened, slot_dir=slots)
            try:
                assert set(server._replica_slots) == {"r1", "r2"}
                assert reopened.wal.retain_lsn == min(server._replica_slots.values())
            finally:
                server.stop()
        finally:
            reopened.close()

    def test_compressed_stream_roundtrip(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        for i in range(50):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'row-{i}')")
        server = WALServer(primary).start()
        replica = None
        try:
            replica = Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / "replica", compress=True
            )
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(50,)]
            primary.execute_one("INSERT INTO t VALUES (50, 'net')")
            assert (
                replica.replicate_from_server(
                    server.host, server.port, compress=True
                )
                > 0
            )
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(51,)]
        finally:
            if replica is not None:
                replica.db.close()
            server.stop()
            primary.close()

    def test_tcp_backup_and_wal_stream_apply(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        server = WALServer(primary).start()
        replica = None
        try:
            replica = Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / "replica"
            )
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(0,)]
            primary.execute_one("INSERT INTO t VALUES (1, 'net')")
            status = WALClient(server.host, server.port).status()
            assert status["current_lsn"] > 0
            assert status["confirmed_lsn"] == 0
            assert replica.lag_from_server(server.host, server.port) > 0
            assert replica.replicate_from_server(server.host, server.port) > 0
            assert replica.lag_from_server(server.host, server.port) == 0
            assert WALClient(server.host, server.port).status()["confirmed_lsn"] == replica.applied_lsn
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(1,)]
        finally:
            if replica is not None:
                replica.db.close()
            server.stop()
            primary.close()

    def test_server_prunes_finished_handler_threads(self, tmp_path):
        """短连接不断开新连，服务器不得无限累积已结束的处理线程。"""
        primary = make_primary(tmp_path)
        server = WALServer(primary).start()
        try:
            for _ in range(25):
                assert "current_lsn" in WALClient(server.host, server.port, timeout=2.0).status()
            time.sleep(0.3)
            assert len(server._handlers) <= 2, (
                f"处理线程没有被回收：{len(server._handlers)}"
            )
        finally:
            server.stop()
            primary.close()

    def test_ddl_after_base_is_replayed_through_catalog_page(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE base (id INT PRIMARY KEY)")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        primary.execute_one("CREATE TABLE fresh (id INT PRIMARY KEY, name TEXT)")
        primary.execute_one("INSERT INTO fresh VALUES (1, 'x')")
        replica.apply_from_primary(primary)
        assert replica.execute_one("SELECT COUNT(*) FROM fresh").rows == [(1,)]
        primary.close()
        replica.db.close()

    def test_aborted_transaction_is_not_visible_on_replica(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        primary.execute_one("BEGIN")
        primary.execute_one("INSERT INTO t VALUES (1)")
        primary.execute_one("ROLLBACK")
        replica.apply_from_primary(primary)
        assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(0,)]
        primary.close()
        replica.db.close()

    def test_monitor_follows_redirect(self, tmp_path):
        primary_one = make_primary(tmp_path)
        primary_two = Database(tmp_path / "primary2", checkpoint_wal_bytes=0)
        primary_two.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        primary_two.execute_one("INSERT INTO t VALUES (1)")
        target = WALServer(primary_two).start()
        redirect = WALServer(
            primary_one, redirect_to=(target.host, target.port)
        ).start()
        replica = None
        try:
            replica = Replica.bootstrap_from_server(
                target.host, target.port, tmp_path / "replica"
            )
            monitor = ReplicationMonitor(replica, redirect.host, redirect.port)
            assert monitor.poll() == "healthy"
            assert monitor.host == target.host
            assert monitor.port == target.port
        finally:
            if replica is not None:
                replica.db.close()
            redirect.stop()
            target.stop()
            primary_one.close()
            primary_two.close()

    def test_monitor_background_thread_catches_up(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        primary.execute_one("INSERT INTO t VALUES (1)")
        server = WALServer(primary).start()
        replica = None
        monitor = None
        try:
            replica = Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / "replica"
            )
            monitor = ReplicationMonitor(
                replica, server.host, server.port, poll_interval=0.1
            ).start(interval=0.1)
            primary.execute_one("INSERT INTO t VALUES (2)")
            deadline = 3.0
            while deadline > 0:
                if replica.execute_one("SELECT COUNT(*) FROM t").rows == [(2,)]:
                    break
                threading.Event().wait(0.05)
                deadline -= 0.05
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(2,)]
        finally:
            if monitor is not None:
                monitor.stop()
            if replica is not None:
                replica.db.close()
            server.stop()
            primary.close()

    def test_monitor_rebuilds_after_wal_gap(self, tmp_path, monkeypatch):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        server = WALServer(primary).start()
        replica = None
        try:
            replica = Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / "replica"
            )
            calls = []

            def fail_replicate(*args, **kwargs):
                raise StorageError("需要重新基准备份")

            def rebuild(*args, **kwargs):
                calls.append(1)
                return 1

            monkeypatch.setattr(replica, "replicate_from_server", fail_replicate)
            monkeypatch.setattr(replica, "rebase_from_server", rebuild)
            monitor = ReplicationMonitor(replica, server.host, server.port)
            assert monitor.poll() == "rebuilt"
            assert monitor.poll() == "rebuilt"
            assert len(calls) == 2
        finally:
            if replica is not None:
                replica.db.close()
            server.stop()
            primary.close()

    def test_monitor_promotes_after_network_failures(self, tmp_path):
        fence_path = tmp_path / "promotion.fence"
        primary_fence = PromotionFence(fence_path, node_id="primary")
        primary = Database(
            tmp_path / "primary",
            checkpoint_wal_bytes=0,
            write_fence=primary_fence.assert_writable,
        )
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        primary.execute_one("INSERT INTO t VALUES (1)")
        server = WALServer(primary).start()
        replica = None
        try:
            replica = Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / "replica"
            )
            primary.execute_one("INSERT INTO t VALUES (2)")
            replica.replicate_from_server(server.host, server.port)
            server.stop()
            monitor = ReplicationMonitor(
                replica,
                server.host,
                server.port,
                fence_path=fence_path,
                max_failures=2,
                timeout=0.2,
            )
            assert monitor.poll() == "degraded"
            assert monitor.poll() == "promoted"
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(2,)]
            with pytest.raises(NotSupportedError):
                primary.execute_one("INSERT INTO t VALUES (3)")
        finally:
            if replica is not None and not replica.db._read_only:
                replica.db.close()
            server.stop()
            primary.close()

    def test_promotion_fence_blocks_old_primary_writes(self, tmp_path):
        fence_path = tmp_path / "promotion.fence"
        primary_fence = PromotionFence(fence_path, node_id="primary")
        primary = Database(
            tmp_path / "primary",
            checkpoint_wal_bytes=0,
            write_fence=primary_fence.assert_writable,
        )
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        primary.execute_one("INSERT INTO t VALUES (1, 'before')")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        primary.execute_one("INSERT INTO t VALUES (2, 'after')")
        replica.apply_from_primary(primary)

        replica.promote(fence_path=fence_path, node_id="replica")
        with pytest.raises(NotSupportedError):
            primary.execute_one("INSERT INTO t VALUES (3, 'stale')")
        # 读仍然允许，旧主可以降级为只读观察者。
        assert primary.execute_one("SELECT COUNT(*) FROM t").rows == [(2,)]
        primary.close()

    def test_snapshot_freezes_concurrent_writes(self, tmp_path, monkeypatch):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        entered = threading.Event()
        release = threading.Event()
        done = threading.Event()

        original = primary.disk.snapshot_bytes

        def slow_snapshot():
            entered.set()
            assert release.wait(2)
            return original()

        monkeypatch.setattr(primary.disk, "snapshot_bytes", slow_snapshot)

        def writer():
            primary.execute_one("INSERT INTO t VALUES (1)")
            done.set()

        snapshot_thread = threading.Thread(target=primary.snapshot)
        snapshot_thread.start()
        assert entered.wait(2)
        thread = threading.Thread(target=writer)
        thread.start()
        assert not done.is_set()
        release.set()
        snapshot_thread.join(2)
        thread.join(2)
        assert done.is_set()
        primary.close()

    def test_replica_restart_resumes_from_marker(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        for i in range(5):
            primary.execute_one(f"INSERT INTO t VALUES ({i})")
        replica.apply_from_primary(primary)
        replica.db.close()

        for i in range(5, 10):
            primary.execute_one(f"INSERT INTO t VALUES ({i})")
        resumed = Replica(tmp_path / "replica")
        resumed.apply_from_primary(primary)
        assert resumed.execute_one("SELECT COUNT(*) FROM t").rows == [(10,)]
        primary.close()
        resumed.db.close()

    def test_backup_rejects_active_transaction(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT)")
        primary.execute_one("BEGIN")
        try:
            with pytest.raises(TransactionError, match="没有活跃事务"):
                Replica.bootstrap(primary, tmp_path / "replica")
        finally:
            primary.execute_one("ROLLBACK")
            primary.close()

    def test_promote_keeps_only_replicated_prefix(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        primary.execute_one("INSERT INTO t VALUES (1)")
        replica.apply_from_primary(primary)
        primary.execute_one("INSERT INTO t VALUES (2)")
        primary.close()

        promoted = replica.promote()
        assert promoted.execute_one("SELECT COUNT(*) FROM t").rows == [(1,)]
        promoted.close()

    def test_replication_slot_survives_server_restart(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        slot = tmp_path / "replication.slot"
        server = WALServer(primary, slot_path=slot).start()
        replica = None
        try:
            replica = Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / "replica"
            )
            primary.execute_one("INSERT INTO t VALUES (1)")
            replica.replicate_from_server(server.host, server.port)
            # 槽位文件由服务端在 ack 时原子写；机器繁忙时文件可见性可能晚于
            # 客户端拿到 ack 响应，这里按 deadline 等，而不是立刻断言。
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if int(slot.read_text()) == replica.applied_lsn:
                    break
                time.sleep(0.02)
            else:
                raise AssertionError(
                    f"槽位没有追上已应用进度：slot={slot.read_text()} "
                    f"applied={replica.applied_lsn}"
                )
        finally:
            server.stop()

        primary.checkpoint()
        restarted = WALServer(primary, slot_path=slot).start()
        try:
            primary.execute_one("INSERT INTO t VALUES (2)")
            replica.replicate_from_server(restarted.host, restarted.port)
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if replica.execute_one("SELECT COUNT(*) FROM t").rows == [(2,)]:
                    break
                time.sleep(0.02)
            else:
                raise AssertionError(
                    "重启后副本没有追平："
                    f"{replica.execute_one('SELECT COUNT(*) FROM t').rows}"
                )
        finally:
            replica.db.close()
            restarted.stop()
            primary.close()

    def test_promoted_replica_continues_wal_at_the_replicated_end(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        primary.execute_one("INSERT INTO t VALUES (1, 'a')")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        primary.execute_one("INSERT INTO t VALUES (2, 'b')")
        records = list(primary.wal.iter_records(replica.applied_lsn + 1))
        assert records
        last = records[-1]
        expected_next = last.lsn + len(last.encode())
        replica.apply(records)
        assert replica._next_lsn == expected_next

        promoted = replica.promote()
        try:
            assert promoted.wal.last_lsn == replica.applied_lsn
            assert promoted.wal.next_lsn == expected_next
            promoted.execute_one("INSERT INTO t VALUES (3, 'c')")
            assert promoted.wal.last_lsn >= expected_next
            assert promoted.execute_one("SELECT COUNT(*) FROM t").rows == [(3,)]
        finally:
            promoted.close()
            primary.close()

    def test_promote_after_primary_close(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        primary.execute_one("INSERT INTO t VALUES (1, 'a')")
        replica.apply_from_primary(primary)
        primary.close()

        promoted = replica.promote()
        promoted.execute_one("INSERT INTO t VALUES (2, 'b')")
        assert promoted.execute_one("SELECT COUNT(*) FROM t").rows == [(2,)]
        promoted.close()

    def test_promote_refuses_a_legacy_empty_wal(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        replica_path = tmp_path / "replica"
        boot = Replica.bootstrap(primary, replica_path)
        boot.db.close()
        # 用一个空的旧单文件 WAL 替换分段 WAL：Database 会走兼容分支，
        # 而旧 WAL 没有 seed_next_lsn，提升必须失败而不是静默从 LSN 1 重开。
        shutil.rmtree(replica_path / "wal")
        (replica_path / "lumendb.wal").write_bytes(b"")
        replica = Replica(replica_path)
        try:
            with pytest.raises(NotSupportedError, match="无法接续复制边界"):
                replica.promote()
        finally:
            replica.db.close()
            primary.close()

    def test_client_follows_server_redirect(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        primary.execute_one("INSERT INTO t VALUES (1)")
        target = WALServer(primary).start()
        redirect = WALServer(
            primary, redirect_to=(target.host, target.port)
        ).start()
        try:
            client = WALClient(
                redirect.host, redirect.port, follow_redirects=True
            )
            status = client.status()
            assert status["current_lsn"] > 0
            assert client.host == target.host
        finally:
            redirect.stop()
            target.stop()
            primary.close()

    def test_fence_rejects_stale_promotion_lsn(self, tmp_path):
        fence_path = tmp_path / "fence.json"
        PromotionFence(fence_path, node_id="a").promote(lsn=10)
        with pytest.raises(NotSupportedError):
            PromotionFence(fence_path, node_id="b").promote(lsn=5)
        PromotionFence(fence_path, node_id="b").promote(lsn=11)
        assert PromotionFence(fence_path, node_id="b").read()["lsn"] == 11

    def test_replica_resumes_after_server_restart(self, tmp_path):
        """服务端重启（模拟网络中断）后副本从断点续传追平，槽位不阻塞。

        场景：副本分两批拉 WAL，第一批拉到一半服务"宕机"；主库继续写入；
        新 WALServer 用同一 slot 目录重启，副本继续拉取必须从
        ``replica.lsn`` 断点接着应用，不重放已应用记录，也不被旧槽位
        确认卡住。
        """
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        for i in range(10):
            primary.execute_one(f"INSERT INTO t VALUES ({i})")
        slots = tmp_path / "slots"
        server = WALServer(primary, slot_dir=slots).start()
        replica = None
        try:
            replica = Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / "replica", replica_id="r1"
            )
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(10,)]
            for i in range(10, 40):
                primary.execute_one(f"INSERT INTO t VALUES ({i})")
            # 第一批最多拉 10 条——然后"网络中断"（服务端直接停止）。
            # 注意 ``max_records`` 是**上限**：服务端会把批截断到最后一个
            # COMMIT/ABORT（事务边界），所以实际条数可能更少（一条 DML 会
            # 产生表页 + 索引页多条记录）。见 docs/replication-correctness.md。
            applied = replica.replicate_from_server(
                server.host, server.port, max_records=10, replica_id="r1"
            )
            assert 0 < applied <= 10
            server.stop()

            # 中断期间主库继续写入；重启一个服务同一主库、同一槽位目录。
            for i in range(40, 60):
                primary.execute_one(f"INSERT INTO t VALUES ({i})")
            server = WALServer(primary, slot_dir=slots).start()
            try:
                # 断点续传：从 replica.lsn 接着拉，不重放前 10 条。
                # 返回值是 WAL 记录数（一条 INSERT 会触多页多记录），
                # 用行数与 lag 断言追平，不断言具体条数。
                pulled = replica.replicate_from_server(
                    server.host, server.port, replica_id="r1"
                )
                assert pulled > 0
                assert replica.execute_one(
                    "SELECT COUNT(*) FROM t"
                ).rows == [(60,)]
                # applied_lsn 是最后一条记录起始位置；从断点再拉一次
                # 应返回 0（主库没有更多可发记录）才算追平。
                assert (
                    replica.replicate_from_server(
                        server.host, server.port, replica_id="r1"
                    )
                    == 0
                )
            finally:
                server.stop()
        finally:
            if replica is not None:
                replica.db.close()
            primary.close()


class TestReplicaApplyInterleavingWithReads:
    """副本的只读查询与"大批次 apply"共用数据锁，但组间必须给读者让路。"""

    def test_large_batch_apply_yields_to_waiting_readers(self, tmp_path):
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        # 缩小分组，让"组边界"足够多——生产默认 512，行为相同。
        replica._apply_chunk_size = 8
        try:
            for i in range(200):
                primary.execute_one(f"INSERT INTO t VALUES ({i})")

            apply_done = threading.Event()
            reads_while_applying = 0
            guard = threading.Lock()

            def reader() -> None:
                nonlocal reads_while_applying
                hits = 0
                while not apply_done.is_set():
                    count = replica.execute_one(
                        "SELECT COUNT(*) FROM t"
                    ).rows[0][0]
                    # 组边界上读到的是"已应用前缀"：行数必须在合理区间内。
                    assert 0 <= count <= 200
                    if not apply_done.is_set():
                        hits += 1
                with guard:
                    reads_while_applying = hits

            thread = threading.Thread(target=reader, daemon=True)
            thread.start()
            # 让读者先进入 execute_one、登记到 _pending_reads 上。
            time.sleep(0.02)
            applied = replica.apply_from_primary(primary)
            apply_done.set()
            thread.join(timeout=10)
            assert applied > 0
            assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(200,)]
            # 核心断言：应用整批期间读者成功进入过临界区（不是等整批结束）。
            assert reads_while_applying >= 1, (
                "读者没有在 apply 期间穿插进来："
                f"applied={applied} chunk={replica._apply_chunk_size}"
            )
        finally:
            replica.db.close()
            primary.close()

    def test_apply_aborts_when_database_handle_was_closed(self, tmp_path):
        """提升/降级在别的线程关了句柄后，在途的 apply 不能继续写页。"""
        primary = make_primary(tmp_path)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        replica._apply_chunk_size = 4
        try:
            for i in range(40):
                primary.execute_one(f"INSERT INTO t VALUES ({i})")
            records = list(primary.wal.iter_records(replica.applied_lsn + 1))
            assert records
            replica.db.close()  # 模拟 step_down/promote 已完成句柄替换
            applied = replica.apply(records, primary=primary)
            assert applied == 0
        finally:
            primary.close()


def test_backup_carries_commit_ledger_and_replica_history_read(tmp_path):
    primary = make_primary(tmp_path)
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    primary.execute_one("INSERT INTO t VALUES (1, 'old')")
    old_lsn = primary.txns.commit_log()[-1][1]
    primary.execute_one("UPDATE t SET v = 'new' WHERE id = 1")
    server = WALServer(primary, slot_dir=tmp_path / "slots").start()
    replica = None
    try:
        replica = Replica.bootstrap_from_server(
            server.host, server.port, tmp_path / "replica", replica_id="asof"
        )
        # 基准备份必须把跨 checkpoint 的提交账本一起带来；否则副本只拿到
        # 数据文件，旧提交点不在内存账本里，AS OF 直接落在窗口外。
        assert (replica.path / "commit-ledger.bin").exists()
        assert replica.execute_one(
            f"SELECT * FROM t AS OF SYSTEM TIME LSN {old_lsn}"
        ).rows == [(1, "old")]

        primary.execute_one("INSERT INTO t VALUES (2, 'after')")
        after_lsn = primary.txns.commit_log()[-1][1]
        replica.replicate_from_server(server.host, server.port, replica_id="asof")
        assert replica.execute_one(
            f"SELECT * FROM t AS OF SYSTEM TIME LSN {after_lsn}"
        ).rows == [(1, "new"), (2, "after")]
        assert after_lsn in {lsn for _xid, lsn in replica.db.txns.commit_log()}
        persisted = CommitLedger(replica.path / "commit-ledger.bin")
        assert after_lsn in {lsn for _xid, lsn in persisted.entries()}
    finally:
        if replica is not None:
            replica.db.close()
        server.stop()
        primary.close()


def test_incremental_rebase_takes_the_leaders_meta_page(tmp_path):
    """增量重建后，副本的 page 0 必须是 leader 的，不是自己的旧快照。

    回归用例：``rebase_from_server`` 用一个短命的 ``DiskManager`` 往暂存
    文件里写页。它 ``close()`` 时会 ``_persist_meta``——把**打开暂存文件
    时**读到的旧元数据写回 page 0，把刚盖进来的 leader 元数据覆盖掉。
    副本于是带着 leader 早已用掉的 ``next_page_id`` 和一份过期空闲表。
    只读时看不出来；一旦提升成主库，分配器就会把 leader 正在用的页当
    空闲页发出去。
    """
    primary = make_primary(tmp_path)
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    primary.execute_one("INSERT INTO t VALUES (0, 'seed')")
    server = WALServer(primary).start()
    replica = None
    try:
        replica = Replica.bootstrap_from_server(
            server.host, server.port, tmp_path / "replica"
        )
        before = replica.db.disk.meta.next_page_id
        # 主库长到远超副本已知的页数，元数据必须跟着涨。
        for i in range(1, 400):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'bulk-{i}')")
        primary.recovery.checkpoint()
        leader_next = primary.disk.meta.next_page_id
        assert leader_next > before

        replica.rebase_from_server(server.host, server.port)

        assert replica.db.disk.meta.next_page_id == leader_next
        assert replica.db.disk.num_pages == primary.disk.num_pages
        assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(400,)]
    finally:
        if replica is not None:
            replica.db.close()
        server.stop()
        primary.close()


def test_incremental_backup_refreshes_replica_commit_ledger(tmp_path):
    primary = make_primary(tmp_path)
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    primary.execute_one("INSERT INTO t VALUES (1)")
    server = WALServer(primary, slot_dir=tmp_path / "slots").start()
    replica = None
    try:
        replica = Replica.bootstrap_from_server(
            server.host, server.port, tmp_path / "replica", replica_id="rebase"
        )
        primary.execute_one("INSERT INTO t VALUES (2)")
        new_lsn = primary.txns.commit_log()[-1][1]
        checkpoint_lsn = replica.rebase_from_server(
            server.host, server.port, replica_id="rebase"
        )
        assert checkpoint_lsn >= new_lsn
        # rebase 换掉数据文件后，账本必须同步刷新；只用旧基准备份账本时
        # 目标点会被判成晚于最近提交。
        assert replica.execute_one(
            f"SELECT * FROM t AS OF SYSTEM TIME LSN {new_lsn}"
        ).rows == [(1,), (2,)]
    finally:
        if replica is not None:
            replica.db.close()
        server.stop()
        primary.close()
