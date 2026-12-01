"""CLI 的 fence/只读参数，以及"已提升节点拒绝被重建"的守卫。

两条都是"能力写进了库、从入口够不着"的典型：

* `Database(fence_path=...)` 在打开时校验共享 fence，重启后的旧主库才能
  发现自己已被替代。但 `shell`/`exec`/`serve` 之前都不接受这个参数，
  用 CLI 拉起的旧主库重启后照样双写——保护只对写代码的人可见。
* 分叉自愈会在后台用 leader 的基准备份替换数据目录。若本节点已经提升为
  可写主库，这条路径会把"已经对外确认过的写入"直接抹掉。
"""

from __future__ import annotations

import json

import pytest

from lumendb.cli import _open_database, build_parser, main
from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError
from lumendb.replication import Replica


def _args(*argv):
    return build_parser().parse_args(list(argv))


class TestCliFence:
    def test_serve_accepts_fence_and_read_only_flags(self, tmp_path):
        args = _args(
            "serve",
            "--path", str(tmp_path / "db"),
            "--fence-path", str(tmp_path / "fence.json"),
            "--node-id", "node-b",
            "--read-only",
        )
        assert args.fence_path == tmp_path / "fence.json"
        assert args.node_id == "node-b"
        assert args.read_only is True

    def test_all_commands_share_the_same_flags(self, tmp_path):
        for command in (["exec", "SELECT 1"], ["shell"]):
            args = _args(command[0], *command[1:], "--fence-path", str(tmp_path / "f.json"))
            assert args.fence_path == tmp_path / "f.json"

    def test_vacuum_online_cap_reaches_database_and_executors(self, tmp_path):
        """在线 VACUUM 版本上限可从 CLI/构造参数配置，执行器必须拿到。"""
        args = _args(
            "exec",
            "--path", str(tmp_path / "db-cap"),
            "--concurrent-dml",
            "--vacuum-online-max-versions", "2",
            "SELECT 1",
        )
        assert args.vacuum_online_max_versions == 2
        db = _open_database(args)
        try:
            assert db._vacuum_online_max_versions == 2
            assert db.executor._vacuum_online_max_versions == 2
            assert db.make_executor()._vacuum_online_max_versions == 2
        finally:
            db.close()
        with pytest.raises(ValueError, match="正整数"):
            Database(tmp_path / "db-bad", vacuum_online_max_versions=0)

    def test_catalog_history_limit_reaches_database(self, tmp_path):
        """目录版本保留窗口可从 CLI/构造参数收紧，不必只靠默认 1000。"""
        args = _args(
            "exec",
            "--path", str(tmp_path / "db-history"),
            "--catalog-history-limit", "3",
            "SELECT 1",
        )
        assert args.catalog_history_limit == 3
        db = _open_database(args)
        try:
            assert db.catalog._history_limit == 3
        finally:
            db.close()
        db = Database(tmp_path / "db-history2", catalog_history_limit=3)
        try:
            db.execute_one("CREATE TABLE t (id INT)")
            for i in range(4):
                db.execute_one(f"ALTER TABLE t ADD COLUMN c{i} INT")
            assert [v["catalog_version"] for v in db.catalog.history()] == [5, 4, 3]
        finally:
            db.close()
        with pytest.raises(ValueError, match="正整数"):
            Database(tmp_path / "db-history-bad", catalog_history_limit=0)

    def test_catalog_history_bytes_reaches_database(self, tmp_path):
        """目录版本历史的页预算从 CLI/构造参数一路接到 Catalog。"""
        args = _args(
            "exec",
            "--path", str(tmp_path / "db-hist-bytes"),
            "--catalog-history-bytes", "20480",
            "SELECT 1",
        )
        assert args.catalog_history_bytes == 20480
        db = _open_database(args)
        try:
            assert db.catalog._history_page_budget == 5
        finally:
            db.close()
        db = Database(tmp_path / "db-hist-bytes2", catalog_history_bytes=3 * 4096)
        try:
            assert db.catalog._history_page_budget == 3
            for i in range(30):
                db.execute_one(f"CREATE TABLE t{i} (id INT, v TEXT)")
            assert db.catalog._history_limit <= 3
            assert len(db.catalog.history()) <= 3
        finally:
            db.close()
        # 不足一页按一页算：至少能留一版。
        db = Database(tmp_path / "db-hist-bytes3", catalog_history_bytes=1024)
        try:
            assert db.catalog._history_page_budget == 1
        finally:
            db.close()
        with pytest.raises(ValueError, match="不能为负"):
            Database(tmp_path / "db-hist-bytes-bad", catalog_history_bytes=-1)

    def test_catalog_history_cache_bytes_reaches_database(self, tmp_path):
        """整窗投影缓存上限可从 CLI/构造参数调整；0 表示关闭。"""
        args = _args(
            "exec",
            "--path", str(tmp_path / "db-hist-cache"),
            "--catalog-history-cache-bytes", "0",
            "SELECT 1",
        )
        assert args.catalog_history_cache_bytes == 0
        db = _open_database(args)
        try:
            assert db.catalog._history_cache_bytes == 0
            db.execute_one("CREATE TABLE t (id INT)")
            db.execute_one("ALTER TABLE t ADD COLUMN v INT")
            # 关闭缓存后结果仍然完整，只是每次都重新解压。
            assert [v["catalog_version"] for v in db.catalog.history()] == [2, 1]
            assert db.catalog._history_snapshot is None
        finally:
            db.close()
        db = Database(tmp_path / "db-hist-cache2", catalog_history_cache_bytes=0)
        try:
            db.execute_one("CREATE TABLE t (id INT)")
            assert db.catalog._history_cache_bytes == 0
            assert db.catalog.history()[0]["catalog_version"] == 1
        finally:
            db.close()
        with pytest.raises(ValueError, match="不能为负"):
            Database(tmp_path / "db-hist-cache-bad", catalog_history_cache_bytes=-1)

    def test_concurrent_dml_switch_reaches_the_database(self, tmp_path):
        """CLI 也能开并发 DML，不用只靠环境变量。"""
        args = _args(
            "exec",
            "--path", str(tmp_path / "db"),
            "--concurrent-dml",
            "SELECT 1",
        )
        assert args.concurrent_dml is True
        db = _open_database(args)
        try:
            assert db._concurrent_dml is True
        finally:
            db.close()

    def test_savepoint_mode_switches_reach_the_database(self, tmp_path):
        """并发模式默认逻辑保存点；--physical-savepoints 显式退回。"""
        default = _args(
            "exec",
            "--path", str(tmp_path / "db-default"),
            "--concurrent-dml",
            "SELECT 1",
        )
        db = _open_database(default)
        try:
            assert db._logical_savepoints is True
        finally:
            db.close()
        physical = _args(
            "exec",
            "--path", str(tmp_path / "db-physical"),
            "--concurrent-dml",
            "--physical-savepoints",
            "SELECT 1",
        )
        assert physical.logical_savepoints is False
        db = _open_database(physical)
        try:
            assert db._logical_savepoints is False
        finally:
            db.close()

    def test_exec_refuses_to_write_when_another_node_is_promoted(self, tmp_path):
        path = tmp_path / "db"
        fence = tmp_path / "fence.json"
        db = Database(path, checkpoint_wal_bytes=0)
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        db.close()

        # 另一个节点已经提升：marker 指向 node-b
        fence.write_text(
            json.dumps({"promoted_node": "node-b", "lsn": 10}), encoding="utf-8"
        )
        code = main([
            "exec",
            "--path", str(path),
            "--fence-path", str(fence),
            "--node-id", "node-a",
            "INSERT INTO t VALUES (1)",
        ])
        assert code == 1, "被 fence 的节点必须拒绝写入"

        # 同一个库，不带 fence 就没有保护（这正是之前 CLI 的默认行为）
        assert main([
            "exec", "--path", str(path), "INSERT INTO t VALUES (1)",
        ]) == 0

    def test_exec_opens_read_only_when_asked(self, tmp_path):
        path = tmp_path / "db"
        db = Database(path, checkpoint_wal_bytes=0)
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        db.close()
        assert main([
            "exec", "--path", str(path), "--read-only", "INSERT INTO t VALUES (1)",
        ]) == 1


class TestPromotedReplicaRefusesRebuild:
    def test_rebuild_is_refused_while_the_node_is_writable(self, tmp_path):
        primary = Database(tmp_path / "primary", checkpoint_wal_bytes=0)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        try:
            replica = Replica.bootstrap(primary, tmp_path / "replica")
            try:
                replica.promote(node_id="replica")  # 变成可写主库
                assert replica.db._read_only is False
                row = replica.execute_one("INSERT INTO t VALUES (1)")
                assert row.affected == 1

                replica._schedule_rebuild("127.0.0.1", 1, 0)
                assert replica.last_rebuild is None, "已提升节点不能被后台重建"
                assert "promoted" in (replica.last_rebuild_error or "")
                # 数据必须还在（重建没有动过目录）
                assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(1,)]
            finally:
                replica.close()
        finally:
            primary.close()

    def test_rebuild_still_runs_for_a_read_only_replica(self, tmp_path, monkeypatch):
        primary = Database(tmp_path / "primary", checkpoint_wal_bytes=0)
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        try:
            replica = Replica.bootstrap(primary, tmp_path / "replica")
            calls: list[tuple] = []

            def fake_rebase(host, port, **kwargs):
                calls.append((host, port))
                return 0

            monkeypatch.setattr(replica, "rebase_from_server", fake_rebase)
            try:
                replica._schedule_rebuild("127.0.0.1", 1, 0)
                for _ in range(100):
                    if calls:
                        break
                    import time

                    time.sleep(0.02)
                assert calls == [("127.0.0.1", 1)]
                assert replica.last_rebuild is not None
            finally:
                replica.close()
        finally:
            primary.close()


class TestCliRejoin:
    """``lumendb rejoin``：把旧目录归档后从新主库全量重建为只读副本。"""

    def test_rejoin_command_archives_and_rebuilds(self, tmp_path, capsys):
        from lumendb.replication.wal_stream import WALServer

        # 旧主库：写下 5 行并复制给副本。
        old = Database(tmp_path / "old", checkpoint_wal_bytes=0)
        old.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        for i in range(5):
            old.execute_one(f"INSERT INTO t VALUES ({i})")
        server = WALServer(old).start()
        replica = Replica.bootstrap_from_server(
            server.host, server.port, tmp_path / "new"
        )
        assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(5,)]
        # 副本提升为新主库，旧主库下线。
        newdb = replica.promote()
        server.stop()
        old.close()

        new_server = WALServer(newdb).start()
        try:
            rc = main(
                [
                    "rejoin",
                    "--path",
                    str(tmp_path / "old"),
                    "--host",
                    new_server.host,
                    "--port",
                    str(new_server.port),
                ]
            )
            assert rc == 0
            out = capsys.readouterr().out
            assert "归档" in out
            assert "只读副本" in out
            # 旧目录按 <name>.stale-<时间戳> 归档，现场保留。
            archives = list(tmp_path.glob("old.stale-*"))
            assert archives, "必须保留归档目录，不能直接删"
            assert (archives[0] / "lumendb.data").exists()
            # 重建出来的目录能读到集群真实前缀，且只读。
            fresh = Database(tmp_path / "old", read_only=True, checkpoint_wal_bytes=0)
            try:
                assert fresh.execute_one("SELECT COUNT(*) FROM t").rows == [(5,)]
            finally:
                fresh.close()
        finally:
            new_server.stop()
            newdb.close()