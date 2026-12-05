"""``CHECKPOINT SHRINK``：维护动作顺手把目录历史省下的页还给文件系统。

只有目录历史在涨的库（建完表就没人改结构）本来没有“整表 VACUUM”可跑，
``VACUUM CATALOG ... SHRINK`` 又要人记住；把 SHRINK 挂到 CHECKPOINT 上，
运维本来就会敲的那条命令就能既推进检查点、又收目录历史、又缩文件。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError
from lumendb.sql.parser import parse_sql


def _report(db) -> dict[str, int]:
    return {name: int(value) for name, value in db.execute("SHOW STORAGE")[-1].rows}


class TestCheckpointShrinkSyntax:
    def test_shrink_flag_is_parsed(self):
        assert parse_sql("CHECKPOINT SHRINK")[0].shrink is True
        assert parse_sql("CHECKPOINT")[0].shrink is False

    def test_shrink_is_not_a_reserved_word(self):
        stmt = parse_sql("CREATE TABLE t (shrink INT)")[0]
        assert stmt.columns[0].name == "shrink"


class TestCheckpointShrink:
    def test_shrinks_file_in_process_when_budget_is_set(self, tmp_path):
        path = tmp_path / "db"
        build = Database(path, catalog_history_limit=1000)
        for i in range(60):
            build.execute_one(f"CREATE TABLE t{i} (id INT)")
        build.close()

        db = Database(path, catalog_history_bytes=64 * 1024, catalog_history_limit=1000)
        try:
            before = _report(db)["page_count"]
            result = db.execute("CHECKPOINT SHRINK")[-1]
            after = _report(db)
            assert after["page_count"] < before
            assert after["catalog_history_pages"] <= 16
            assert "目录历史按页预算裁剪" in (result.notice or "")
            assert "已物理回收" in (result.notice or "")
            assert len(db.execute("SHOW TABLES")[-1].rows) == 60
        finally:
            db.close()

    def test_without_budget_nothing_shrinks_and_notice_says_why(self, tmp_path):
        path = tmp_path / "db"
        db = Database(path, catalog_history_limit=1000)
        try:
            for i in range(20):
                db.execute_one(f"CREATE TABLE t{i} (id INT)")
            before = _report(db)["page_count"]
            result = db.execute("CHECKPOINT SHRINK")[-1]
            assert _report(db)["page_count"] == before
            assert "文件未缩" in (result.notice or "")
        finally:
            db.close()

    def test_shrink_inside_transaction_is_refused(self, tmp_path):
        db = Database(tmp_path / "db", catalog_history_bytes=64 * 1024)
        try:
            db.execute_one("BEGIN")
            with pytest.raises(NotSupportedError):
                db.execute_one("CHECKPOINT SHRINK")
            db.execute_one("ROLLBACK")
            # 自动提交下同一条语句仍然可用
            assert db.execute("CHECKPOINT SHRINK")[-1] is not None
        finally:
            db.close()

    def test_reopen_after_shrink_reads_same_tables(self, tmp_path):
        path = tmp_path / "db"
        build = Database(path, catalog_history_limit=1000)
        for i in range(30):
            build.execute_one(f"CREATE TABLE t{i} (id INT PRIMARY KEY)")
            build.execute_one(f"INSERT INTO t{i} VALUES ({i})")
        build.close()

        db = Database(path, catalog_history_bytes=64 * 1024)
        try:
            db.execute("CHECKPOINT SHRINK")
        finally:
            db.close()

        db = Database(path)
        try:
            assert len(db.execute("SHOW TABLES")[-1].rows) == 30
            assert db.execute("SELECT id FROM t7")[-1].rows == [(7,)]
        finally:
            db.close()


class TestShrinkWaitsForReaders:
    """``SHRINK`` 会截文件：必须先等在途读者退出，不能一边扫页一边截。"""

    def test_shrink_blocks_while_reader_guard_is_held(self, tmp_path):
        import threading
        import time

        path = tmp_path / "db"
        build = Database(path, catalog_history_limit=1000)
        for i in range(40):
            build.execute_one(f"CREATE TABLE t{i} (id INT)")
        build.close()

        db = Database(
            path,
            catalog_history_bytes=64 * 1024,
            catalog_history_limit=1000,
            concurrent_dml=True,
        )
        done = threading.Event()
        errors: list[BaseException] = []

        def run_shrink() -> None:
            try:
                db.execute("VACUUM CATALOG TO 4 SHRINK")
            except BaseException as exc:  # noqa: BLE001 - 线程里收集后回主线程断言
                errors.append(exc)
            finally:
                done.set()

        try:
            with db.read_guard():
                worker = threading.Thread(target=run_shrink, daemon=True)
                worker.start()
                # 读者还握着门：缩文件不能开始。
                time.sleep(0.3)
                assert not done.is_set(), "读者未退出就开始缩文件"
            assert done.wait(15.0), "读者退出后缩文件仍未完成"
            assert not errors, errors
        finally:
            db.close()


class TestCheckpointTrimWaitsForReaders:
    """按预算裁历史同样会释放目录页：不能和读者扫历史版本同时进行。"""

    def test_trim_blocks_while_reader_guard_is_held(self, tmp_path):
        import threading
        import time

        path = tmp_path / "db"
        build = Database(path, catalog_history_limit=1000)
        for i in range(40):
            build.execute_one(f"CREATE TABLE t{i} (id INT)")
        build.close()

        db = Database(
            path,
            catalog_history_bytes=64 * 1024,
            catalog_history_limit=1000,
            concurrent_dml=True,
        )
        done = threading.Event()
        errors: list[BaseException] = []

        def run_checkpoint() -> None:
            try:
                db.execute("CHECKPOINT")
            except BaseException as exc:  # noqa: BLE001 - 线程里收集后回主线程断言
                errors.append(exc)
            finally:
                done.set()

        try:
            with db.read_guard():
                worker = threading.Thread(target=run_checkpoint, daemon=True)
                worker.start()
                time.sleep(0.3)
                assert not done.is_set(), "读者未退出就开始裁目录历史"
            assert done.wait(15.0), "读者退出后 CHECKPOINT 仍未完成"
            assert not errors, errors
            assert _report(db)["catalog_history_pages"] <= 16
        finally:
            db.close()
