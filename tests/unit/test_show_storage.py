"""SHOW STORAGE：文件级空间账，回答“为什么不缩”“还能缩多少”。"""

import pytest

from lumendb.engine.database import Database
from lumendb.errors import TableNotFoundError
from lumendb.storage.pager import PAGE_SIZE


def _report(db: Database, sql: str = "SHOW STORAGE") -> dict[str, int]:
    return {name: int(value) for name, value in db.execute_one(sql).rows}


def test_show_storage_on_empty_database(tmp_path):
    db = Database(tmp_path)
    try:
        report = _report(db)
        assert report["page_size"] == PAGE_SIZE
        assert report["page_count"] == 1
        assert report["free_pages"] == 0
        assert report["tail_free_pages"] == 0
        assert report["highest_live_page"] == 0
        result = db.execute_one("SHOW STORAGE")
        assert [col.name for col in result.columns] == ["metric", "value"]
        assert result.tag == "STORAGE"
    finally:
        db.close()


def test_show_storage_counts_reclaimable_tail(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT, v TEXT)")
        for i in range(200):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 'payload-{i}')")
        before = _report(db)
        assert before["page_count"] > 2
        assert before["tail_free_pages"] == 0

        db.execute_one("DELETE FROM t")
        db.execute_one("VACUUM")
        after = _report(db)
        # 在线 VACUUM 摘掉链尾空页，空页进空闲表；目录链此时还压在文件尾，
        # 所以能直接截掉的只是它上面那一段。
        assert after["free_pages"] > before["free_pages"]
        assert after["tail_free_pages"] >= 1
        assert after["reclaimable_bytes"] == after["tail_free_pages"] * PAGE_SIZE
        assert after["highest_live_page"] < after["page_count"]
    finally:
        db.close()


def test_show_storage_middle_holes_are_not_reclaimable(tmp_path):
    db = Database(tmp_path)
    try:
        for name in ("a", "b"):
            db.execute_one(f"CREATE TABLE {name} (id INT, v TEXT)")
            for i in range(120):
                db.execute_one(f"INSERT INTO {name} VALUES ({i}, 'x-{i}')")
        db.execute_one("DROP TABLE a")
        report = _report(db)
        # a 的页在文件中间，没有任何尾页可截；它们只能等复用。
        assert report["free_pages"] > 0
        assert report["tail_free_pages"] == 0
        assert report["reclaimable_bytes"] == 0
    finally:
        db.close()


def test_show_storage_after_reopen_is_physically_smaller(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT, v TEXT)")
        for i in range(200):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 'payload-{i}')")
        big = _report(db)["page_count"]
        db.execute_one("DELETE FROM t")
        db.execute_one("VACUUM")
    finally:
        db.close()

    db = Database(tmp_path)
    try:
        reopened = _report(db)
        assert reopened["page_count"] < big
        assert reopened["page_count"] == reopened["highest_live_page"] + 1
        assert reopened["free_pages"] == 0
        assert db.disk.path.stat().st_size == reopened["page_count"] * PAGE_SIZE
    finally:
        db.close()


def test_show_storage_from_table_breaks_down_heap_and_indexes(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute_one("CREATE INDEX t_v ON t (v)")
        for i in range(300):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 'v-{i}')")
        db.execute_one("ANALYZE t")
        report = _report(db, "SHOW STORAGE FROM t")
        assert report["heap_pages"] > 1
        assert report["heap_bytes"] == report["heap_pages"] * PAGE_SIZE
        assert report["index:t_pkey"] > 0
        assert report["index:t_v"] > 0
        assert report["index_pages"] == report["index:t_pkey"] + report["index:t_v"]
        assert report["table_pages"] == report["heap_pages"] + report["index_pages"]

        with pytest.raises(TableNotFoundError):
            db.execute_one("SHOW STORAGE FROM missing")
    finally:
        db.close()
