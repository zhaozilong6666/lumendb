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


def test_show_storage_reports_catalog_history(tmp_path):
    """目录版本历史也占页：SHOW STORAGE 要把这份账算进来。"""
    db = Database(tmp_path, catalog_history_limit=3)
    try:
        empty = _report(db, "SHOW STORAGE")
        assert empty["catalog_pages"] == 0
        assert empty["catalog_versions"] == 0
        assert empty["catalog_history_pages"] == 0

        for i in range(4):
            db.execute_one(f"CREATE TABLE t{i} (id INT PRIMARY KEY)")
        report = _report(db, "SHOW STORAGE")
        # 4 个版本、窗口只留 3 个。
        assert report["catalog_versions"] == 3
        assert report["catalog_pages"] >= 1
        assert report["catalog_bytes"] == report["catalog_pages"] * PAGE_SIZE
        assert report["catalog_history_pages"] >= report["catalog_pages"]
        assert report["catalog_history_bytes"] == (
            report["catalog_history_pages"] * PAGE_SIZE
        )

        db.execute_one("DROP TABLE t1")
        report = _report(db, "SHOW STORAGE")
        assert report["catalog_versions"] == 3
        versions = [row[0] for row in db.execute("SHOW CATALOG VERSIONS")[-1].rows]
        assert versions == [5, 4, 3]
    finally:
        db.close()

    reopened = Database(tmp_path, catalog_history_limit=3)
    try:
        again = _report(reopened, "SHOW STORAGE")
        assert again["catalog_versions"] == 3
        assert again["catalog_history_pages"] == report["catalog_history_pages"]
    finally:
        reopened.close()


def test_show_storage_catalog_history_outgrows_current_chain(tmp_path):
    """表多时单版目录要好几页：历史版本合计会明显大于当前链。"""
    db = Database(tmp_path, catalog_history_limit=4)
    try:
        for i in range(80):
            db.execute_one(f"CREATE TABLE t{i} (id INT PRIMARY KEY, v TEXT)")
        report = _report(db, "SHOW STORAGE")
        assert report["catalog_versions"] == 4
        assert report["catalog_pages"] >= 1
        # 4 个可见版本各占至少一页，历史合计一定大于当前链。
        assert report["catalog_history_pages"] >= 4
        assert report["catalog_history_pages"] >= 2 * report["catalog_pages"]
    finally:
        db.close()


def test_show_catalog_versions_reports_pages(tmp_path):
    """每版目录链的页数/字节数直接列在版本清单里。"""
    db = Database(tmp_path, catalog_history_limit=3)
    try:
        for i in range(5):
            db.execute_one(f"CREATE TABLE t{i} (id INT PRIMARY KEY)")
        result = db.execute_one("SHOW CATALOG VERSIONS")
        assert [c.name for c in result.columns] == [
            "catalog_version",
            "tables",
            "views",
            "objects",
            "pages",
            "bytes",
            "created_at",
        ]
        pages = [row[4] for row in result.rows]
        assert len(pages) == 3
        assert all(p >= 1 for p in pages)
        assert all(row[5] == row[4] * PAGE_SIZE for row in result.rows)
        storage = _report(db, "SHOW STORAGE")
        assert sum(pages) == storage["catalog_history_pages"]
    finally:
        db.close()


def test_show_storage_from_table_reports_free_below_heap(tmp_path):
    """堆首页下方的空闲页数：判断 VACUUM FULL 有没有可能搬得动。"""
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE filler (id INT PRIMARY KEY, pad TEXT)")
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)")
        pad = "p" * 800
        for i in range(120):
            db.execute_one(f"INSERT INTO filler VALUES ({i}, '{pad}')")
        for i in range(60):
            db.execute_one(f"INSERT INTO t VALUES ({i}, '{pad}')")
        before = _report(db, "SHOW STORAGE FROM t")
        assert before["free_below_heap_pages"] >= 0
        db.execute_one("DROP TABLE filler")
        after = _report(db, "SHOW STORAGE FROM t")
        assert after["free_below_heap_pages"] > before["free_below_heap_pages"]
        assert after["free_below_heap_pages"] >= after["heap_pages"]
    finally:
        db.close()


def test_show_storage_reports_catalog_window_watermarks(tmp_path):
    """目录历史的上限/水位/预算要能直接读出来，不用猜为什么版本读不到。"""
    db = Database(tmp_path, catalog_history_bytes=4 * 4096)
    try:
        empty = _report(db)
        assert empty["catalog_history_limit"] == 1000
        assert empty["catalog_history_floor_version"] == 1
        assert empty["catalog_history_budget_pages"] == 4
        for i in range(12):
            db.execute_one(f"CREATE TABLE t{i} (id INT)")
        report = _report(db)
        assert report["catalog_history_budget_pages"] == 4
        assert report["catalog_history_limit"] == 4
        assert report["catalog_versions"] == 4
        # 水位 = 最新版本 - 生效上限 + 1，和保留窗口的第一行对得上。
        assert report["catalog_history_floor_version"] == 12 - 4 + 1
        versions = [
            row[0] for row in db.execute_one("SHOW CATALOG VERSIONS").rows
        ]
        assert min(versions) == report["catalog_history_floor_version"]
        # 落在水位以下的版本给出“已被裁剪”，而不是笼统的“不存在”。
        with pytest.raises(TableNotFoundError, match="已被裁剪"):
            db.execute_one("SHOW COLUMNS FROM t2 AT CATALOG VERSION 3")
        # 窗口内的版本仍可读。
        assert db.execute_one(
            "SHOW COLUMNS FROM t9 AT CATALOG VERSION 11"
        ).rows
    finally:
        db.close()
