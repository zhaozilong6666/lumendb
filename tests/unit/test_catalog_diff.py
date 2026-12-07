"""``SHOW CATALOG DIFF``：两版 schema 的差异只反映 DDL 形状变化。"""

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError, SQLSyntaxError


def _rows(db, sql):
    result = db.execute(sql)[-1]
    return [(r[0], r[1], r[2]) for r in result.rows]


def test_diff_reports_added_and_removed_objects(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        base = db.catalog.catalog_version
        db.execute_one("ALTER TABLE t ADD COLUMN age INT")
        db.execute_one("CREATE TABLE u (id INT PRIMARY KEY)")
        db.execute_one("CREATE INDEX idx_name ON t (name)")
        target = db.catalog.catalog_version

        forward = _rows(db, f"SHOW CATALOG DIFF BETWEEN {base} AND {target}")
        assert ("table", "u", "added") in forward
        assert ("column", "t.age", "added") in forward
        assert ("index", "t.idx_name", "added") in forward

        backward = _rows(db, f"SHOW CATALOG DIFF BETWEEN {target} AND {base}")
        assert ("table", "u", "removed") in backward
        assert ("column", "t.age", "removed") in backward
        assert ("index", "t.idx_name", "removed") in backward
    finally:
        db.close()


def test_diff_reports_column_type_change_with_before_and_after(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        base = db.catalog.catalog_version
        db.execute_one("ALTER TABLE t ALTER COLUMN v TYPE TEXT")
        target = db.catalog.catalog_version
        result = db.execute(f"SHOW CATALOG DIFF BETWEEN {base} AND {target}")[-1]
        rows = {(r[0], r[1], r[2]): r[3] for r in result.rows}
        detail = rows[("column", "t.v", "changed")]
        assert detail.startswith("INT")
        assert detail.endswith("TEXT")
        assert "->" in detail
    finally:
        db.close()


def test_diff_reports_dropped_table(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        db.execute_one("CREATE TABLE gone (id INT PRIMARY KEY)")
        base = db.catalog.catalog_version
        db.execute_one("DROP TABLE gone")
        target = db.catalog.catalog_version
        assert ("table", "gone", "removed") in _rows(
            db, f"SHOW CATALOG DIFF BETWEEN {base} AND {target}"
        )
    finally:
        db.close()


def test_diff_reports_view_changes(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        db.execute_one("CREATE VIEW v1 AS SELECT id FROM t")
        base = db.catalog.catalog_version
        db.execute_one("CREATE VIEW v2 AS SELECT v FROM t")
        target = db.catalog.catalog_version
        rows = _rows(db, f"SHOW CATALOG DIFF BETWEEN {base} AND {target}")
        assert ("view", "v2", "added") in rows
    finally:
        db.close()


def test_diff_ignores_non_ddl_page_and_stats_changes(tmp_path):
    """ANALYZE / TRUNCATE / REINDEX 只改页号与统计，不能出现在差异里。"""
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)")
        for i in range(50):
            db.execute_one("INSERT INTO t VALUES (%d, 'x')" % i)
        base = db.catalog.catalog_version
        db.execute_one("ANALYZE t")
        db.execute_one("TRUNCATE TABLE t")
        db.execute_one("REINDEX TABLE t")
        assert db.catalog.catalog_version == base, "这些动作不该新增 schema 版本"
        assert _rows(db, f"SHOW CATALOG DIFF BETWEEN {base} AND HEAD") == []
    finally:
        db.close()


def test_diff_same_version_is_empty_with_notice(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        result = db.execute("SHOW CATALOG DIFF BETWEEN HEAD AND HEAD")[-1]
        assert result.rows == []
        assert "相同" in result.notice
    finally:
        db.close()


def test_diff_rejects_version_outside_window(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        with pytest.raises(BinderError):
            db.execute("SHOW CATALOG DIFF BETWEEN 1 AND 999999")
        # 负版本在语法层就被拒（版本号必须是非负整数）。
        with pytest.raises(SQLSyntaxError):
            db.execute("SHOW CATALOG DIFF BETWEEN -1 AND HEAD")
    finally:
        db.close()


def test_diff_rejects_pruned_version(tmp_path):
    db = Database(tmp_path, catalog_history_limit=2)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        db.execute_one("ALTER TABLE t ADD COLUMN a INT")
        db.execute_one("ALTER TABLE t ADD COLUMN b INT")
        db.execute_one("ALTER TABLE t ADD COLUMN c INT")
        floor = db.catalog.history_floor_version
        assert floor > 1
        with pytest.raises(BinderError) as excinfo:
            db.execute("SHOW CATALOG DIFF BETWEEN 1 AND HEAD")
        assert "窗口" in str(excinfo.value)
    finally:
        db.close()


def test_diff_syntax_errors_are_explicit(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        with pytest.raises(SQLSyntaxError):
            db.execute("SHOW CATALOG DIFF 1 AND 2")
        with pytest.raises(SQLSyntaxError):
            db.execute("SHOW CATALOG DIFF BETWEEN 1 2")
        with pytest.raises(SQLSyntaxError):
            db.execute("SHOW CATALOG FOO")
    finally:
        db.close()


def test_diff_result_is_stably_ordered(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE b (id INT PRIMARY KEY)")
        db.execute_one("CREATE TABLE a (id INT PRIMARY KEY)")
        base = db.catalog.catalog_version
        db.execute_one("ALTER TABLE b ADD COLUMN x INT")
        db.execute_one("ALTER TABLE a ADD COLUMN y INT")
        db.execute_one("CREATE TABLE c (id INT PRIMARY KEY)")
        rows = _rows(db, f"SHOW CATALOG DIFF BETWEEN {base} AND HEAD")
        kinds = [row[0] for row in rows]
        order = {"table": 0, "column": 1, "index": 2, "check": 3, "foreign_key": 4, "view": 5}
        assert kinds == sorted(kinds, key=lambda kind: order[kind])
        names = [row[1] for row in rows if row[0] == "table"]
        assert names == sorted(names)
    finally:
        db.close()
