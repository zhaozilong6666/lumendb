"""复合索引的前缀等值 + 范围扫描：边界永不泄露到其他前缀。"""

from __future__ import annotations

from lumendb.engine.database import Database


def _plan(db: Database, sql: str) -> str:
    return "\n".join(row[0] for row in db.execute_one("EXPLAIN " + sql).rows)


def _db_with_composite_index(tmp_path):
    db = Database(tmp_path / "composite_range")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT)")
    for i in range(60):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 5}, {i % 3}, {i % 7})")
    db.execute_one("CREATE INDEX idx_ab ON t (a, b)")
    return db


def test_composite_range_uses_prefix_and_rejects_other_prefixes(tmp_path):
    db = _db_with_composite_index(tmp_path)
    try:
        sql = "SELECT id FROM t WHERE a = 1 AND b > 0"
        plan = _plan(db, sql)
        assert "IndexRangeScan t [idx_ab(a, b)] prefix=(1)" in plan, plan
        assert "复合范围谓词命中索引 idx_ab" in plan, plan
        # a=2 的行 b 也 > 0，但必须被 prefix_equal 复核挡掉
        assert [row[0] for row in db.execute_one(sql).rows] == [
            1, 16, 31, 46, 11, 26, 41, 56
        ]
    finally:
        db.close()


def test_composite_range_equality_order_is_index_order(tmp_path):
    db = _db_with_composite_index(tmp_path)
    try:
        sql = "SELECT id FROM t WHERE b >= 2 AND a = 1"
        assert "IndexRangeScan t [idx_ab(a, b)] prefix=(1)" in _plan(db, sql)
        assert [row[0] for row in db.execute_one(sql).rows] == [11, 26, 41, 56]
    finally:
        db.close()


def test_composite_range_accepts_between(tmp_path):
    db = _db_with_composite_index(tmp_path)
    try:
        sql = "SELECT id FROM t WHERE a = 1 AND b BETWEEN 1 AND 2"
        plan = _plan(db, sql)
        assert "IndexRangeScan" in plan, plan
        assert "[1, 1, 1, 2]" in plan, plan
        assert [row[0] for row in db.execute_one(sql).rows] == [
            1, 16, 31, 46, 11, 26, 41, 56
        ]
    finally:
        db.close()


def test_composite_range_rejects_uncovered_predicate(tmp_path):
    db = _db_with_composite_index(tmp_path)
    try:
        sql = "SELECT id FROM t WHERE a = 1 AND b > 0 AND c = 0"
        assert "IndexRangeScan" not in _plan(db, sql)
        assert [row[0] for row in db.execute_one(sql).rows] == [56]
    finally:
        db.close()


def test_composite_range_requires_prefix_equality(tmp_path):
    db = _db_with_composite_index(tmp_path)
    try:
        assert "IndexRangeScan" not in _plan(
            db, "SELECT id FROM t WHERE a > 1 AND b > 0"
        )
    finally:
        db.close()


def test_composite_range_prefers_longest_index(tmp_path):
    db = _db_with_composite_index(tmp_path)
    try:
        db.execute_one("CREATE INDEX idx_a ON t (a)")
        plan = _plan(db, "SELECT id FROM t WHERE a = 1 AND b > 1")
        assert "IndexRangeScan t [idx_ab(a, b)]" in plan, plan
        assert "idx_a(a)" not in plan, plan
    finally:
        db.close()
