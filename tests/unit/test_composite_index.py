"""复合索引的多列等值匹配：索引列被等值条件覆盖即可，未覆盖谓词由 Filter 复核。"""

from __future__ import annotations

from lumendb.engine.database import Database


def _plan(db: Database, sql: str) -> str:
    return "\n".join(row[0] for row in db.execute_one("EXPLAIN " + sql).rows)


def _db_with_composite_index(tmp_path):
    db = Database(tmp_path / "composite")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT)")
    for i in range(60):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 5}, {i % 3}, {i % 7})")
    db.execute_one("CREATE INDEX idx_ab ON t (a, b)")
    return db


def test_composite_index_lookup_matches_full_key(tmp_path):
    db = _db_with_composite_index(tmp_path)
    try:
        sql = "SELECT id FROM t WHERE a = 1 AND b = 2"
        plan = _plan(db, sql)
        assert "IndexScan t [idx_ab(a, b) = (1, 2)]" in plan, plan
        assert "代价 index≈" in plan, plan
        assert [row[0] for row in db.execute_one(sql).rows] == [11, 26, 41, 56]
    finally:
        db.close()


def test_composite_index_applies_extra_predicate_via_filter(tmp_path):
    """索引路径只承诺超集：索引外的等值条件由残余 Filter 逐字复核。"""
    db = _db_with_composite_index(tmp_path)
    try:
        sql = "SELECT id FROM t WHERE a = 1 AND b = 2 AND c = 4"
        plan = _plan(db, sql)
        assert "IndexScan t [idx_ab(a, b) = (1, 2)]" in plan, plan
        assert "Filter" in plan, plan
        assert [row[0] for row in db.execute_one(sql).rows] == [11]
    finally:
        db.close()


def test_composite_index_needs_every_column(tmp_path):
    db = _db_with_composite_index(tmp_path)
    try:
        assert "IndexScan" not in _plan(db, "SELECT id FROM t WHERE a = 1")
        assert "IndexScan" not in _plan(db, "SELECT id FROM t WHERE b = 2")
    finally:
        db.close()


def test_composite_index_prefers_longest_key(tmp_path):
    db = _db_with_composite_index(tmp_path)
    try:
        db.execute_one("CREATE INDEX idx_a ON t (a)")
        plan = _plan(db, "SELECT id FROM t WHERE a = 1 AND b = 2")
        assert "IndexScan t [idx_ab(a, b) = (1, 2)]" in plan, plan
        assert "idx_a(a)" not in plan, plan
    finally:
        db.close()


def test_composite_index_yields_to_cost(tmp_path):
    db = Database(tmp_path / "composite_cost")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)")
        for i in range(1000):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 1, 1)")
        db.execute_one("CREATE INDEX idx_ab ON t (a, b)")
        db.execute_one("ANALYZE t")
        plan = _plan(db, "SELECT id FROM t WHERE a = 1 AND b = 1")
        assert "IndexScan" not in plan, plan
        assert "选顺序扫描" in plan, plan
    finally:
        db.close()
