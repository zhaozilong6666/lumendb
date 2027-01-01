"""复合索引建议 oracle（AutoIndexer 式复合索引选择）。

两列等值在同一查询里高频共现时（``WHERE a = ? AND b = ?``），复合索引
(a, b) 一次定位比两个单列索引更省。SHOW INDEX SUGGESTIONS 对共现 ≥3 次、
两侧都还没索引的列对给出复合 CREATE INDEX；单列分别查询（从不共现）不产
生复合建议（负向对照）。

oracle 四层：
1. 共现列对被建议为复合索引；
2. 建议可直接执行、查询结果不变（差分）；
3. 分别查询两列（从不共现）不产生复合建议；
4. TUNE INDEXES 把复合建议真正落成复合索引。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (a INT, b INT, v INT)")
    batch = []
    for i in range(300):
        batch.append(f"({i % 50}, {i % 30}, {i})")
        if len(batch) == 100:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
    return db


def test_composite_suggested_for_cooccurring_columns():
    """a、b 两列同时等值命中 ≥3 次 → 复合索引建议。"""
    db = _db()
    for i in range(4):
        db.execute_one("SELECT * FROM t WHERE a = 1 AND b = 2")
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR t")
    cols = {row[1] for row in res.rows}
    assert "a, b" in cols


def test_composite_suggestion_executable():
    """建议的复合 CREATE INDEX 可执行，查询结果不变（差分）。"""
    db = _db()
    for i in range(4):
        db.execute_one("SELECT * FROM t WHERE a = 1 AND b = 2")
    before = tuple(db.execute_one("SELECT count(*) FROM t WHERE a = 1 AND b = 2").rows)
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR t")
    sql = next(row[4] for row in res.rows if row[1] == "a, b")
    assert sql.startswith("CREATE INDEX") and "a, b" in sql
    db.execute_one(sql)
    after = tuple(db.execute_one("SELECT count(*) FROM t WHERE a = 1 AND b = 2").rows)
    assert before == after


def test_no_composite_without_cooccurrence():
    """负向对照：两列分别查询（从不共现）不产生复合建议。"""
    db = _db()
    for _ in range(5):
        db.execute_one("SELECT * FROM t WHERE a = 1")
        db.execute_one("SELECT * FROM t WHERE b = 2")
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR t")
    cols = {row[1] for row in res.rows}
    assert "a, b" not in cols


def test_tune_creates_composite_index():
    """TUNE INDEXES 把复合建议落成真正的复合索引。"""
    db = _db()
    db.execute_one("ANALYZE t")
    for i in range(4):
        db.execute_one("SELECT * FROM t WHERE a = 1 AND b = 2")
    db.execute_one("TUNE INDEXES FOR t")
    table = db.executor._catalog.get_table("t")
    names = set(table.indexes)
    assert any("ix_t_a_b" in n for n in names)
    idx = next(i for i in table.indexes.values() if "ix_t_a_b" in i.name)
    assert idx.columns == ("a", "b")


def test_composite_suppressed_when_leading_indexed():
    """已有前导列单列索引时不再重复建议复合（前缀已覆盖）。"""
    db = _db()
    db.execute_one("CREATE INDEX ix_a ON t (a)")
    for i in range(4):
        db.execute_one("SELECT * FROM t WHERE a = 1 AND b = 2")
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR t")
    cols = {row[1] for row in res.rows}
    assert "a, b" not in cols
