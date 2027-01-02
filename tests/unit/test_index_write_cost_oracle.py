"""SHOW INDEX WRITE COST oracle（Oracle Automatic Indexing 式写放大账本）。

索引顾问此前只有读命中 ``idx_scan``，写放大只靠 churn 粗估。本视图在
INSERT/UPDATE 路径逐次记真实索引维护次数，与读命中并列，直接核查"只写不读"
的负收益索引。oracle 四层：

1. INSERT 逐行累计 idx_write，零读命中判"只写不读"；
2. UPDATE 同样计入维护次数；
3. 命中索引读后转为"读写均衡"；
4. ANALYZE 与 idx_scan 同窗口清零，FOR table 跨表隔离。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    db.execute_one("CREATE TABLE u (k INT)")
    db.execute_one("CREATE INDEX ix_t_v ON t(v)")
    db.execute_one("CREATE INDEX ix_u_k ON u(k)")
    return db


def _row(db: Database, table: str, index: str) -> tuple:
    rows = db.execute_one(f"SHOW INDEX WRITE COST FOR {table}").rows
    return next(r for r in rows if r[1] == index)


def test_insert_counts_index_writes():
    """5 次 INSERT 累计 5 次索引维护，零读命中判只写不读。"""
    db = _db()
    try:
        for i in range(5):
            db.execute_one(f"INSERT INTO t VALUES ({i}, {i})")
        res = db.execute_one("SHOW INDEX WRITE COST FOR t")
        assert [c.name for c in res.columns] == [
            "table", "index", "idx_scan", "idx_write", "verdict",
        ]
        row = _row(db, "t", "ix_t_v")
        assert row[0] == "t" and row[2] == 0 and row[3] == 5
        assert row[4] == "只写不读"
        assert all(r[0] == "t" for r in res.rows)
    finally:
        db.close()


def test_update_counts_index_writes():
    """UPDATE 改索引列同样累计维护次数。"""
    db = _db()
    try:
        db.execute_one("INSERT INTO t VALUES (1, 10)")
        before = _row(db, "t", "ix_t_v")[3]
        for i in range(3):
            db.execute_one(f"UPDATE t SET v = {20 + i} WHERE id = 1")
        assert _row(db, "t", "ix_t_v")[3] == before + 3
    finally:
        db.close()


def test_index_read_turns_verdict_balanced():
    """索引同时被读命中时判读写均衡，不误报只写不读。"""
    db = _db()
    try:
        db.execute_one(
            "INSERT INTO t VALUES "
            + ", ".join(f"({i}, {i})" for i in range(1000))
        )
        db.execute_one("ANALYZE t")  # 清零窗口，只观察本次读写
        db.execute_one("INSERT INTO t VALUES (1000, 1000)")
        db.execute_one("SELECT * FROM t WHERE v = 700")
        row = _row(db, "t", "ix_t_v")
        assert row[2] >= 1 and row[3] == 1
        assert row[4] == "读写均衡"
    finally:
        db.close()


def test_analyze_resets_window():
    """ANALYZE 与 idx_scan 同步清零写账；FOR table 不夹带 u 的索引。"""
    db = _db()
    try:
        db.execute_one("INSERT INTO t VALUES (1, 1)")
        db.execute_one("INSERT INTO u VALUES (1)")
        assert _row(db, "t", "ix_t_v")[3] == 1
        assert any(r[1] == "ix_u_k" for r in db.execute_one("SHOW INDEX WRITE COST FOR u").rows)
        db.execute_one("ANALYZE t")
        assert _row(db, "t", "ix_t_v")[3] == 0
        assert _row(db, "t", "ix_t_v")[4] == "窗口内未动"
    finally:
        db.close()
