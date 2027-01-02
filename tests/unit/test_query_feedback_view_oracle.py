"""SHOW QUERY FEEDBACK oracle（查询反馈选择率模型的只读观测面）。

Bespoke-Card 式 EMA 反馈此前只影响估算、不可见；本视图把
``(table, column, op, value_bucket, selectivity)`` 暴露成目录只读视图，
让"观测了什么"与"TUNE/ANALYZE 是否消费/失效"可以核查。
oracle 四层：

1. EXPLAIN ANALYZE 的过滤观测进视图，选择率落在 (0,1)；
2. FOR table 只列指定表；
3. ANALYZE 不清空反馈（观测跨统计窗口保留）；
4. TRUNCATE 等大改动按既有契约清空该表反馈，视图同步为空。
"""

from __future__ import annotations

from lumendb.engine.database import Database


def _db(tmp_path) -> Database:
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    db.execute_one("CREATE TABLE u (x INT)")
    for i in range(1000):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 10})")
        db.execute_one(f"INSERT INTO u VALUES ({i})")
    return db


def test_view_exposes_explain_analyze_feedback(tmp_path):
    """EXPLAIN ANALYZE 的实际选择率进入只读视图。"""
    db = _db(tmp_path)
    try:
        assert db.execute_one("SHOW QUERY FEEDBACK").rows == []
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE v = 7")
        res = db.execute_one("SHOW QUERY FEEDBACK")
        assert [c.name for c in res.columns] == [
            "table", "column", "op", "value_bucket", "selectivity",
        ]
        assert len(res.rows) >= 1
        assert all(r[0] == "t" and r[1] == "v" and r[2] == "=" for r in res.rows)
        assert all(0.0 < r[4] < 1.0 for r in res.rows)
        assert any(r[3] == "7" and abs(r[4] - 0.1) < 1e-9 for r in res.rows)
        assert "2 条观测" in res.tag
    finally:
        db.close()


def test_view_for_table_scope_and_survives_analyze(tmp_path):
    """FOR table 限定表范围；ANALYZE 保留反馈观测。"""
    db = _db(tmp_path)
    try:
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE v = 7")
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM u WHERE x > 500")
        u_rows = db.execute_one("SHOW QUERY FEEDBACK FOR u").rows
        assert len(u_rows) >= 1 and all(r[0] == "u" for r in u_rows)
        db.execute_one("ANALYZE t")
        assert len(db.execute_one("SHOW QUERY FEEDBACK FOR t").rows) >= 1
    finally:
        db.close()


def test_truncate_invalidates_feedback_view(tmp_path):
    """表大改后既有失效契约同步反映到视图。"""
    db = _db(tmp_path)
    try:
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE v = 7")
        assert len(db.execute_one("SHOW QUERY FEEDBACK FOR t").rows) >= 1
        db.execute_one("TRUNCATE t")
        assert db.execute_one("SHOW QUERY FEEDBACK FOR t").rows == []
    finally:
        db.close()
