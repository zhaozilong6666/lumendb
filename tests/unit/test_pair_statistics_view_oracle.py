"""SHOW COLUMN PAIR STATISTICS oracle（列对多维统计的只读可观测面）。

把 Metis 式列对联合 NDV 与单列 NDV 之间的相关因子暴露成目录视图，让
规划器的选择率修正可核查（对应 "观测 → 建议 → 行动 → 验证" 的观测层）。
oracle 四层：

1. 强相关（函数依赖 a=b）报 corr≈ndv、relation=强相关；
2. 独立列对报 corr≈1、relation=独立；
3. FOR table 只列指定表；未全量 ANALYZE 的表为空；
4. 只读：视图查询不改变数据、列统计与估算结果。
"""

from __future__ import annotations

from lumendb.engine.database import Database


def _db(tmp_path) -> Database:
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE dep (a INT, b INT)")
    db.execute_one("CREATE TABLE ind (x INT, y INT)")
    for i in range(1000):
            db.execute_one(f"INSERT INTO dep VALUES ({i % 50}, {i % 50})")
            # 真正的独立列对：100 个组合各出现 10 次
            db.execute_one(f"INSERT INTO ind VALUES ({i % 10}, {(i // 10) % 10})")
    for _ in range(4):
        db.execute_one("SELECT * FROM dep WHERE a = 7 AND b = 7")
        db.execute_one("SELECT * FROM ind WHERE x = 7 AND y = 7")
    db.execute_one("ANALYZE dep")
    db.execute_one("ANALYZE ind")
    return db


def test_view_reports_strong_correlation_and_independence(tmp_path):
    """同一视图区分强相关列对与独立列对。"""
    db = _db(tmp_path)
    try:
        res = db.execute_one("SHOW COLUMN PAIR STATISTICS")
        assert [c.name for c in res.columns] == [
            "table", "col_a", "col_b", "pair_ndv", "corr", "relation",
        ]
        rows = {r[0]: r for r in res.rows}
        assert rows["dep"][1:3] == ("a", "b")
        assert rows["dep"][3] == 50
        assert rows["dep"][4] == "50.00"
        assert rows["dep"][5] == "强相关"
        assert rows["ind"][3] == 100  # lcm(50, 20) = 50 × 20
        assert rows["ind"][4] == "1.00"
        assert rows["ind"][5] == "独立"
    finally:
        db.close()


def test_view_for_table_scope_and_empty_stats(tmp_path):
    """FOR table 只列指定表；抽样 ANALYZE 不留列对统计。"""
    db = _db(tmp_path)
    try:
        res = db.execute_one("SHOW COLUMN PAIR STATISTICS FOR ind")
        assert len(res.rows) == 1 and res.rows[0][0] == "ind"
        db.execute_one("ANALYZE ind SAMPLE 100")
        assert db.execute_one("SHOW COLUMN PAIR STATISTICS FOR ind").rows == []
        assert "0 个列对" in db.execute_one(
            "SHOW COLUMN PAIR STATISTICS FOR ind"
        ).tag
    finally:
        db.close()


def test_view_is_read_only(tmp_path):
    """只读视图不改变真实行数与 EXPLAIN 估算。"""
    db = _db(tmp_path)
    try:
        sql = "SELECT * FROM dep WHERE a = 7 AND b = 7"
        before = db.execute_one(f"EXPLAIN {sql}").rows
        db.execute_one("SHOW COLUMN PAIR STATISTICS")
        assert db.execute_one(f"EXPLAIN {sql}").rows == before
        assert db.execute_one("SELECT count(*) FROM dep").rows[0][0] == 1000
    finally:
        db.close()
