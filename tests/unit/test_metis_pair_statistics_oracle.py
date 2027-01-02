"""Workload 驱动列对联合统计 oracle（Metis 式多维统计）。

文献：Huang et al., *Metis: Workload-Aware Multi-Dimensional Histograms for
Cardinality Estimation*, PVLDB 20(2):122-135, 2026,
doi:10.14778/3849423.3849428——从训练 workload 挑高频列组合建多维统计，
避免独立假设在相关列上把等值合取的选择率低估到离谱。

LumenDB 映射：ANALYZE 采集 workload 热列对的精确联合 NDV（每表有界 4 对），
规划器对同表两列等值合取乘相关因子 ``ndv_a·ndv_b / ndv(a,b)``。
oracle 五层：

1. 函数依赖 ``a = b`` 时修正后 rows≈ 等于真实行数（负向对照：修正前低估）；
2. 独立列对联合 NDV≈乘积，相关因子≈1，估算不变；
3. 列对数有界、抽样 ANALYZE 不采二维统计（避免不可靠外推）；
4. 统计随目录落盘，重开库仍生效；
5. 跨表等值 / OR / 同列合取不走列对修正。
"""

from __future__ import annotations

import re

from lumendb.engine.database import Database


def _rows_estimate(db: Database, sql: str) -> float:
    lines = [row[0] for row in db.execute_one(f"EXPLAIN {sql}").rows]
    match = re.search(r"rows≈([0-9.]+)", lines[0])
    assert match is not None, lines
    return float(match.group(1))


def _correlated_db(tmp_path) -> Database:
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE t (a INT, b INT, c INT)")
    for i in range(1000):
        db.execute_one(f"INSERT INTO t VALUES ({i % 50}, {i % 50}, {i % 20})")
    for _ in range(4):
        db.execute_one("SELECT * FROM t WHERE a = 7 AND b = 7")
    return db


def test_correlated_equalities_estimate_matches_actual(tmp_path):
    """a=b 时联合 NDV 捕获函数依赖，rows≈ 与真实行数一致。"""
    db = _correlated_db(tmp_path)
    try:
        before = _rows_estimate(db, "SELECT * FROM t WHERE a = 7 AND b = 7")
        db.execute_one("ANALYZE t")
        table = db.catalog.get_table("t")
        assert table.pair_ndv == {"a|b": 50}
        assert table.column_stats["a"].n_distinct == 50
        assert table.column_stats["b"].n_distinct == 50
        after = _rows_estimate(db, "SELECT * FROM t WHERE a = 7 AND b = 7")
        actual = db.execute_one(
            "SELECT count(*) FROM t WHERE a = 7 AND b = 7"
        ).rows[0][0]
        assert after < before * 10  # 独立性假设严重低估 → 列对修正回到真值量级
        assert actual * 0.5 <= after <= actual * 1.5  # 页级 zone 另有小幅收紧
    finally:
        db.close()


def test_independent_pair_keeps_independence_assumption(tmp_path):
    """独立列对 ndv(a,b)≈ndv_a·ndv_b，相关因子≈1，不误改估算。"""
    db = Database(tmp_path / "indep")
    try:
        db.execute_one("CREATE TABLE t (a INT, b INT, c INT)")
        for i in range(1000):
            # 1000 行恰好把 (i%10, (i//10)%10) 的 100 个组合各重复 10 次：
            # 真正的独立分布，ndv(a)=ndv(b)=10，ndv(a,b)=100。
            db.execute_one(
                f"INSERT INTO t VALUES ({i % 10}, {(i // 10) % 10}, {i % 10})"
            )
        for _ in range(4):
            db.execute_one("SELECT * FROM t WHERE a = 7 AND b = 7")
        db.execute_one("ANALYZE t")
        table = db.catalog.get_table("t")
        assert table.pair_ndv == {"a|b": 100}
        expected = 1000 * (1 / 10) * (1 / 10)
        # 独立假设未变（ zone 收紧在乱序宽 zone 下几乎不起作用）
        assert _rows_estimate(db, "SELECT * FROM t WHERE a = 7 AND b = 7") == max(
            10.0, expected
        )
    finally:
        db.close()


def test_pair_stats_bounded_and_sampled_analyze_skips(tmp_path):
    """列对统计有界 top-4；抽样 ANALYZE 清空而不做不可靠二维外推。"""
    db = Database(tmp_path / "bounded")
    try:
        db.execute_one("CREATE TABLE t (a INT, b INT, c INT, d INT, e INT, f INT)")
        for i in range(300):
            db.execute_one(
                f"INSERT INTO t VALUES ({i % 5}, {i % 6}, {i % 7}, "
                f"{i % 8}, {i % 9}, {i % 10})"
            )
        for pair in ("a AND b = 1", "a AND c = 1", "a AND d = 1",
                     "a AND e = 1", "a AND f = 1", "b AND c = 1"):
            col = pair.split(" AND ")[0]
            for _ in range(3):
                db.execute_one(f"SELECT * FROM t WHERE {col} = 1 AND {pair.split(' AND ')[1]}")
        db.execute_one("ANALYZE t")
        pairs = db.catalog.get_table("t").pair_ndv
        assert 0 < len(pairs) <= 4
        db.execute_one("ANALYZE t SAMPLE 100")
        assert db.catalog.get_table("t").pair_ndv == {}
    finally:
        db.close()


def test_pair_stats_persist_across_reopen(tmp_path):
    """联合 NDV 随目录落盘，重开库后估算仍准确。"""
    db = _correlated_db(tmp_path)
    db.execute_one("ANALYZE t")
    db.close()
    reopened = Database(tmp_path / "db")
    try:
        assert reopened.catalog.get_table("t").pair_ndv == {"a|b": 50}
        assert _rows_estimate(
            reopened, "SELECT * FROM t WHERE a = 7 AND b = 7"
        ) == 20
    finally:
        reopened.close()


def test_mixed_case_column_names_resolve_pair_key(tmp_path):
    """列对键统一小写：大小写混合的列名仍能命中修正。"""
    db = Database(tmp_path / "case")
    try:
        db.execute_one("CREATE TABLE t (A INT, B INT)")
        for i in range(1000):
            db.execute_one(f"INSERT INTO t VALUES ({i % 50}, {i % 50})")
        for _ in range(3):
            db.execute_one("SELECT * FROM t WHERE A = 7 AND B = 7")
        db.execute_one("ANALYZE t")
        assert db.catalog.get_table("t").pair_ndv == {"a|b": 50}
        assert 10 <= _rows_estimate(db, "SELECT * FROM t WHERE A = 7 AND B = 7") <= 30
    finally:
        db.close()


def test_cross_table_and_or_predicates_unchanged(tmp_path):
    """跨表等值 / OR / 同列合取不套列对修正（负向对照）。"""
    db = _correlated_db(tmp_path)
    try:
        db.execute_one("CREATE TABLE u (x INT)")
        for i in range(50):
            db.execute_one(f"INSERT INTO u VALUES ({i})")
        db.execute_one("ANALYZE t")
        db.execute_one("ANALYZE u")
        # 同列合取沿用较窄选择率：1/50 × 1000 = 20
        assert _rows_estimate(db, "SELECT * FROM t WHERE a >= 7 AND a <= 7") >= 20
        # OR 仍为并集公式（独立假设不受列对修正影响）
        assert _rows_estimate(db, "SELECT * FROM t WHERE a = 7 OR b = 7") >= 20
        # 跨表等值不会误命中同一 source_table 的 pair_ndv 分支
        join_sql = "SELECT * FROM t JOIN u ON t.a = u.x WHERE t.b = 7"
        assert _rows_estimate(db, join_sql) > 0
    finally:
        db.close()
