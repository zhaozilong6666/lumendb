"""SHOW PLAN REGRESSIONS oracle（QPR-detection 式计划回归检测）。

EXPLAIN ANALYZE 每次执行按计划形状（节点类型 + 表名的结构签名）记样本；
同一查询最新执行 > 历史中位数 2×（历史 ≥3 样本）时报回归。数据增长、统计过期、
索引被删都以"同一查询变慢"暴露。oracle 五层：

1. 样本记录：EXPLAIN ANALYZE 执行后计划形状进入历史；
2. 回归检测：稳定执行后突变的查询被报（latest > median×2）；
3. 稳定查询不报（负向对照）；
4. 诊断闭环：回归归因——统计过期的表报"建议 ANALYZE"；
5. 真实集成：bulk insert 让全表扫描变慢后，SHOW PLAN REGRESSIONS 报回归。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    for i in range(200):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 5})")
    return db


def test_plan_samples_recorded():
    """EXPLAIN ANALYZE 执行后，计划形状进入回归历史。"""
    db = _db()
    db.execute_one("EXPLAIN ANALYZE SELECT count(*) FROM t WHERE id = 1")
    ex = db.executor
    assert len(ex._plan_history) == 1
    fingerprint = next(iter(ex._plan_history))
    assert fingerprint[0] == "Project"
    assert fingerprint[1][1][1] == ("Scan", "t")


def test_regression_detected_directly():
    """检测逻辑：稳定样本后突增的执行被报（latest > median×2）。"""
    ex = _db().executor
    fp = ("Aggregate", ("Filter", ("Scan", "t")))
    for ms in (1.0, 1.1, 1.2, 1.3):
        ex._note_plan_sample(fp, ms)
    assert ex._plan_regressions() == []
    ex._note_plan_sample(fp, 10.0)  # 10 > 1.2×2
    regressions = ex._plan_regressions()
    assert len(regressions) == 1
    assert regressions[0][1] == 10.0 and regressions[0][3] > 2


def test_stable_query_not_reported():
    """负向对照：波动但稳定的执行（< 2×）不报回归。"""
    ex = _db().executor
    fp = ("Aggregate", ("Scan", "t"))
    for ms in (1.0, 1.5, 1.2, 1.4, 1.3):
        ex._note_plan_sample(fp, ms)
    assert ex._plan_regressions() == []


def test_show_plan_regressions_lists_shape():
    """SHOW PLAN REGRESSIONS 输出计划形状与中位/最新对比。"""
    from lumendb.sql.ast import ShowPlanRegressions

    ex = _db().executor
    fp = ("Aggregate", ("Filter", ("Scan", "t")))
    for ms in (1.0, 1.1, 1.2):
        ex._note_plan_sample(fp, ms)
    ex._note_plan_sample(fp, 9.0)
    res = ex._show_plan_regressions(ShowPlanRegressions())
    assert len(res.rows) == 1
    row = res.rows[0]
    assert "Scan" in row[0]
    assert row[3].endswith("x") and float(row[3][:-1]) > 2
    assert row[4]  # 诊断非空


def test_regression_diagnosis_stale_stats():
    """诊断闭环：回归归因——统计过期的表 → 建议 ANALYZE。"""
    from lumendb.sql.ast import ShowPlanRegressions

    ex = _db().executor
    fp = ("Aggregate", ("Filter", ("Scan", "t")))
    for ms in (1.0, 1.1, 1.2):
        ex._note_plan_sample(fp, ms)
    ex._note_plan_sample(fp, 9.0)
    # 直接给表设过期账：churn ≥ max(50, 10%×stats_rows)
    db = ex._catalog.get_table("t")
    db.stats_rows = 400
    db.rows_modified_since_analyze = 100  # ≥ max(50, 40)
    res = ex._show_plan_regressions(ShowPlanRegressions())
    assert any("ANALYZE" in row[4] for row in res.rows)


def test_real_regression_after_bulk_insert():
    """真实集成：bulk insert 让全表扫描变慢后，回归被报出。

    同一计划形状（Scan+Filter+Aggregate），数据从 200 行涨到 5000 行，
    扫描页数增长一个数量级以上——latest 应 > median×2。
    """
    db = _db()
    sql = "EXPLAIN ANALYZE SELECT count(*) FROM t WHERE v > -1"
    for _ in range(4):
        db.execute_one(sql)
    before = db.execute_one("SHOW PLAN REGRESSIONS").rows
    assert before == []
    for i in range(200, 5000):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 5})")
    for _ in range(3):
        db.execute_one(sql)
    after = db.execute_one("SHOW PLAN REGRESSIONS").rows
    assert len(after) >= 1
    assert any("t" in row[0] for row in after)
