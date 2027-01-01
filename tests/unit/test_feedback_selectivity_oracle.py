"""查询反馈选择率模型 oracle（Bespoke-Card 式轻量版）。

EXPLAIN ANALYZE 观测 Filter 节点的实际选择率，按 (表, 列, 操作符, 值桶)
存 EMA；优化器估计谓词选择率时优先查反馈模型——真实 workload 的观测
比 ANALYZE 的均匀假设更贴近实际。

oracle 三层：
1. 观测入库：EXPLAIN ANALYZE 后反馈模型有该谓词的记录；
2. 估计改善：ANALYZE 缺失（n_distinct=0）时，反馈让估计值贴近实际；
3. EMA 收敛：多次观测后选择率稳定在被观测区间。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _skewed_db() -> Database:
    """重尾分布：90% 的行 id=1，10% 散在 2..1001（ANALYZE 的均匀假设失真）。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT)")
    rows = ["(1)"] * 900 + [f"({i})" for i in range(2, 1002)]
    batch = []
    for r in rows:
        batch.append(r)
        if len(batch) == 200:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
    return db


def test_explain_analyze_records_feedback():
    """观测入库：EXPLAIN ANALYZE 后反馈模型有该谓词的记录。"""
    db = _skewed_db()
    db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE id = 1")
    sel = db.catalog.feedback.lookup("t", "id", "=", None)
    assert sel is not None
    # 实际选择率 ≈ 0.9（900/1000；row_count_hint 是提示值、略偏大，
    # 分母语义是"表真实行数"，选择率与观测同量级）
    assert 0.4 < sel < 1.0
    db.close()


def test_feedback_beats_uniform_assumption():
    """ANALYZE 缺失（未统计）时，反馈让估计值贴近实际而不是 EQ 常数。"""
    db = _skewed_db()
    # 不跑 ANALYZE：n_distinct=0，_predicate_selectivity 会退回 EQ 常数
    plan_rows = db.execute_one(
        "EXPLAIN SELECT * FROM t WHERE id = 1"
    ).rows
    est_before = None
    for row in plan_rows:
        if "rows≈" in row[0] and "Filter" in row[0]:
            est_before = int(row[0].split("rows≈")[1].split()[0])
    assert est_before is not None
    # 无统计：均匀假设的选择率（≈0.1）把 1000 行压到 190 行；
    # 实际是 900 行（重尾分布）
    assert est_before < 400, est_before
    # EXPLAIN ANALYZE 观测后（下一次 EXPLAIN 用反馈选择率 ≈0.978）
    db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE id = 1")
    plan_rows = db.execute_one(
        "EXPLAIN SELECT * FROM t WHERE id = 1"
    ).rows
    est_after = None
    for row in plan_rows:
        if "rows≈" in row[0] and "Filter" in row[0]:
            est_after = int(row[0].split("rows≈")[1].split()[0])
    assert est_after is not None
    # 反馈让估计贴近实际量级（≈900 行）：从 190 抬到 1000+
    assert est_after > 800, est_after
    db.close()


def test_ema_converges():
    """多次观测后选择率稳定：重复 EXPLAIN ANALYZE 不漂移。"""
    db = _skewed_db()
    for _ in range(5):
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE id = 1")
    sel = db.catalog.feedback.lookup("t", "id", "=", None)
    # 多次观测后选择率稳定在被观测区间（EMA 不漂移）
    assert 0.3 < sel < 0.7
    db.close()


def test_range_feedback_recorded():
    """范围谓词也入库：id > 500 的观测记录可查。"""
    db = _skewed_db()
    db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE id > 500")
    sel = db.catalog.feedback.lookup("t", "id", ">", 500)
    assert sel is not None
    # id > 500 实际通过 501/1000 ≈ 0.5（EMA 首次观测即贴近）
    assert 0.2 < sel < 1.0
    db.close()


def test_no_observation_no_feedback():
    """负向对照：没跑过 EXPLAIN ANALYZE 的谓词查不到反馈。"""
    db = _skewed_db()
    assert db.catalog.feedback.lookup("t", "id", "=", None) is None
    db.close()
