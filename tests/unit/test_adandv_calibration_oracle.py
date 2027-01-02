"""AdaNDV 式自适应 NDV 校正 oracle（真值 GROUP BY 观测 → 乘性反馈因子）。

零成本 NDV 估计器与抽样 ANALYZE 会系统性高估/低估不同布局的列。LumenDB 用
``EXPLAIN ANALYZE SELECT a FROM t GROUP BY a``（无过滤单列分组）的精确输出
行数作真值，按 EMA 记 ``实际/估计`` 因子，供抽样 ANALYZE 与零成本刷新使用。
oracle 五层：

1. 观测入库并给出正确因子，重复观测 EMA 收敛；
2. 抽样 ANALYZE 确实按因子缩放（与无反馈的对照库逐值对比）；
3. 全量 ANALYZE 的真值不被反馈扭曲；
4. TUNE STATISTICS ... INVALIDATE FEEDBACK 清空校准；
5. 负向对照：带 WHERE 的分组不产生 NDV 观测。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _db(path: Path, *, with_feedback: bool = True) -> Database:
    db = Database(path)
    db.execute_one("CREATE TABLE t (a INT, b INT)")
    db.execute_one(
        "INSERT INTO t VALUES " + ", ".join(f"({i % 4}, {i})" for i in range(2000))
    )
    db.execute_one("ANALYZE t")
    if with_feedback:
        # 模拟此前零成本估计器给出的高估值（真值 4，估计 16）
        db.catalog.get_table("t").column_stats["a"].n_distinct = 16
        db.execute_one("EXPLAIN ANALYZE SELECT a FROM t GROUP BY a")
    return db


def test_ndv_observation_and_ema_convergence():
    """真值 4 / 估计 16 → 因子 0.25；重复观测 EMA 围绕 0.25 收敛。"""
    db = _db(Path(tempfile.mkdtemp()) / "db")
    try:
        res = db.execute_one("SHOW NDV CALIBRATION FOR t")
        assert [c.name for c in res.columns] == [
            "table", "column", "factor", "observations",
        ]
        assert res.rows == [("t", "a", "0.2500", 1)]
        for _ in range(3):
            db.execute_one("EXPLAIN ANALYZE SELECT a FROM t GROUP BY a")
        rows = db.execute_one("SHOW NDV CALIBRATION FOR t").rows
        assert rows[0][3] == 4
        assert 0.20 <= float(rows[0][2]) <= 0.30
    finally:
        db.close()


def test_sampled_analyze_applies_factor():
    """同一 SAMPLE 100 下，有反馈库的 n_distinct = 对照库 × 校准因子。"""
    root = Path(tempfile.mkdtemp())
    control = _db(root / "control", with_feedback=False)
    tuned = _db(root / "tuned", with_feedback=True)
    try:
        control.execute_one("ANALYZE t SAMPLE 100")
        tuned.execute_one("ANALYZE t SAMPLE 100")
        base = control.catalog.get_table("t").column_stats["a"].n_distinct
        got = tuned.catalog.get_table("t").column_stats["a"].n_distinct
        factor = float(tuned.execute_one("SHOW NDV CALIBRATION").rows[0][2])
        assert got == max(1, min(int(round(base * factor)), 2000))
        assert got < base
    finally:
        control.close()
        tuned.close()


def test_full_analyze_keeps_exact_ndv():
    """全量 ANALYZE 是精确真值，不被历史反馈因子扭曲。"""
    db = _db(Path(tempfile.mkdtemp()) / "db")
    try:
        db.execute_one("ANALYZE t")
        assert db.catalog.get_table("t").column_stats["a"].n_distinct == 4
    finally:
        db.close()


def test_invalidate_feedback_clears_calibration():
    """TUNE STATISTICS ... INVALIDATE FEEDBACK 同时清空 NDV 校准。"""
    db = _db(Path(tempfile.mkdtemp()) / "db")
    try:
        assert db.execute_one("SHOW NDV CALIBRATION").rows
        db.execute_one("TUNE STATISTICS FOR t INVALIDATE FEEDBACK")
        assert db.execute_one("SHOW NDV CALIBRATION").rows == []
    finally:
        db.close()


def test_filtered_group_by_does_not_record_ndv():
    """负向对照：带 WHERE 的分组输出行数不是列 NDV，不进校准模型。"""
    db = _db(Path(tempfile.mkdtemp()) / "db", with_feedback=False)
    try:
        db.execute_one("EXPLAIN ANALYZE SELECT a FROM t WHERE b > 100 GROUP BY a")
        assert db.execute_one("SHOW NDV CALIBRATION").rows == []
    finally:
        db.close()
