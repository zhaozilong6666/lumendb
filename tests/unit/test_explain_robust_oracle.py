"""EXPLAIN ROBUST oracle（PAR²QO 式选择率不确定性敏感性画像）。

单点代价最优计划在选择率估计偏差下可能剧烈退化。LumenDB 在均衡探测点
``[0.25, 0.5, 1, 2, 4]`` 缩放谓词选择率并重绑查询，报告每点估计代价、
计划形状、访问路径与最大代价遗憾比。oracle 四层：

1. 带谓词查询随选择率放大代价上升，遗憾比判敏感；
2. 无谓词全表扫描各点代价一致，判稳定（负向对照）；
3. 探测结束恢复 scale=1，不影响后续 EXPLAIN；
4. 不支持 ANALYZE / DML，明确拒绝。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError


def _db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    db.execute_one(
        "INSERT INTO t VALUES " + ", ".join(f"({i}, {i % 50})" for i in range(1000))
    )
    db.execute_one("ANALYZE t")
    return db


def test_robust_profile_detects_selectivity_sensitivity():
    """选择性谓词随 scale 放大代价上升，遗憾比 > 1.5 判敏感。"""
    db = _db()
    try:
        # 自连接放大选择率误差：代价随选择率扰动呈平方级变化
        res = db.execute_one(
            "EXPLAIN ROBUST SELECT * FROM t a JOIN t b ON a.v = b.v WHERE a.v = 7"
        )
        assert [c.name for c in res.columns] == [
            "scale", "estimated_cost", "plan_shape", "indexes", "verdict",
        ]
        assert [r[0] for r in res.rows] == [0.25, 0.5, 1.0, 2.0, 4.0]
        costs = [float(r[1]) for r in res.rows]
        assert costs == sorted(costs)
        assert costs[-1] / costs[0] > 1.5
        assert all(r[4] == "敏感" for r in res.rows)
        assert "遗憾比" in res.tag
        assert getattr(db.catalog, "_selectivity_scale", 1.0) == 1.0
    finally:
        db.close()


def test_robust_profile_stable_without_predicate():
    """负向对照：无谓词全表扫描对所有选择率扰动都不变，判稳定。"""
    db = _db()
    try:
        res = db.execute_one("EXPLAIN ROBUST SELECT * FROM t")
        assert len({r[1] for r in res.rows}) == 1
        assert all(r[4] == "稳定" for r in res.rows)
    finally:
        db.close()


def test_robust_does_not_leak_scale_into_later_explain():
    """探测结束后 scale 复原，后续普通 EXPLAIN 代价与基线一致。"""
    db = _db()
    try:
        sql = "SELECT * FROM t WHERE v = 7"
        before = db.execute_one("EXPLAIN " + sql).rows
        db.execute_one("EXPLAIN ROBUST " + sql)
        assert db.execute_one("EXPLAIN " + sql).rows == before
    finally:
        db.close()


def test_robust_rejects_analyze_and_dml():
    """ANALYZE / 非 SELECT 明确拒绝，不产生半截画像。"""
    db = _db()
    try:
        with pytest.raises(NotSupportedError, match="不能与 ANALYZE 同用"):
            db.execute_one("EXPLAIN ROBUST ANALYZE SELECT * FROM t")
        with pytest.raises(NotSupportedError, match="只支持 SELECT 查询"):
            db.execute_one("EXPLAIN ROBUST INSERT INTO t VALUES (1, 1)")
    finally:
        db.close()
