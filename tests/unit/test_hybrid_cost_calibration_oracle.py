"""Hybrid Cost Modeling 式算子代价校准 oracle（TKDE 2025, doi:10.1109/TKDE.2024.3484954）。

EXPLAIN ANALYZE 按算子实测耗时与估计代价的比值做 EMA 校准；
SHOW COST CALIBRATION 只读导出 ms/cost、观测次数与相对因子；
EXPLAIN 计划行用 cal× 标注相对算子校准，且查询语义与结果不变。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from lumendb.catalog.feedback import FeedbackModel
from lumendb.engine.database import Database


def test_feedback_ema_and_relative_factor():
    fb = FeedbackModel()
    fb.record_op_cost("hashjoin", actual_ms=20.0, estimated_cost=10.0)
    fb.record_op_cost("seqscan", actual_ms=5.0, estimated_cost=10.0)
    entries = {op: (ratio, n, rel) for op, ratio, n, rel in fb.op_cost_entries()}
    assert entries["hashjoin"][0] == pytest.approx(2.0)
    assert entries["hashjoin"][1] == 1
    assert entries["seqscan"][0] == pytest.approx(0.5)
    assert entries["hashjoin"][2] == pytest.approx(1.6)
    assert fb.op_cost_factor("hashjoin") == pytest.approx(1.6)
    # EMA α=0.3
    fb.record_op_cost("hashjoin", actual_ms=10.0, estimated_cost=10.0)
    assert fb.op_cost_factor("hashjoin") == pytest.approx((0.3 * 1.0 + 0.7 * 2.0) / 1.1)


def test_explain_analyze_records_operator_calibration(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT, grp INT)")
        db.execute_one(
            "INSERT INTO t VALUES " + ", ".join(f"({i}, {i % 10})" for i in range(300))
        )
        db.execute_one("ANALYZE t")
        sql = "SELECT id FROM t WHERE grp = 3"
        expected = db.execute_one(sql).rows
        text = "\n".join(
            str(r[0])
            for r in db.execute_one("EXPLAIN ANALYZE " + sql).rows
        )
        assert "cal×" in text
        assert sorted(db.execute_one(sql).rows) == sorted(expected)

        rows = db.execute_one("SHOW COST CALIBRATION").rows
        assert rows
        ops = {r[0].lower() for r in rows}
        assert "scan" in ops
        assert all(float(r[1]) > 0 and int(r[2]) >= 1 for r in rows)
        filtered = db.execute_one("SHOW COST CALIBRATION FOR scan").rows
        assert len(filtered) == 1 and filtered[0][0].lower() == "scan"
    finally:
        db.close()
