"""反馈模型目录持久化 oracle（Bespoke-Card / AdaNDV / ISOMER / Hybrid Cost Modeling）。

EXPLAIN ANALYZE 学到的选择率、NDV、连接基数与算子代价校准写入目录快照，
重开数据库后仍然生效；空反馈不写目录，旧目录向前兼容。
"""

from __future__ import annotations

import pytest

from lumendb.catalog.feedback import FeedbackModel
from lumendb.engine.database import Database


def test_feedback_json_roundtrip_and_legacy_compat():
    fb = FeedbackModel()
    fb.record("t", "a", "=", 5, 0.2, numeric_bounds=(0.0, 100.0))
    fb.record_ndv("t", "a", actual=25.0, estimated=100.0)
    fb.record_join([(("t", "a"), ("u", "b"))], actual=500.0, estimated=100.0)
    fb.record_op_cost("HashJoin", actual_ms=12.0, estimated_cost=6.0)
    restored = FeedbackModel.from_json(fb.to_json())
    assert restored.lookup("t", "a", "=", 5) == pytest.approx(0.2)
    assert restored.ndv_factor("t", "a") == pytest.approx(0.25)
    assert restored.join_factor([(("t", "a"), ("u", "b"))]) == pytest.approx(5.0)
    assert restored.op_cost_entries()[0][0] == "hashjoin"
    assert FeedbackModel.from_json(None).empty()
    assert FeedbackModel.from_json({"store": "broken"}).empty()


def test_feedback_survives_reopen(tmp_path):
    path = tmp_path / "db"
    db = Database(path)
    try:
        db.execute_one("CREATE TABLE t (id INT, g INT)")
        db.execute_one("CREATE TABLE u (id INT, g INT)")
        db.execute_one(
            "INSERT INTO t VALUES " + ", ".join(f"({i}, {i % 100})" for i in range(400))
        )
        db.execute_one(
            "INSERT INTO u VALUES " + ", ".join(f"({i}, {i % 20})" for i in range(200))
        )
        db.execute_one("ANALYZE t")
        db.execute_one("ANALYZE u")
        db.execute_one("EXPLAIN ANALYZE SELECT id FROM t WHERE g = 3")
        db.execute_one(
            "EXPLAIN ANALYZE SELECT t.id FROM t JOIN u ON t.g = u.g"
        )
        db.execute_one("EXPLAIN ANALYZE SELECT g FROM t GROUP BY g")
        before_ndv = db.execute_one("SHOW NDV CALIBRATION").rows
        before_join = db.execute_one("SHOW JOIN FEEDBACK").rows
        before_sel = db.execute_one("SHOW QUERY FEEDBACK").rows
        before_cost = db.execute_one("SHOW COST CALIBRATION").rows
        assert before_ndv and before_join and before_sel and before_cost
        assert db.execute_one("FLUSH QUERY FEEDBACK").rows == [("flushed",)]
    finally:
        db.close()

    db2 = Database(path)
    try:
        assert db2.execute_one("SHOW NDV CALIBRATION").rows == before_ndv
        assert db2.execute_one("SHOW JOIN FEEDBACK").rows == before_join
        assert db2.execute_one("SHOW QUERY FEEDBACK").rows == before_sel
        assert db2.execute_one("SHOW COST CALIBRATION").rows == before_cost
        # 新会话的绑定器直接读取恢复后的连接/算子校准因子
        key = [(("t", "g"), ("u", "g"))]
        assert db2.catalog.feedback.join_factor(key) == db.catalog.feedback.join_factor(key)
        assert db2.catalog.feedback.op_cost_entries() == db.catalog.feedback.op_cost_entries()
    finally:
        db2.close()
