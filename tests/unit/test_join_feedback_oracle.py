"""连接基数反馈 oracle（ISOMER / LEO 式 EXPLAIN ANALYZE 闭环）。

ANALYZE + NDV 感知估计仍会漏掉列间相关性：两列各自 NDV=10，但值完全相关
时多键连乘把选择率估成 1/100，真实是 1/10。EXPLAIN ANALYZE 用真实 HashJoin
输出行数校准规范化连接键集合的乘性因子，后续 EXPLAIN 立即受益。oracle 四层：

1. 估计误差 10× → 反馈因子 10 → 下次估计贴近真实；
2. 键序/左右方向无关与别名还原；
3. 不同连接键集合互不污染，invalidate_table 清空；
4. EMA(α=0.4) 与 [0.05, 20] 夹取。
"""

from __future__ import annotations

import re
import tempfile
from pathlib import Path

import pytest

from lumendb.catalog.feedback import FeedbackModel
from lumendb.engine.database import Database


def _join_rows(db: Database, sql: str) -> float:
    for line in db.execute_one("EXPLAIN " + sql).rows:
        if "HashJoin" in line[0]:
            match = re.search(r"rows≈([0-9.]+)", line[0])
            assert match is not None, line[0]
            return float(match.group(1))
    raise AssertionError("plan 中没有 HashJoin")


def _db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (a INT, b INT, x INT)")
    db.execute_one("CREATE TABLE u (a INT, b INT, x INT)")
    # a 与 b 完全相关：各 NDV=10，但 (a,b) 组合 NDV=10，非 100
    db.execute_one(
        "INSERT INTO t VALUES "
        + ", ".join(f"({i % 10}, {i % 10}, {i % 7})" for i in range(1000))
    )
    db.execute_one(
        "INSERT INTO u VALUES "
        + ", ".join(f"({i % 10}, {i % 10}, {i % 7})" for i in range(1000))
    )
    db.execute_one("ANALYZE t")
    db.execute_one("ANALYZE u")
    return db


def test_join_feedback_corrects_column_correlation():
    """两键相关导致 10× 低估；EXPLAIN ANALYZE 一次观测即校准到真值。"""
    db = _db()
    try:
        sql = "SELECT * FROM t JOIN u ON t.a = u.a AND t.b = u.b"
        before = _join_rows(db, sql)
        assert before == pytest.approx(10000)
        report = db.execute_one("EXPLAIN ANALYZE " + sql)
        assert "Execution:" in report.rows[-1][0]
        entries = db.execute_one("SHOW JOIN FEEDBACK").rows
        assert entries == [("t.a = u.a, t.b = u.b", "10.0000", 1)]
        after = _join_rows(db, sql)
        assert after == pytest.approx(100000, rel=0.05)
        assert "连接反馈×10.00" in db.execute_one("EXPLAIN " + sql).rows[1][0]
    finally:
        db.close()


def test_alias_and_direction_normalization():
    """表别名与等值方向归一化到同一反馈键；不同键集隔离。"""
    model = FeedbackModel()
    model.record_join(
        [(("T", "A"), ("U", "B")), (("U", "C"), ("T", "D"))],
        actual=200.0,
        estimated=100.0,
    )
    assert model.join_factor([
        (("u", "c"), ("t", "d")),
        (("t", "a"), ("u", "b")),
    ]) == pytest.approx(2.0)
    assert model.join_factor([(("t", "a"), ("u", "b"))]) == 1.0
    assert len(model.join_entries()) == 1
    assert "t.a = u.b" in model.join_entries()[0][0]
    model.invalidate_table("U")
    assert model.join_entries() == []


def test_explain_analyze_alias_join_uses_base_tables():
    """别名 JOIN 通过子树 Scan.alias 还原基表名后写入反馈视图。"""
    db = _db()
    try:
        sql = "SELECT * FROM t p JOIN u q ON p.a = q.a AND p.b = q.b"
        db.execute_one("EXPLAIN ANALYZE " + sql)
        assert db.execute_one("SHOW JOIN FEEDBACK FOR t").rows == [
            ("t.a = u.a, t.b = u.b", "10.0000", 1)
        ]
        assert db.execute_one("SHOW JOIN FEEDBACK FOR u").rows == [
            ("t.a = u.a, t.b = u.b", "10.0000", 1)
        ]
        assert _join_rows(db, sql) == pytest.approx(100000, rel=0.05)
    finally:
        db.close()


def test_join_feedback_ema_and_clamp():
    """EMA α=0.4 平滑多次观测，极端比值夹在 [0.05, 20]。"""
    model = FeedbackModel()
    keys = [(("a", "k"), ("b", "k"))]
    model.record_join(keys, actual=200.0, estimated=100.0)
    assert model.join_factor(keys) == pytest.approx(2.0)
    model.record_join(keys, actual=100.0, estimated=100.0)
    assert model.join_factor(keys) == pytest.approx(1.6)
    model.record_join(keys, actual=1e9, estimated=1.0)
    assert model.join_factor(keys) == pytest.approx(0.4 * 20.0 + 0.6 * 1.6)
    model.record_join(keys, actual=1.0, estimated=1e9)
    assert model.join_factor(keys) == pytest.approx(0.4 * 0.05 + 0.6 * 8.96)
