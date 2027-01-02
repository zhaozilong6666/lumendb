"""Presto HBO 式参数敏感执行历史 oracle（PVLDB 17(12):4077-4089, 2024）。

EXPLAIN ANALYZE 按查询模板 + 统计版本 + 参数选择率桶记录算子级真实行数；
同模板同参数桶的后续 EXPLAIN 用历史基数覆盖 CBO 估计；换参数桶或
ANALYZE 改变统计版本后自动失效；TTL 过期不再复用。
"""

from __future__ import annotations

import pytest

from lumendb.catalog.feedback import FeedbackModel
from lumendb.engine.database import Database


def test_hbo_ttl_and_bucket_invalidation():
    fb = FeedbackModel()
    fb.record_hbo("tmpl", "stats1", "t.g=:1", {"Scan t": 900.0}, now=1000.0)
    fb.set_hbo_context("tmpl", "stats1", "t.g=:1")
    assert fb.hbo_lookup(now=1000.0) == {"Scan t": 900.0}
    assert fb.hbo_lookup(now=1000.0 + fb.HBO_TTL_SECONDS + 1) is None
    fb.set_hbo_context("tmpl", "stats2", "t.g=:1")
    assert fb.hbo_lookup(now=1000.0) is None
    fb.set_hbo_context("tmpl", "stats1", "t.g=:5")
    assert fb.hbo_lookup(now=1000.0) is None
    fb.set_hbo_context("tmpl", "stats1", "t.g=:1")
    fb.record_hbo("tmpl", "stats1", "t.g=:1", {"Scan t": 100.0}, now=1001.0)
    assert fb.hbo_lookup(now=1001.0) == {"Scan t": 0.4 * 100.0 + 0.6 * 900.0}
    assert fb.hbo_entries()[0][2] == 2
    fb.clear_hbo_context()


def test_explain_uses_parameter_sensitive_history(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT, g INT)")
        db.execute_one(
            "INSERT INTO t VALUES "
            + ", ".join(f"({i}, {1 if i < 900 else i - 898})" for i in range(1000))
        )
        db.execute_one("ANALYZE t")
        hot = "SELECT id FROM t WHERE g = 1"
        cold = "SELECT id FROM t WHERE g = 50"

        db.execute_one("EXPLAIN ANALYZE " + hot)
        assert db.execute_one("SHOW PLAN HISTORY").rows
        hot_plan = "\n".join(str(r[0]) for r in db.execute_one("EXPLAIN " + hot).rows)
        assert "HBO 历史基数" in hot_plan
        cold_plan = "\n".join(str(r[0]) for r in db.execute_one("EXPLAIN " + cold).rows)
        assert "HBO 历史基数" not in cold_plan

        # 数据变化 + ANALYZE 更新统计版本后，旧模板历史失效
        db.execute_one(
            "INSERT INTO t VALUES " + ", ".join(f"({1000 + i}, 1)" for i in range(100))
        )
        db.execute_one("ANALYZE t")
        fresh = "\n".join(str(r[0]) for r in db.execute_one("EXPLAIN " + hot).rows)
        assert "HBO 历史基数" not in fresh
    finally:
        db.close()
