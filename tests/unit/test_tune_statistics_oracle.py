"""TUNE STATISTICS oracle（统计新鲜度诊断落成动作）。

UTune（arXiv:2601.18199）式不确定性感知延伸到统计维护本身：
``SHOW PLAN REGRESSIONS`` 与 ``TUNE INDEXES`` 都诊断"统计过期，先 ANALYZE"，
``TUNE STATISTICS`` 按同一门槛（未采集或 churn ≥ max(50, 10%×统计行数)）
把诊断落成动作，只重采过期表；新鲜表跳过，避免全库 ANALYZE 的 IO 放大。
oracle 五层：

1. 未采集的表被重采，stats_rows 与真实行数一致；
2. 新鲜表幂等跳过；
3. churn 过期的表按同一门槛重采（显式事务写入绕开 autostats 以固定 churn）；
4. FOR table 只作用于指定表；
5. 事务块内拒绝（与 TUNE 家族一致）。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError, SQLSyntaxError


def _db(tmp_path) -> Database:
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE t (a INT, b INT)")
    db.execute_one("CREATE TABLE u (x INT)")
    for i in range(1000):
        db.execute_one(f"INSERT INTO t VALUES ({i % 50}, {i % 50})")
        db.execute_one(f"INSERT INTO u VALUES ({i})")
    return db


def test_tune_statistics_refreshes_never_analyzed_table(tmp_path):
    """未采集统计的表被重采，并回报原因与动作。"""
    db = _db(tmp_path)
    try:
        res = db.execute_one("TUNE STATISTICS FOR t")
        assert [c.name for c in res.columns] == ["table", "reason", "action"]
        assert res.rows == [("t", "统计未采集", "已重采")]
        assert db.catalog.get_table("t").stats_rows == 1000
        assert "1 张表已重采" in res.tag
    finally:
        db.close()


def test_tune_statistics_skips_fresh_table(tmp_path):
    """新鲜表幂等跳过，重复调用不重扫。"""
    db = _db(tmp_path)
    try:
        db.execute_one("TUNE STATISTICS FOR t")
        res = db.execute_one("TUNE STATISTICS FOR t")
        assert res.rows == [("t", "统计新鲜", "跳过")]
        assert "0 张表已重采" in res.tag
    finally:
        db.close()


def test_tune_statistics_refreshes_stale_table(tmp_path):
    """churn ≥ max(50, 10%×stats_rows) 时重采，列对统计一并刷新。"""
    db = _db(tmp_path)
    try:
        db.execute_one("TUNE STATISTICS FOR t")
        # 显式事务内插入不触发 autostats，精确固定 churn=100（门槛=100）
        db.execute_one("BEGIN")
        for i in range(100):
            db.execute_one(f"INSERT INTO t VALUES ({i % 50}, {i % 50})")
        db.execute_one("COMMIT")
        assert db.catalog.get_table("t").rows_modified_since_analyze == 100
        res = db.execute_one("TUNE STATISTICS FOR t")
        assert res.rows[0][0] == "t"
        assert "统计过期（churn 100/1000）" in res.rows[0][1]
        assert res.rows[0][2] == "已重采"
        assert db.catalog.get_table("t").stats_rows == 1100
        assert db.catalog.get_table("t").rows_modified_since_analyze == 0
    finally:
        db.close()


def test_tune_statistics_for_scope_only_touches_named_table(tmp_path):
    """FOR table 只重采指定表，其它表统计保持未采集。"""
    db = _db(tmp_path)
    try:
        db.execute_one("TUNE STATISTICS FOR t")
        assert db.catalog.get_table("t").stats_rows == 1000
        assert db.catalog.get_table("u").stats_rows == -1
        res = db.execute_one("TUNE STATISTICS")
        assert [row[0] for row in res.rows] == ["t", "u"]
        assert [row[2] for row in res.rows] == ["跳过", "已重采"]
    finally:
        db.close()


def test_tune_statistics_rejects_explicit_transaction(tmp_path):
    """与 TUNE INDEXES/CLUSTER 一致：事务块内拒绝。"""
    db = _db(tmp_path)
    try:
        db.execute_one("BEGIN")
        with pytest.raises(NotSupportedError, match="TUNE 不能在事务块里执行"):
            db.execute_one("TUNE STATISTICS")
        db.execute_one("ROLLBACK")
    finally:
        db.close()


def test_tune_statistics_invalidate_feedback_clears_only_target(tmp_path):
    """INVALIDATE FEEDBACK 在重采后只清目标表的 EMA 观测，保留其它表。"""
    db = _db(tmp_path)
    try:
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE a = 7")
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM u WHERE x > 500")
        assert db.execute_one("SHOW QUERY FEEDBACK FOR t").rows
        assert db.execute_one("SHOW QUERY FEEDBACK FOR u").rows
        res = db.execute_one("TUNE STATISTICS FOR t INVALIDATE FEEDBACK")
        assert [c.name for c in res.columns] == [
            "table", "reason", "action", "feedback",
        ]
        assert res.rows[0][2:] == ("已重采", "已清空")
        assert "反馈已清空 1 张表" in res.tag
        assert db.execute_one("SHOW QUERY FEEDBACK FOR t").rows == []
        assert db.execute_one("SHOW QUERY FEEDBACK FOR u").rows
    finally:
        db.close()


def test_invalidate_feedback_only_valid_on_tune_statistics(tmp_path):
    """INVALIDATE FEEDBACK 只属于 TUNE STATISTICS，明确报错。"""
    db = _db(tmp_path)
    try:
        with pytest.raises(SQLSyntaxError, match="仅支持 TUNE STATISTICS"):
            db.execute_one("TUNE INDEXES INVALIDATE FEEDBACK")
    finally:
        db.close()
