"""TUNE REGRESSIONS oracle（回归诊断驱动的统计自愈闭环）。

SHOW PLAN REGRESSIONS 只报警指路，TUNE REGRESSIONS 把"统计未采集/过期 →
建议 ANALYZE"落成动作，并清掉在旧统计下采集的慢样本，避免哨兵重复报警；
其它归因留给人工复查，不盲目重采。oracle 四层：

1. 统计过期回归被 ANALYZE 自愈，旧样本清除；
2. 统计未采集回归同样自愈；
3. 非统计归因只报需人工复查且保留样本；
4. FOR table 只修目标表的回归。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    db.execute_one("CREATE TABLE u (id INT, v INT)")
    db.execute_one("INSERT INTO t VALUES " + ", ".join(f"({i}, {i % 5})" for i in range(200)))
    db.execute_one("INSERT INTO u VALUES " + ", ".join(f"({i}, {i % 5})" for i in range(200)))
    return db


def _inject_regression(db: Database, table: str) -> tuple:
    fp = ("Aggregate", ("Filter", ("Scan", table)))
    for ms in (1.0, 1.1, 1.2):
        db.executor._note_plan_sample(fp, ms)
    db.executor._note_plan_sample(fp, 9.0)
    return fp


def test_tune_regressions_heals_stale_stats():
    """统计过期归因 → 自动 ANALYZE 并清除旧回归样本。"""
    db = _db()
    try:
        _inject_regression(db, "t")
        t = db.catalog.get_table("t")
        t.stats_rows = 400
        t.rows_modified_since_analyze = 100
        res = db.execute_one("TUNE REGRESSIONS FOR t")
        assert [c.name for c in res.columns] == ["table", "diagnosis", "action"]
        assert len(res.rows) == 1
        assert res.rows[0][0] == "t" and res.rows[0][2] == "已 ANALYZE"
        assert "ANALYZE" in res.rows[0][1]
        assert t.rows_modified_since_analyze == 0
        assert t.column_stats.get("id") is not None
        assert db.execute_one("SHOW PLAN REGRESSIONS").rows == []
    finally:
        db.close()


def test_tune_regressions_heals_unanalyzed_table():
    """统计未采集归因 → 自动 ANALYZE。"""
    db = _db()
    try:
        _inject_regression(db, "t")
        t = db.catalog.get_table("t")
        t.stats_rows = -1
        res = db.execute_one("TUNE REGRESSIONS FOR t")
        assert res.rows[0][2] == "已 ANALYZE"
        assert "未采集" in res.rows[0][1]
        assert t.stats_rows > 0
    finally:
        db.close()


def test_tune_regressions_keeps_non_stats_cause_for_manual_review():
    """统计新鲜时归因为数据增长/索引变化：不重采，保留样本供复查。"""
    db = _db()
    try:
        fp = _inject_regression(db, "t")
        db.execute_one("ANALYZE t")
        res = db.execute_one("TUNE REGRESSIONS FOR t")
        assert len(res.rows) == 1
        assert res.rows[0][2] == "需人工复查"
        assert "复查" in res.rows[0][1]
        assert fp in db.executor._plan_history
        assert len(db.execute_one("SHOW PLAN REGRESSIONS").rows) == 1
    finally:
        db.close()


def test_tune_regressions_for_table_isolates_other_tables():
    """FOR t 只修 t 的回归，u 的回归样本不动。"""
    db = _db()
    try:
        fp_t = _inject_regression(db, "t")
        fp_u = _inject_regression(db, "u")
        for name in ("t", "u"):
            tb = db.catalog.get_table(name)
            tb.stats_rows = 400
            tb.rows_modified_since_analyze = 100
        res = db.execute_one("TUNE REGRESSIONS FOR t")
        assert [r[0] for r in res.rows] == ["t"]
        assert fp_t not in db.executor._plan_history
        assert fp_u in db.executor._plan_history
        assert len(db.execute_one("SHOW PLAN REGRESSIONS").rows) == 1
    finally:
        db.close()
