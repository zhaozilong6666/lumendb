"""计划质量告警 oracle（SWatcher+/QPR-detection 式反馈闭环）。

EXPLAIN ANALYZE 时对每个带估计的节点比较「估计行数 vs 实际行数」：
偏差超过 10×（两个方向）说明优化器选计划时依据的统计已失真——统计过期
（跑 ANALYZE）或物理选择与 workload 不匹配（SHOW INDEX/CLUSTER
SUGGESTIONS）。告警文本直接给出下一步动作。

oracle 三层：
1. 统计过期：插入后不 ANALYZE，偏差 >10× → 告警出现；
2. ANALYZE 后：估计贴近实际 → 告警消失；
3. 告警可行动：文本里给出 ANALYZE / SUGGESTIONS 下一步。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _plan_text(db: Database, sql: str) -> str:
    return "\n".join(r[0] for r in db.execute_one(f"EXPLAIN ANALYZE {sql}").rows)


def test_stale_stats_triggers_warning():
    """统计过期（插入后没 ANALYZE）：选择性谓词的估计/实际偏差 >10× → 告警。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT)")
    for i in range(2000):
        db.execute_one(f"INSERT INTO t VALUES ({i})")
    text = _plan_text(db, "SELECT * FROM t WHERE id = 5")
    assert "计划质量告警" in text
    # 告警可行动：给出下一步
    assert "ANALYZE" in text or "SUGGESTIONS" in text
    db.close()


def test_analyze_clears_warning():
    """ANALYZE 后范围谓词的选择率贴近实际：告警消失。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT)")
    for i in range(2000):
        db.execute_one(f"INSERT INTO t VALUES ({i})")
    db.execute_one("ANALYZE TABLE t")
    text = _plan_text(db, "SELECT * FROM t WHERE id > 1500")
    assert "计划质量告警" not in text
    db.close()


def test_healthy_plan_no_warning():
    """估计正确的查询不告警（负向对照）。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT)")
    for i in range(100):
        db.execute_one(f"INSERT INTO t VALUES ({i})")
    db.execute_one("ANALYZE TABLE t")
    text = _plan_text(db, "SELECT count(*) FROM t")
    assert "计划质量告警" not in text
    db.close()


def test_warning_lists_ratio():
    """告警带上偏差倍数，便于判断严重程度。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT)")
    for i in range(2000):
        db.execute_one(f"INSERT INTO t VALUES ({i})")
    text = _plan_text(db, "SELECT * FROM t WHERE id = 5")
    assert "偏差" in text
    db.close()
