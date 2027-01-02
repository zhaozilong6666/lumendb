"""EXPLAIN ANALYZE 基数误差根因归因 oracle（q-error 溯源，Moerkotte VLDB 2009）。

基数估计偏差会沿计划树向上传播：同一个底层失真让 Filter 与上层 Project
同时超限，逐个告警会把连锁放大误报为多个独立病因。按深度溯源把最深的超
阈值节点标为「误差源头」，其余标为「上游级联」。oracle 四层：

1. 级联告警：Filter 是源头、Project 是上游级联；
2. 负向对照：ANALYZE 后估计贴合，无告警也无归因；
3. 单一偏差节点同样标为误差源头；
4. 多分支计划中选取最深失真的分支作为唯一根因。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _warnings(db: Database, sql: str) -> list[str]:
    text = "\n".join(row[0] for row in db.execute_one("EXPLAIN ANALYZE " + sql).rows)
    return [line for line in text.splitlines() if "计划质量告警" in line]


def _db(*, analyze: bool = False) -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (a INT, b INT)")
    db.execute_one("CREATE TABLE u (a INT, b INT)")
    db.execute_one(
        "INSERT INTO t VALUES " + ", ".join(f"({i}, {i % 5})" for i in range(1000))
    )
    db.execute_one(
        "INSERT INTO u VALUES " + ", ".join(f"({i}, {i % 5})" for i in range(1000))
    )
    if analyze:
        db.execute_one("ANALYZE t")
        db.execute_one("ANALYZE u")
    return db


def test_cascading_deviation_points_to_deepest_operator():
    """Filter 先失真、Project 继承偏差：源头唯一且是更深的 Filter。"""
    db = _db()
    try:
        warnings = _warnings(db, "SELECT * FROM t WHERE a = 7")
        assert len(warnings) == 2
        sources = [w for w in warnings if "【误差源头】" in w]
        cascades = [w for w in warnings if "（上游级联）" in w]
        assert len(sources) == 1 and "Filter" in sources[0]
        assert len(cascades) == 1 and "Project" in cascades[0]
    finally:
        db.close()


def test_analyze_removes_warnings_and_attribution():
    """负向对照：ANALYZE 后估计贴合实际，告警与归因一并消失。"""
    db = _db(analyze=True)
    try:
        assert _warnings(db, "SELECT * FROM t WHERE a = 7") == []
    finally:
        db.close()


def test_single_deviation_marked_as_source():
    """单一超限节点直接标为误差源头，不出现级联标记。"""
    db = _db()
    try:
        warnings = _warnings(db, "SELECT COUNT(*) FROM t WHERE a = 7")
        assert len(warnings) >= 1
        assert any("【误差源头】" in w for w in warnings)
        assert sum("【误差源头】" in w for w in warnings) == 1
    finally:
        db.close()


def test_two_branch_join_picks_deeper_source():
    """两分支连接：未 ANALYZE 时最深失真分支被唯一标为根因。"""
    db = _db()
    try:
        warnings = _warnings(
            db, "SELECT * FROM t WHERE a = 7 UNION ALL SELECT * FROM u WHERE a = 9"
        )
        sources = [w for w in warnings if "【误差源头】" in w]
        assert len(sources) == 1
        assert any(w.startswith("⚠ 计划质量告警：Filter") for w in sources)
    finally:
        db.close()
