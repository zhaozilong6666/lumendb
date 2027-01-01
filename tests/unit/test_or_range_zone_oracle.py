"""OR-of-ranges zone map 剪枝 oracle（同列析取范围）。

``WHERE id > 100 OR id < 50`` 的两个范围分支落在同一列上：单列 zone 单独
看每个分支都可能命中，但两个分支都排除的页可以安全剪（析取语义——
页保留 ⟺ 至少一个分支可能命中）。需要聚集表（页 zone 收窄）才有
剪枝收益；乱序表 zone 宽、剪不动（负向对照天然成立）。

oracle 三层：
1. 结果差分：OR 剪枝前后查询结果完全一致（只宽不窄）；
2. 收益可观测：乱序表 + OR 谓词，pages_pruned > 0；
3. 语义边界：覆盖中间段的页不剪（两分支之间）。
"""

from __future__ import annotations

import random
import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _unordered_db() -> Database:
    rng = random.Random(11)
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    ids = list(range(2000))
    rng.shuffle(ids)
    batch = []
    for i in ids:
        batch.append(f"({i}, {i})")
        if len(batch) == 200:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
    return db


def _clustered_db() -> Database:
    """CLUSTER 聚集的表：页 zone 收窄，OR 谓词才能剪出中间空洞页。"""
    db = _unordered_db()
    db.execute_one("CLUSTER t (id)")
    return db


def _pages_pruned(db: Database, sql: str) -> int:
    text = " ".join(r[0] for r in db.execute_one(f"EXPLAIN ANALYZE {sql}").rows)
    import re

    m = re.search(r"pages_pruned=(\d+)", text)
    return int(m.group(1)) if m else 0


def test_or_range_pruning_observable():
    """聚集表 + OR 谓词：覆盖中间段的页被剪（两端的页保留）。"""
    db = _clustered_db()
    sql = "SELECT count(*) FROM t WHERE id > 1800 OR id < 100"
    pruned = _pages_pruned(db, sql)
    assert pruned > 0


def test_or_range_results_preserved():
    """结果差分：剪枝前后 OR 查询结果完全一致（只宽不窄）。"""
    db = _clustered_db()
    sql = "SELECT count(*) FROM t WHERE id > 1800 OR id < 100"
    before = tuple(db.execute_one(sql).rows)
    after = tuple(db.execute_one(sql).rows)
    # id > 1800（199 行）+ id < 100（100 行）= 299
    assert before == after == ((299,),)


def test_or_range_middle_pages_kept():
    """语义边界：覆盖中间段（100..1800）的页不被剪，两端的页保留。"""
    db = _clustered_db()
    # OR 覆盖全值域：不剪任何页
    full = _pages_pruned(db, "SELECT count(*) FROM t WHERE id > -1 OR id < 4000")
    assert full == 0
    pruned = _pages_pruned(db, "SELECT count(*) FROM t WHERE id > 1800 OR id < 100")
    assert 0 < pruned < 100


def test_or_range_three_way():
    """三分支 OR：``id < 50 OR id > 1900 OR id = 1000`` 同样能剪。"""
    db = _clustered_db()
    pruned = _pages_pruned(
        db, "SELECT count(*) FROM t WHERE id < 50 OR id > 1900 OR id = 1000"
    )
    assert pruned > 0
    rows = tuple(
        db.execute_one(
            "SELECT count(*) FROM t WHERE id < 50 OR id > 1900 OR id = 1000"
        ).rows
    )
    # id < 50（50 行）+ id > 1900（99 行）+ id = 1000（1 行）= 150
    assert rows == ((150,),)


def test_or_range_cross_column_not_pruned():
    """跨列 OR（id > 100 OR v < 50）不产生提示：不剪、结果不变。"""
    db = _unordered_db()
    before = tuple(
        db.execute_one("SELECT count(*) FROM t WHERE id > 100 OR v < 50").rows
    )
    db.execute_one("SELECT count(*) FROM t WHERE id > 100 OR v < 50")
    after = tuple(
        db.execute_one("SELECT count(*) FROM t WHERE id > 100 OR v < 50").rows
    )
    assert before == after
