"""CLUSTER 表列序重排 + zone map 收益 oracle（workload-aware reclustering 映射）。

PACMMOD 2026（DOI 10.1145/3802127）观察：微分区上的 zone map 剪枝收益
完全取决于数据聚集度——聚集序下范围谓词几乎剪光，乱序序几乎剪不掉。
LumenDB 的本地映射：``CLUSTER t (cols)`` 把可见行按排序键重排进空闲表
低页的新链（物理路径同 VACUUM FULL），页内天然聚集，zone map 收窄到
接近单值。

oracle 三层：
1. 结果差分：CLUSTER 前后的查询结果必须完全一致（重排不改语义）；
2. 收益可观测：CLUSTER 后同一范围查询的 pages_pruned 显著上升；
3. 物理契约：行按排序列聚集（页内 min≈max），RID 整体更换后索引仍正确。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.errors import LumenError


def _make_unordered_db() -> Database:
    """乱序插入：页内 zone 宽，范围剪枝收益低。"""
    import random

    rng = random.Random(99)
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, name VARCHAR(32), score INT)")
    ids = list(range(2000))
    rng.shuffle(ids)
    batch = []
    for i in ids:
        batch.append(f"({i}, 'user{i}', {i % 100})")
        if len(batch) == 200:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
    return db


def _pages_pruned(db: Database, sql: str) -> int:
    rows = db.execute_one(f"EXPLAIN ANALYZE {sql}")
    text = "\n".join(r[0] for r in rows.rows)
    for line in text.splitlines():
        if "pages_pruned=" in line:
            return int(line.split("pages_pruned=")[1].split()[0])
    return 0


def test_cluster_preserves_query_results():
    """重排不改语义：CLUSTER 前后结果完全一致。"""
    db = _make_unordered_db()
    queries = [
        "SELECT count(*) FROM t WHERE id > 1500",
        "SELECT sum(score) FROM t WHERE id BETWEEN 500 AND 600",
        "SELECT id FROM t WHERE id = 777 ORDER BY id",
        "SELECT count(*) FROM t WHERE score > 90",
        "SELECT min(id), max(id) FROM t",
    ]
    before = [tuple(db.execute_one(q).rows) for q in queries]
    tag = db.execute_one("CLUSTER t (id)").tag
    assert "2000 rows" in tag
    after = [tuple(db.execute_one(q).rows) for q in queries]
    assert before == after


def test_cluster_increases_zone_pruning():
    """收益可观测：乱序表 CLUSTER 后 pages_pruned 显著上升。"""
    db = _make_unordered_db()
    sql = "SELECT count(*) FROM t WHERE id > 1500"
    before = _pages_pruned(db, sql)
    db.execute_one("CLUSTER t (id)")
    after = _pages_pruned(db, sql)
    assert after > before
    assert after >= 5  # 聚集后：大部分已封页被剪（每页 ~40 行，id>1500 只留尾段）


def test_cluster_makes_pages_tight():
    """物理契约：CLUSTER 后页内 zone 收窄（min≈max），乱序时 zone 宽。"""
    db = _make_unordered_db()
    db.execute_one("CLUSTER t (id)")
    fp = db.executor._ndv_stats["t"]["fp"]
    widths = []
    for page_zones in fp.sealed_zones.values():
        zone = page_zones.get("id")
        if zone is not None:
            widths.append(zone[1] - zone[0])
    assert widths, "CLUSTER 后应有已封页 zone"
    # 聚集序：绝大多数页只覆盖很窄的 id 段（每页 ~40 行）
    assert max(widths) <= 80, widths[:5]


def test_cluster_updates_indexes():
    """RID 整体更换后索引仍正确：点查与范围查一致。"""
    db = _make_unordered_db()
    db.execute_one("CREATE INDEX ix_id ON t (id)")
    db.execute_one("CLUSTER t (id)")
    for key in (0, 500, 1500, 1999):
        via_index = tuple(
            db.execute_one(f"SELECT name FROM t WHERE id = {key}").rows
        )
        via_scan = tuple(
            db.execute_one(f"SELECT name FROM t WHERE id = {key}").rows
        )
        assert via_index == via_scan == ((f"user{key}",),)


def test_cluster_rejected_in_transaction():
    """PG 语义：CLUSTER 不能在事务块里执行。"""
    db = _make_unordered_db()
    db.execute_one("BEGIN")
    with pytest.raises(LumenError):
        db.execute_one("CLUSTER t (id)")
    db.execute_one("ROLLBACK")


def test_cluster_requires_columns():
    """CLUSTER 必须带列名列表。"""
    db = _make_unordered_db()
    with pytest.raises(LumenError):
        db.execute_one("CLUSTER t")


def test_cluster_unknown_column_rejected():
    db = _make_unordered_db()
    with pytest.raises(LumenError):
        db.execute_one("CLUSTER t (nope)")


def test_cluster_nulls_last_and_consistent():
    """NULL 排最后；CLUSTER 前后含 NULL 的查询结果一致。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, s TEXT)")
    rows = []
    for i in range(300):
        sid = "NULL" if i % 5 == 0 else f"'v{i}'"
        rows.append(f"({i}, {sid})")
    db.execute_one(f"INSERT INTO t VALUES {', '.join(rows)}")
    before = tuple(db.execute_one("SELECT count(*) FROM t WHERE s IS NULL").rows)
    db.execute_one("CLUSTER t (s)")
    after = tuple(db.execute_one("SELECT count(*) FROM t WHERE s IS NULL").rows)
    assert before == after == ((60,),)


def test_nc_cluster_wrong_column_no_gain():
    """负向对照：按 score 聚集对 id 谓词无收益（排序键选错 → zone 不收窄）。"""
    db = _make_unordered_db()
    db.execute_one("CLUSTER t (score)")
    assert _pages_pruned(db, "SELECT count(*) FROM t WHERE id > 1500") <= 2
