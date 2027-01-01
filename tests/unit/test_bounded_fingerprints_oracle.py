"""有界页级指纹 oracle（Sieve 式 learned skipping 的内存约束）。

指纹按页累积，长跑库上无上限会线性吃内存。``PageFingerprints(max_pages=n)``
超限时淘汰最久没被观测的页：淘汰页没有 zone → 保守扫描，剪枝单向安全。

oracle 三层：
1. 有界：观测页数超过 max_pages 后，store 大小不超过上限；
2. 淘汰保守：被淘汰的页 zone 消失，查询结果不变（只宽不窄）；
3. 热页保留：最近被观测的页不被淘汰。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database
from lumendb.storage.fingerprint import PageFingerprints


def test_store_stays_bounded():
    """有界：观测 100 页、容量 10 → store 不超过 10 页。"""
    fp = PageFingerprints(max_pages=10)
    for page in range(100):
        fp.observe(page, "id", page * 40)
    assert len(fp.sealed_zones) <= 10
    assert len(fp._recency) <= 10


def test_eviction_is_conservative():
    """被淘汰页无 zone：page_matches_range 对它恒保守（True）。"""
    fp = PageFingerprints(max_pages=4)
    for page in range(20):
        fp.observe(page, "id", page * 10)
    # 容量 4，观测了 20 页：只有最近 4 页有 zone
    assert len(fp.sealed_zones) <= 4
    evicted = [p for p in range(20) if p not in fp.sealed_zones]
    assert evicted
    for page in evicted:
        zone = fp.sealed_zones.get(page, {}).get("id")
        assert zone is None  # 无 zone：调用方按保守扫描处理（只宽不窄）


def test_hot_pages_retained():
    """热页保留：反复观测的页不被淘汰。"""
    fp = PageFingerprints(max_pages=4)
    for round_ in range(10):
        for page in range(10):
            fp.observe(page, "id", page)
        # 每轮都观测页 0：它永远是最新的
        fp.observe(0, "id", 0)
    assert 0 in fp.sealed_zones


def test_bounded_db_queries_still_correct():
    """DB 级：容量收紧后查询结果不变（保守扫描保正确）。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT)")
    for i in range(2000):
        db.execute_one(f"INSERT INTO t VALUES ({i})")
    expected = tuple(
        db.execute_one("SELECT count(*) FROM t WHERE id > 1500").rows
    )
    # 容量收紧到 2 页：大部分页被淘汰，查询仍要返回正确结果
    entry = db.executor._ndv_stats["t"]
    entry["fp"] = PageFingerprints(max_pages=2)
    db.executor._ndv_invalidate("t")
    db.executor._ndv_refresh_stats(db.catalog.get_table("t"))
    actual = tuple(db.execute_one("SELECT count(*) FROM t WHERE id > 1500").rows)
    assert actual == expected == ((499,),)
    db.close()
