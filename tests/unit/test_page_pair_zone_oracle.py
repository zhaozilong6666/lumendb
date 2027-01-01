"""相关列对共现 zone 剪枝 oracle（Pando 式逻辑分区思想的本地映射）。

VLDB 2023 Pando（Sudhir et al., PVLDB 16(9)）的核心观察：zone map 对单列
是 [min,max]，但两个等值谓词（``a = v1 AND b = v2``）的组合可能在页内
从未出现——单列 zone 都命中、组合却不可能。用页内实际共现值集合
（page -> pair -> {(v1, v2), ...}）做必要条件判据：组合不在集合里 ⟹
该页可剪。保守方向：共现值集合是页内行集的全子集（只登记不猜），
所以「组合不在集合」是「页内无匹配行」的可靠必要条件。

负向对照证明差分不是恒真；VACUUM 失效契约与单列 zone map 共用。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.storage.fingerprint import pair_allows_value


def _make_db() -> Database:
    """功能依赖形状：每个 city 只与自己的 3 个 zip 共现（跨页分布）。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (city TEXT, zip TEXT)")
    rows = []
    for c in range(200):
        for z in range(3):
            rows.append(f"('city-{c:03d}', 'zip-{c:03d}-{z}')")
    db.execute_one(f"INSERT INTO t VALUES {', '.join(rows)}")
    return db


IMPOSSIBLE = "SELECT count(*) FROM t WHERE city = 'city-005' AND zip = 'zip-999-x'"
POSSIBLE = "SELECT count(*) FROM t WHERE city = 'city-005' AND zip = 'zip-005-1'"


def test_pair_pruning_actually_prunes():
    """不可能组合：全部已封页都被剪掉（功能依赖下共现值不含该组合）。"""
    db = _make_db()
    ex = db.executor
    ex._zone_pruned_pages = 0
    assert tuple(db.execute_one(IMPOSSIBLE).rows) == ((0,),)
    assert ex._zone_pruned_pages > 0


def test_pair_pruning_soundness_differential():
    """zone 有效与失效两态下，同一批查询结果必须完全一致。"""
    db = _make_db()
    queries = [IMPOSSIBLE, POSSIBLE, "SELECT count(*) FROM t WHERE city = 'city-005'"]
    with_zone = [tuple(db.execute_one(q).rows) for q in queries]
    db.execute_one("UPDATE t SET city = city WHERE city = 'city-000'")
    assert db.executor._ndv_stats["t"]["valid"] is False
    without_zone = [tuple(db.execute_one(q).rows) for q in queries]
    assert with_zone == without_zone
    assert with_zone[1] == ((1,),)  # 功能依赖：city-005 恰有一个 zip-005-1


def test_pair_zone_matches_page_cooccurrences():
    """封页共现值集合必须是页内真实 (city, zip) 组合的全集。"""
    db = _make_db()
    ex = db.executor
    fp = ex._ndv_stats["t"]["fp"]
    from lumendb.storage.heap import HeapFile

    heap = HeapFile(db.bp, db.catalog.get_table("t"), db.txns)
    txn = db.txns.begin()
    pages: dict[int, set[tuple]] = {}
    for rid, values in heap.scan(txn):
        pages.setdefault(rid[0], set()).add((values[0], values[1]))
    for page_id, pairs in fp.sealed_pairs.items():
        if page_id not in pages:
            continue
        for pair, co in pairs.items():
            assert co == pages[page_id], (page_id, pair)


def test_pair_unit_table():
    """判据单元：组合在共现值集合里才放行。"""
    co = {("a", 1), ("a", 2), ("b", 1)}
    assert pair_allows_value(co, "a", 1) is True
    assert pair_allows_value(co, "b", 1) is True
    assert pair_allows_value(co, "a", 3) is False
    assert pair_allows_value(co, "c", 1) is False


def test_nc_pair_overprune_detected(monkeypatch):
    """负向对照：判据恒 False（过剪）→ 合法组合查询结果偏离。"""
    db = _make_db()
    baseline = tuple(db.execute_one(POSSIBLE).rows)
    import lumendb.engine.executor as ex_mod

    monkeypatch.setattr(ex_mod, "pair_allows_value", lambda *a, **k: False)
    broken = tuple(db.execute_one(POSSIBLE).rows)
    assert broken != baseline


def test_nc_pair_hints_absent_without_two_eq():
    """只有一个等值项时不发共现提示（单列 zone 已覆盖，不重复）。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (city TEXT, zip TEXT)")
    db.execute_one("INSERT INTO t VALUES ('a', 'x'), ('b', 'y')")
    from lumendb.sql.parser import parse_sql

    plan, _ = db.executor.binder.bind_query(
        parse_sql("SELECT count(*) FROM t WHERE city = 'a'")[0]
    )
    scan = plan
    while not hasattr(scan, "pair_hints"):
        scan = scan.child
    assert scan.pair_hints == ()
