"""页级 zone map 剪枝 oracle（arXiv:2601.13117 后的本地方差）。

约定：每个已封页对每个列记录 (min, max)（可比较标量，NULL 跳过）。
「列 vs 常量」的范围/等值合取项若与页区间无交，则该页不可能有匹配
行。剪枝只允许漏剪（保守），不允许错剪；本 oracle 用「剪枝开/关结果
必须一致」+ zone 与页内真实行集的双重夹逼保证这个不变量。
"""

from __future__ import annotations

import random
import tempfile
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.errors import LumenError
from lumendb.storage.fingerprint import page_matches_range

QUERIES = [
    "SELECT count(*) FROM t WHERE id > 480",
    "SELECT count(*) FROM t WHERE id >= 470",
    "SELECT count(*) FROM t WHERE id < 30",
    "SELECT count(*) FROM t WHERE id <= 25",
    "SELECT count(*) FROM t WHERE id = 250",
    "SELECT count(*) FROM t WHERE id BETWEEN 200 AND 210",
    "SELECT count(*) FROM t WHERE score < 15.0",
    "SELECT count(*) FROM t WHERE s = 'key-250'",
    "SELECT count(*) FROM t WHERE s BETWEEN 'key-100' AND 'key-110'",
    "SELECT count(*) FROM t WHERE 480 < id",
    "SELECT count(*) FROM t WHERE id > 480 OR id < 10",
    "SELECT sum(score) FROM t WHERE id BETWEEN 300 AND 400",
]


def _make_db(seed: int, nrows: int = 500, clustered: bool = True) -> Database:
    rng = random.Random(seed)
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INTEGER, score FLOAT, s TEXT)")
    ids = list(range(nrows))
    if not clustered:
        rng.shuffle(ids)
    values = [f"({i}, {i * 1.5}, 'key-{i}')" for i in ids]
    db.execute_one(f"INSERT INTO t VALUES {', '.join(values)}")
    return db


def _run_queries(db: Database, queries: list[str]) -> list[tuple]:
    return [tuple(db.execute_one(q).rows) for q in queries]


@pytest.mark.parametrize("seed", [11, 22, 33])
def test_zone_pruning_soundness_differential(seed):
    """zone 有效与失效两态下，同一批查询结果必须完全一致。"""
    db = _make_db(seed)
    with_zone = _run_queries(db, QUERIES)
    db.execute_one("UPDATE t SET id = id WHERE id = 0")
    assert db.executor._ndv_stats["t"]["valid"] is False
    without_zone = _run_queries(db, QUERIES)
    assert with_zone == without_zone


def test_zone_pruning_actually_prunes():
    """聚集列的范围谓词剪掉全部已封页；乱序列少剪或不剪。"""
    db = _make_db(44)
    ex = db.executor
    ex._zone_pruned_pages = 0
    db.execute_one("SELECT count(*) FROM t WHERE id > 480")
    pruned_clustered = ex._zone_pruned_pages
    assert pruned_clustered > 0

    db2 = _make_db(45, clustered=False)
    ex2 = db2.executor
    ex2._zone_pruned_pages = 0
    db2.execute_one("SELECT count(*) FROM t WHERE id > 480")
    pruned_shuffled = ex2._zone_pruned_pages
    assert pruned_shuffled <= pruned_clustered


def test_zone_matches_page_content():
    """封页 zone 必须等于页内真实行的逐列 min/max（不含 NULL）。"""
    db = _make_db(46)
    ex = db.executor
    fp = ex._ndv_stats["t"]["fp"]
    from lumendb.storage.heap import HeapFile

    heap = HeapFile(db.bp, db.catalog.get_table("t"), db.txns)
    txn = db.txns.begin()
    # 直接用可见扫描取行，按页聚合真实 min/max
    pages: dict[int, dict[str, list]] = {}
    for rid, values in heap.scan(txn):
        page_id = rid[0]
        d = pages.setdefault(page_id, {"id": [], "score": [], "s": []})
        d["id"].append(values[0])
        d["score"].append(values[1])
        d["s"].append(values[2])
    for page_id, zones in fp.sealed_zones.items():
        if page_id not in pages:
            continue
        for col in ("id", "score", "s"):
            zs = zones.get(col)
            if zs is None:
                continue
            vals = pages[page_id][col]
            assert zs == (min(vals), max(vals))


def test_bool_and_type_mismatch_no_hints():
    """布尔字面量与跨类型比较不发提示（避免 Python bool/int 相等陷阱）。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (flag BOOLEAN, s TEXT, id INTEGER)")
    db.execute_one("INSERT INTO t VALUES (TRUE, 'a', 1), (FALSE, 'b', 2)")
    ex = db.executor
    from lumendb.sql.parser import parse_sql

    for sql in [
        "SELECT count(*) FROM t WHERE flag = TRUE",
    ]:
        plan, _ = ex.binder.bind_query(parse_sql(sql)[0])
        scan = plan
        while not hasattr(scan, "range_hints"):
            scan = scan.child
        assert scan.range_hints == (), sql
    # 类型不兼容比较（TEXT = INT、INT = TRUE）在绑定期即报错，不会走到剪枝路径
    for sql in [
        "SELECT count(*) FROM t WHERE s = 5",
        "SELECT count(*) FROM t WHERE id = TRUE",
    ]:
        with pytest.raises(LumenError):
            ex.binder.bind_query(parse_sql(sql)[0])


def test_null_values_do_not_poison_zone():
    """NULL 参与行不影响 zone 语义，两态结果一致。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INTEGER, s TEXT)")
    values = []
    for i in range(400):
        sid = "NULL" if i % 7 == 0 else f"'{i}'"
        values.append(f"({i}, {sid})")
    db.execute_one(f"INSERT INTO t VALUES {', '.join(values)}")
    qs = [
        "SELECT count(*) FROM t WHERE id > 380",
        "SELECT count(*) FROM t WHERE s = '150'",
        "SELECT count(*) FROM t WHERE s IS NULL",
    ]
    with_zone = _run_queries(db, qs)
    db.execute_one("UPDATE t SET id = id WHERE id = 0")
    without_zone = _run_queries(db, qs)
    assert with_zone == without_zone


def test_is_null_zone_pruning_soundness():
    """IS NULL 剪枝：两态结果一致；无 NULL 的页被剪，有 NULL 的页保留。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INTEGER, s TEXT)")
    values = []
    for i in range(400):
        sid = "NULL" if i % 7 == 0 else f"'{i}'"
        values.append(f"({i}, {sid})")
    db.execute_one(f"INSERT INTO t VALUES {', '.join(values)}")
    q = "SELECT count(*) FROM t WHERE s IS NULL"
    expected = sum(1 for i in range(400) if i % 7 == 0)
    with_zone = tuple(db.execute_one(q).rows)
    assert with_zone == ((expected,),)
    db.execute_one("UPDATE t SET id = id WHERE id = 0")
    assert db.executor._ndv_stats["t"]["valid"] is False
    assert tuple(db.execute_one(q).rows) == with_zone


def test_is_null_actually_prunes():
    """无 NULL 的页（绝大多数）被剪掉。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INTEGER, s TEXT)")
    values = [f"({i}, 'v{i}')" for i in range(400)]
    db.execute_one(f"INSERT INTO t VALUES {', '.join(values)}")
    ex = db.executor
    ex._zone_pruned_pages = 0
    db.execute_one("SELECT count(*) FROM t WHERE s IS NULL")
    assert ex._zone_pruned_pages > 0


def test_is_null_null_free_pages_only():
    """「有 zone 且没见过 NULL」的页才可剪；混合页被 _page_nulls 排除。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INTEGER, s TEXT)")
    rows = []
    for i in range(100):
        sid = "NULL" if i == 0 else f"'v{i}'"
        rows.append(f"({i}, {sid})")
    db.execute_one(f"INSERT INTO t VALUES {', '.join(rows)}")
    fp = db.executor._ndv_stats["t"]["fp"]
    pruned = db.executor._is_null_prunable_pages(
        db.catalog.get_table("t"), ("s",)
    )
    # s 有 zone 的页里，含 NULL 的页不能出现在剪枝集合
    for page_id in pruned:
        assert "s" not in fp._page_nulls.get(page_id, ()), page_id


def test_page_matches_range_unit():
    """判据表：区间与 bound 无交才可剪。"""
    assert page_matches_range(10, 20, ">", 100) is False
    assert page_matches_range(10, 20, ">", 5) is True
    assert page_matches_range(10, 20, ">=", 20) is True
    assert page_matches_range(10, 20, "<", 10) is False
    assert page_matches_range(10, 20, "<", 30) is True
    assert page_matches_range(10, 20, "<=", 9) is False
    assert page_matches_range(10, 20, "<=", 10) is True
    assert page_matches_range(10, 20, "=", 15) is True
    assert page_matches_range(10, 20, "=", 25) is False
    assert page_matches_range(10, 20, "=", 10) is True
    assert page_matches_range(10, 20, "=", 20) is True
    assert page_matches_range("a", "m", "=", "zzz") is False
    assert page_matches_range("a", "m", "<", "b") is True
    assert page_matches_range(10, 20, "!=", 15) is True  # 未知算子保守放行


def test_in_list_zone_pruning_soundness():
    """IN 列表等值：zone 不含任何一个值的页被剪，两态结果一致。"""
    db = _make_db(53)
    q = "SELECT count(*) FROM t WHERE id IN (5, 205, 405)"
    with_zone = tuple(db.execute_one(q).rows)
    db.execute_one("UPDATE t SET id = id WHERE id = 0")
    assert db.executor._ndv_stats["t"]["valid"] is False
    without_zone = tuple(db.execute_one(q).rows)
    assert with_zone == without_zone
    assert with_zone == ((3,),)  # 三个值各命中一行


def test_in_list_zone_actually_prunes():
    db = _make_db(54)
    ex = db.executor
    ex._zone_pruned_pages = 0
    db.execute_one("SELECT count(*) FROM t WHERE id IN (5, 205, 405)")
    assert ex._zone_pruned_pages > 0


def test_explain_analyze_shows_pages_pruned():
    """EXPLAIN ANALYZE 把页级剪枝变成可观测输出（不改任何判据）。"""
    db = _make_db(57)
    rows = db.execute_one("EXPLAIN ANALYZE SELECT count(*) FROM t WHERE id > 480")
    text = "\n".join(r[0] for r in rows.rows)
    assert "pages_pruned=" in text
    assert "SeqScan" in text


def test_explain_without_analyze_no_pruned_suffix():
    """普通 EXPLAIN 不执行查询，没有 pages_pruned 后缀。"""
    db = _make_db(58)
    rows = db.execute_one("EXPLAIN SELECT count(*) FROM t WHERE id > 480")
    text = "\n".join(r[0] for r in rows.rows)
    assert "pages_pruned=" not in text


def test_nc_is_null_overprune_detected(monkeypatch):
    """负向对照：IS NULL 剪枝集合被篡改成全部页 → 结果偏离。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INTEGER, s TEXT)")
    values = []
    for i in range(400):
        sid = "NULL" if i % 7 == 0 else f"'{i}'"
        values.append(f"({i}, {sid})")
    db.execute_one(f"INSERT INTO t VALUES {', '.join(values)}")
    baseline = tuple(db.execute_one("SELECT count(*) FROM t WHERE s IS NULL").rows)
    monkeypatch.setattr(
        db.executor, "_is_null_prunable_pages", lambda table, hints: set(range(10**6))
    )
    broken = tuple(db.execute_one("SELECT count(*) FROM t WHERE s IS NULL").rows)
    assert broken != baseline


def test_in_list_impossible_values_all_pruned():
    """IN 值全在 zone 之外 → 全部已封页剪掉，计数为 0。"""
    db = _make_db(55)
    q = "SELECT count(*) FROM t WHERE id IN (9001, 9002, 9003)"
    assert tuple(db.execute_one(q).rows) == ((0,),)
    assert db.executor._zone_pruned_pages > 0


def test_nc_in_list_overprune_detected(monkeypatch):
    """负向对照：IN 剪枝集合被篡改成全部页 → 结果偏离。"""
    db = _make_db(56)
    baseline = tuple(db.execute_one("SELECT count(*) FROM t WHERE id IN (5, 205)").rows)
    monkeypatch.setattr(
        db.executor, "_in_prunable_pages", lambda table, hints: set(range(10**6))
    )
    broken = tuple(db.execute_one("SELECT count(*) FROM t WHERE id IN (5, 205)").rows)
    assert broken != baseline


# ---------------------------------------------------------------- VACUUM 一致性

def test_vacuum_invalidates_zone_map():
    """VACUUM 重排页后 zone 必须失效：查询结果与「不 vacuum」对照一致。"""
    db = _make_db(49)
    db.execute_one("DELETE FROM t WHERE id % 2 = 0")
    expected = tuple(db.execute_one("SELECT count(*) FROM t WHERE id > 100").rows)
    db.execute_one("VACUUM t")
    assert db.executor._ndv_stats["t"]["valid"] is False
    assert tuple(db.execute_one("SELECT count(*) FROM t WHERE id > 100").rows) == expected


def test_vacuum_full_invalidates_zone_map():
    """VACUUM FULL 重排成低页同样失效。"""
    db = _make_db(51)
    db.execute_one("DELETE FROM t WHERE id < 400")
    expected = tuple(db.execute_one("SELECT count(*) FROM t WHERE id > 100").rows)
    db.execute_one("VACUUM FULL t")
    assert db.executor._ndv_stats["t"]["valid"] is False
    assert tuple(db.execute_one("SELECT count(*) FROM t WHERE id > 100").rows) == expected


def test_nc3_stale_zone_after_vacuum_detected(monkeypatch):
    """负向对照：VACUUM 后 zone 不失效（模拟修复前）→ 过剪 → 结果偏离。

    删掉 id < 400 再 VACUUM：幸存的 400-499 行被压实进低页，而那些页的
    旧 zone 还写着插入期的 [0, ~80]——按旧 zone 剪掉它们就会漏行。
    """
    db = _make_db(52)
    q = "SELECT count(*) FROM t WHERE id > 450"
    baseline = tuple(db.execute_one(q).rows)
    db.execute_one("DELETE FROM t WHERE id < 400")
    db.execute_one("VACUUM t")
    # 模拟修复前：VACUUM 没有让 zone 失效
    monkeypatch.setattr(db.executor, "_ndv_invalidate", lambda name: None)
    db.executor._ndv_stats["t"]["valid"] = True
    broken = tuple(db.execute_one(q).rows)
    assert broken != baseline


def test_nc1_overprune_via_corrupted_predicate(monkeypatch):
    """判据被篡改成「区间无交」恒真 → 过剪 → 结果必须偏离基准。

    用 id > 100：匹配行分布在多个已封页里（不是只落在未封的尾页），
    过剪这些页才会让计数偏离。
    """
    db = _make_db(47)
    baseline = tuple(db.execute_one("SELECT count(*) FROM t WHERE id > 100").rows)
    import lumendb.engine.executor as ex_mod

    monkeypatch.setattr(ex_mod, "page_matches_range", lambda *a, **k: False)
    broken = tuple(db.execute_one("SELECT count(*) FROM t WHERE id > 100").rows)
    assert broken != baseline


def test_nc2_all_pages_pruned_detected(monkeypatch):
    """剪枝集合被篡改成全部页 → 结果必须偏离基准。"""
    db = _make_db(48)
    baseline = tuple(db.execute_one(QUERIES[0]).rows)
    ex = db.executor
    monkeypatch.setattr(
        ex, "_range_prunable_pages", lambda table, hints: set(range(10**6))
    )
    broken = tuple(db.execute_one(QUERIES[0]).rows)
    assert broken != baseline
    monkeypatch.undo()
    assert tuple(db.execute_one(QUERIES[0]).rows) == baseline
