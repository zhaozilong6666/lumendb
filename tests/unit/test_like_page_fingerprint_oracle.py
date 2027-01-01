"""LIKE 页级指纹剪枝 oracle（arXiv:2507.10391 的本地方差）。

约定：指纹只做「安全剪页」——bloom 按值的三元组集合建，模式抽取出的
必需三元组若不被某页 bloom 蕴含，则该页不可能有匹配行。剪枝只允许
漏剪（保守），不允许错剪；本 oracle 用「剪枝开/关结果必须一致」与
独立参照实现双向夹逼这个不变量。
"""

from __future__ import annotations

import random
import tempfile
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.storage.fingerprint import like_required_grams

# ---------------------------------------------------------------- 参照实现


def ref_required_grams(pattern: str, escape=None, case_insensitive=False):
    """独立的必需三元组参照实现（与实现约定一致但代码独立）。

    注意 LumenDB/DuckDB 语义：没有 ESCAPE 子句时没有默认转义符，
    反斜杠是普通字面量。
    """
    pat = pattern.lower() if case_insensitive else pattern
    esc = escape
    segs: list[str] = []
    cur: list[str] = []
    i = 0
    while i < len(pat):
        ch = pat[i]
        if esc is not None and ch == esc and i + 1 < len(pat):
            cur.append(pat[i + 1])
            i += 2
            continue
        if ch in "%_":
            if cur:
                segs.append("".join(cur))
                cur = []
            i += 1
            continue
        cur.append(ch)
        i += 1
    if cur:
        segs.append("".join(cur))
    grams: set[str] = set()
    for seg in segs:
        if len(seg) >= 3:
            grams.update(seg[j : j + 3] for j in range(len(seg) - 2))
        # 短块（<3）无法提供「必然出现」的 trigram，正确语义是丢弃（保守）
    return grams


@pytest.mark.parametrize("seed", range(8))
def test_extraction_differential(seed):
    rng = random.Random(seed)
    alphabet = "abc%_\\#xy"
    for _ in range(200):
        pattern = "".join(rng.choice(alphabet) for _ in range(rng.randint(1, 12)))
        escape = rng.choice([None, "\\", "#"])
        ci = rng.random() < 0.5
        got = like_required_grams(pattern, escape, ci) or set()
        assert got == ref_required_grams(pattern, escape, ci)


# ---------------------------------------------------------------- 引擎端


def _make_db(seed: int, nrows: int = 420) -> Database:
    rng = random.Random(seed)
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INTEGER, s TEXT)")
    # needle 行集中在前两页，其后是纯 filler：保证后面的已封页
    # 一定缺 needle 的 trigram → 可剪枝（随机词会污染整页 bloom）。
    values = []
    for i in range(nrows):
        if i < 100:
            w = "needle"
        else:
            w = rng.choice(["filler", "plain", "candle", "a%b"])
        values.append(f"({i}, '{w}-{rng.randrange(1000):03d}')")
    db.execute_one(f"INSERT INTO t VALUES {', '.join(values)}")
    return db


def _run_queries(db: Database, queries: list[str]) -> list[tuple]:
    return [tuple(db.execute_one(q).rows) for q in queries]


QUERIES = [
    "SELECT count(*) FROM t WHERE s LIKE '%needle%'",
    "SELECT count(*) FROM t WHERE s LIKE 'needle%'",
    "SELECT count(*) FROM t WHERE s LIKE '%needle'",
    "SELECT count(*) FROM t WHERE s LIKE 'n__dle%'",
    "SELECT count(*) FROM t WHERE s LIKE '%a\\%b%' ESCAPE '\\'",
    "SELECT count(*) FROM t WHERE s ILIKE '%MIXED%'",
    "SELECT count(*) FROM t WHERE s LIKE '%'",
    "SELECT count(*) FROM t WHERE s LIKE '%zzz%'",
    "SELECT count(*) FROM t WHERE s LIKE '%need%' AND id < 300",
]


@pytest.mark.parametrize("seed", [11, 22, 33])
def test_pruning_soundness_differential(seed):
    """指纹有效与失效两种状态下，同一批查询结果必须完全一致。"""
    db = _make_db(seed)
    with_fp = _run_queries(db, QUERIES)
    # 破坏有效性：UPDATE 触发 ndv 失效 → 剪枝禁用
    db.execute_one("UPDATE t SET id = id WHERE id = 0")
    assert db.executor._ndv_stats["t"]["valid"] is False
    without_fp = _run_queries(db, QUERIES)
    assert with_fp == without_fp


def test_pruning_actually_prunes():
    """剪枝必须有可观测效果：包含性模式剪掉页，通配模式不剪。"""
    db = _make_db(44)
    ex = db.executor
    ex._fp_pruned_pages = 0
    db.execute_one("SELECT count(*) FROM t WHERE s LIKE '%needle%'")
    assert ex._fp_pruned_pages > 0
    ex._fp_pruned_pages = 0
    db.execute_one("SELECT count(*) FROM t WHERE s LIKE '%'")
    assert ex._fp_pruned_pages == 0


def test_case_insensitive_and_escape_paths():
    db = _make_db(45)
    assert tuple(db.execute_one("SELECT count(*) FROM t WHERE s ILIKE '%NEEDLE%'").rows) == (
        tuple(db.execute_one("SELECT count(*) FROM t WHERE s LIKE '%needle%'").rows)
    )
    # a%b 字面量（转义百分号）
    plain = tuple(db.execute_one("SELECT count(*) FROM t WHERE s LIKE '%a\\%b%' ESCAPE '\\'").rows)
    assert plain[0][0] > 0


def test_invalidated_fingerprint_disables_pruning():
    db = _make_db(46)
    ex = db.executor
    before = ex._fp_pruned_pages
    db.execute_one("SELECT count(*) FROM t WHERE s LIKE '%needle%'")
    pruned_when_valid = ex._fp_pruned_pages - before
    assert pruned_when_valid > 0
    db.execute_one("UPDATE t SET id = id WHERE id = 0")
    before = ex._fp_pruned_pages
    db.execute_one("SELECT count(*) FROM t WHERE s LIKE '%needle%'")
    assert ex._fp_pruned_pages == before


# ---------------------------------------------------------------- 负向对照


def test_nc1_bogus_grams_detected(monkeypatch):
    """必需三元组计算被篡改成永假集合 → 剪枝错杀 → 结果必须偏离。"""
    db = _make_db(47)
    baseline = tuple(db.execute_one(QUERIES[0].replace("t", "t")).rows)
    import lumendb.engine.executor as ex_mod

    monkeypatch.setattr(ex_mod, "like_required_grams", lambda *a, **k: {"zzz"})
    broken = tuple(db.execute_one(QUERIES[0]).rows)
    assert broken != baseline


def test_nc2_overprune_detected(monkeypatch):
    """剪枝集合被篡改成全部页 → 结果必须偏离基准。"""
    db = _make_db(48)
    baseline = tuple(db.execute_one(QUERIES[0]).rows)
    ex = db.executor
    orig = ex._like_prunable_pages
    monkeypatch.setattr(
        ex, "_like_prunable_pages", lambda table, hints: set(range(10**6))
    )
    broken = tuple(db.execute_one(QUERIES[0]).rows)
    assert broken != baseline
    monkeypatch.undo()
    assert tuple(db.execute_one(QUERIES[0]).rows) == baseline
