"""CERT 风格的基数估算一致性 oracle。

来源：CERT, ICSE 2024, doi:10.1145/3597503.3639076 —— 围绕基数估算构造
能揭示优化器错误的性质，而非要求估算精确。这里检查结构性不变量：

* 单调性：加谓词 / DISTINCT / GROUP BY / LIMIT / OFFSET 不会增加估算行数；
* 可加性：UNION ALL 的估算是两侧之和（容差），UNION 不超过 UNION ALL；
* 等价一致性：语义等价的写法（= 与 IN 单元素、条件下推）估算接近；
* 上界：内连接估算不超过两侧笛卡尔积估算；
* 非负有限：估算恒为有限非负数。

真实代价与估算之间的 q-error 只作观测记录，不作为硬断言（当前代价模型是启发式）。
负向对照验证检查器本身能抓到被颠倒的估算。
"""

from __future__ import annotations

import math
import random
import re
from pathlib import Path

import pytest

from lumendb.engine.database import Database

_EST_RE = re.compile(r"rows≈([0-9]+(?:\.[0-9]+)?)")


def _estimate(db: Database, sql: str) -> float:
    res = db.execute_one("EXPLAIN " + sql)
    line = res.rows[0][0]
    m = _EST_RE.search(line)
    assert m, f"EXPLAIN 首行没有 rows≈：{line}"
    val = float(m.group(1))
    assert math.isfinite(val) and val >= 0, f"非法估算 {val}：{sql}"
    return val


def _actual(db: Database, sql: str) -> int:
    return len(db.execute(sql))


def _setup(root: Path, n: int, skew: bool = False) -> Database:
    db = Database(root / "db")
    db.execute_one("CREATE TABLE a (id INT PRIMARY KEY, v INT, g INT)")
    db.execute_one("CREATE TABLE b (id INT PRIMARY KEY, aid INT, w INT)")
    db.execute_one("CREATE INDEX a_v ON a (v)")
    if skew:
        rows_a = [(i, 10 if i % 7 else None, i % 3) for i in range(1, n + 1)]
        rows_b = [(i, (i % n) + 1, i % 5) for i in range(1, n + 1)]
    else:
        rows_a = [(i, i * 10, i % 3) for i in range(1, n + 1)]
        rows_b = [(i, i, i % 5) for i in range(1, n + 1)]
    for r in rows_a:
        db.execute_one(f"INSERT INTO a VALUES ({', '.join('NULL' if x is None else str(x) for x in r)})")
    for r in rows_b:
        db.execute_one(f"INSERT INTO b VALUES ({', '.join(str(x) for x in r)})")
    return db


def _assert_mono(label: str, narrow: float, wide: float, tol: float = 1e-9):
    assert narrow <= wide + tol, f"{label}: 估算违反单调性 narrow={narrow} > wide={wide}"


def _assert_close(label: str, left: float, right: float, ratio: float = 2.0):
    lo, hi = min(left, right), max(left, right)
    assert hi <= max(lo * ratio, 1.0), f"{label}: 等价写法估算分歧 {left} vs {right}"


def test_cardinality_invariants(tmp_path):
    q_errors: list[float] = []
    checked = 0
    for n, skew in ((0, False), (3, False), (12, True), (60, False), (60, True)):
        db = _setup(tmp_path / f"n{n}_s{skew}", n, skew)
        try:
            base = "SELECT id, v, g FROM a"
            pairs = [
                ("selectivity", base + " WHERE v > 10", base),
                ("extra_conjunct", base + " WHERE v > 10 AND id > 2", base + " WHERE v > 10"),
                ("distinct", "SELECT DISTINCT v FROM a", base),
                ("group_by", "SELECT g, COUNT(*) FROM a GROUP BY g", base),
                ("limit", base + " LIMIT 3", base),
                ("limit_zero", base + " LIMIT 0", base + " LIMIT 3"),
                ("offset", base + " LIMIT 3 OFFSET 4", base + " LIMIT 3 OFFSET 0"),
                ("union_le_all", base + " UNION " + base, base + " UNION ALL " + base),
                ("agg_of_filter", "SELECT COUNT(*) FROM a WHERE v > 10", "SELECT COUNT(*) FROM a"),
            ]
            for label, narrow, wide in pairs:
                e_n, e_w = _estimate(db, narrow), _estimate(db, wide)
                _assert_mono(f"n={n} skew={skew} {label}", e_n, e_w)
                a_n, a_w = _actual(db, narrow), _actual(db, wide)
                assert a_n <= a_w, f"n={n} {label}: 实际行数也违反单调性 {a_n} > {a_w}"
                checked += 1

            # UNION ALL 近似可加；UNION 不超过 UNION ALL
            b_base = "SELECT id, aid, w FROM b"
            e_left, e_right = _estimate(db, base), _estimate(db, b_base)
            e_all = _estimate(db, "SELECT id FROM a UNION ALL SELECT id FROM b")
            e_left_id, e_right_id = _estimate(db, "SELECT id FROM a"), _estimate(db, "SELECT id FROM b")
            assert abs(e_all - (e_left_id + e_right_id)) <= 1e-6, (e_all, e_left_id, e_right_id)
            checked += 1

            # 内连接估算上界：不超过两侧行数乘积
            e_join = _estimate(db, "SELECT a.id FROM a JOIN b ON a.id = b.aid")
            assert 0 <= e_join <= e_left * e_right + 1e-6, (e_join, e_left, e_right)
            checked += 1

            # 等价写法一致性
            eq1 = "SELECT id FROM a WHERE v = 10"
            eq2 = "SELECT id FROM a WHERE v IN (10)"
            _assert_close(f"n={n} eq_vs_in", _estimate(db, eq1), _estimate(db, eq2))
            assert _actual(db, eq1) == _actual(db, eq2)
            p1 = "SELECT id FROM (SELECT id, v FROM a WHERE v > 10) x WHERE id > 2"
            p2 = "SELECT id FROM a WHERE v > 10 AND id > 2"
            _assert_close(f"n={n} pushdown", _estimate(db, p1), _estimate(db, p2))
            assert _actual(db, p1) == _actual(db, p2)
            checked += 2

            # q-error 分布观测（启发式估算，不设硬阈值）
            for sql in (base + " WHERE v > 10", base + " WHERE g = 1", base + " LIMIT 3"):
                e, a = _estimate(db, sql), _actual(db, sql)
                q_errors.append(max(e / max(a, 1), max(a, 1) / e))
        finally:
            db.close()
    assert checked >= 65, checked
    assert all(math.isfinite(q) and q >= 1 for q in q_errors)


def test_random_predicate_monotonicity(tmp_path):
    """随机谓词对的 AND/OR 估算单调性（CERT 的核心性质）。"""
    rng = random.Random(20261225)
    predicates = [
        "id > 3", "id < 20", "id = 7", "v > 10", "v < 100", "v = 70",
        "g = 1", "g <> 2", "v IS NULL", "v IS NOT NULL",
        "id IN (1, 3, 5)", "v BETWEEN 10 AND 100", "id >= 10 AND id <= 40",
    ]
    checked = 0
    for n, skew in ((12, True), (60, False), (60, True)):
        db = _setup(tmp_path / f"rnd_n{n}_s{skew}", n, skew)
        try:
            base = "SELECT id, v, g FROM a"
            e_base = _estimate(db, base)
            for _ in range(40):
                p1, p2 = rng.sample(predicates, 2)
                e1, e2 = _estimate(db, f"{base} WHERE {p1}"), _estimate(db, f"{base} WHERE {p2}")
                e_and = _estimate(db, f"{base} WHERE ({p1}) AND ({p2})")
                e_or = _estimate(db, f"{base} WHERE ({p1}) OR ({p2})")
                tag = f"n={n} skew={skew} ({p1}) vs ({p2})"
                _assert_mono(tag + " AND<=p1", e_and, e1)
                _assert_mono(tag + " AND<=p2", e_and, e2)
                _assert_mono(tag + " p1<=OR", e1, e_or)
                _assert_mono(tag + " p2<=OR", e2, e_or)
                _assert_mono(tag + " OR<=base", e_or, e_base)
                # 实际行数同样满足 AND/OR 格律
                a1 = _actual(db, f"{base} WHERE {p1}")
                a2 = _actual(db, f"{base} WHERE {p2}")
                a_and = _actual(db, f"{base} WHERE ({p1}) AND ({p2})")
                a_or = _actual(db, f"{base} WHERE ({p1}) OR ({p2})")
                assert a_and <= min(a1, a2) and a_or >= max(a1, a2), tag
                checked += 1
        finally:
            db.close()
    assert checked == 120


def test_same_column_and_or_monotonicity_regression(tmp_path):
    """同列范围 AND 与 OR 分支的估算必须满足格律。

    修复前 ``(id >= 10 AND id <= 40)`` 走索引范围估算 4 行，
    而 ``(id >= 10 AND id <= 40) OR (id = 7)`` 走 Filter 把同列两个
    范围当独立事件相乘，估算只有 2 行——OR 比其中一支还低。
    """
    db = _setup(tmp_path / "regression", 12, True)
    try:
        base = "SELECT id, v, g FROM a"
        branch = "id >= 10 AND id <= 40"
        other = "id = 7"
        e_branch = _estimate(db, f"{base} WHERE {branch}")
        e_or = _estimate(db, f"{base} WHERE ({branch}) OR ({other})")
        assert e_or >= e_branch, f"OR 估算低于分支：{e_or} < {e_branch}"
        assert _actual(db, f"{base} WHERE ({branch}) OR ({other})") >= _actual(
            db, f"{base} WHERE {branch}"
        )
    finally:
        db.close()


def test_checker_catches_inverted_estimates():
    """负向对照：检查器对颠倒的估算必须报错，避免空转 oracle。"""
    with pytest.raises(AssertionError, match="违反单调性"):
        _assert_mono("negative", narrow=12.0, wide=3.0)
    with pytest.raises(AssertionError, match="等价写法估算分歧"):
        _assert_close("negative", left=100.0, right=1.0)
    # 无非法估算逃逸
    _assert_mono("ok", narrow=1.0, wide=1.0)
    _assert_close("ok", left=1.0, right=1.5)
