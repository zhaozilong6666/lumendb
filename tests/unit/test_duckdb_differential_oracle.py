"""LumenDB vs DuckDB 跨 DBMS 差分 oracle（独立 C++ 参照实现）。"""
from __future__ import annotations

import tempfile
import random
from collections import Counter
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database
from lumendb.errors import LumenError

T_ROWS = [
    (1, 3, 2, "abc1"), (2, 5, 2, "abc2"), (3, 3, None, "ABCD"),
    (4, 8, 3, "abd"), (5, None, 1, "bcd"), (6, 2, 1, "ab"),
    (7, 5, 4, "abc1"), (8, 1, 5, None), (9, 3, 3, "xbc1"),
    (10, 7, 2, "abc9"), (11, 2, None, "bcd"), (12, 9, 1, "abc2"),
]
U_ROWS = [(1, 3, 2), (2, 5, 1), (3, 8, 3), (4, None, 1), (5, 2, 2), (6, 11, 0)]


@pytest.fixture(params=["plain", "indexed"])
def pair_db(request):
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumendb")
    duck = duckdb.connect(str(root / "duckdb"))
    lum.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
    lum.execute_one("CREATE TABLE u (id INT PRIMARY KEY, a INT, b INT)")
    duck.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
    duck.execute("CREATE TABLE u (id INT PRIMARY KEY, a INT, b INT)")
    for row in T_ROWS:
        lit = ", ".join("NULL" if x is None else (f"'{x}'" if isinstance(x, str) else str(x)) for x in row)
        lum.execute_one(f"INSERT INTO t VALUES ({lit})")
        duck.execute(f"INSERT INTO t VALUES ({lit})")
    for row in U_ROWS:
        lit = ", ".join("NULL" if x is None else str(x) for x in row)
        lum.execute_one(f"INSERT INTO u VALUES ({lit})")
        duck.execute(f"INSERT INTO u VALUES ({lit})")
    if request.param == "indexed":
        lum.execute_one("CREATE INDEX ix_t_a ON t (a)")
        lum.execute_one("CREATE INDEX ix_t_b ON t (b)")
        lum.execute_one("ANALYZE t")
        lum.execute_one("ANALYZE u")
    yield lum, duck
    lum.close()
    duck.close()


def _norm(rows):
    out = []
    for row in rows:
        out.append(tuple(round(v, 9) if isinstance(v, float) else v for v in row))
    return out


def _lum(lum, sql):
    try:
        return ("ok", _norm(lum.execute_one(sql).rows))
    except LumenError as exc:
        return ("err", type(exc).__name__, str(exc))


def _duck(duck, sql):
    try:
        return ("ok", _norm(duck.execute(sql).fetchall()))
    except Exception as exc:
        return ("err", type(exc).__name__, str(exc))


# 共同 SQL 子集：无 ORDER BY 时按多重集比较；有 ORDER BY key 时按行序比较。
QUERIES = [
    "SELECT id, a, b, s FROM t ORDER BY id",
    "SELECT a, b FROM t WHERE a > 3 AND b IS NOT NULL ORDER BY id",
    "SELECT a, b FROM t WHERE a > 3 OR b < 2 ORDER BY id",
    "SELECT id, a FROM t WHERE NOT (a <= 3) ORDER BY id",
    "SELECT id, a FROM t WHERE a IN (2, 3, 8) ORDER BY id",
    "SELECT id, a FROM t WHERE a NOT IN (2, 3, 8) ORDER BY id",
    "SELECT id, b FROM t WHERE b BETWEEN 2 AND 4 ORDER BY id",
    "SELECT id, s FROM t WHERE s LIKE 'abc%' ORDER BY id",
    "SELECT DISTINCT a FROM t ORDER BY a",
    "SELECT a, COUNT(*), COUNT(b), SUM(b), AVG(b), MIN(b), MAX(b) FROM t GROUP BY a ORDER BY a",
    "SELECT a, COUNT(*) FROM t GROUP BY a HAVING COUNT(*) > 1 ORDER BY a",
    "SELECT a, COUNT(DISTINCT b) FROM t GROUP BY a ORDER BY a",
    "SELECT t.id, u.id FROM t INNER JOIN u ON t.a = u.a ORDER BY t.id, u.id",
    "SELECT t.id, u.id FROM t LEFT JOIN u ON t.a = u.a ORDER BY t.id, u.id",
    "SELECT a FROM t UNION SELECT a FROM u ORDER BY a",
    "SELECT a FROM t UNION ALL SELECT a FROM u ORDER BY a",
    "SELECT a FROM t EXCEPT SELECT a FROM u ORDER BY a",
    "SELECT a FROM t INTERSECT SELECT a FROM u ORDER BY a",
    "SELECT id, a, SUM(b) OVER (PARTITION BY a ORDER BY id) FROM t ORDER BY id",
    "SELECT id, a, ROW_NUMBER() OVER (PARTITION BY a ORDER BY id) FROM t ORDER BY id",
    "SELECT id, COALESCE(b, a) FROM t ORDER BY id",
    "SELECT id, CASE WHEN b IS NULL THEN -1 ELSE b END FROM t ORDER BY id",
    "SELECT a, b FROM t WHERE a > 2 ORDER BY a LIMIT 5",
    "SELECT id, a * 2 + b FROM t ORDER BY id",
    "SELECT a FROM (SELECT id, a, b FROM t WHERE b > 1) AS iv WHERE a > 3 ORDER BY a",
    "SELECT id, a FROM t WHERE a IN (SELECT a FROM u WHERE a IS NOT NULL) ORDER BY id",
    "SELECT id, a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a) ORDER BY id",
    "SELECT id, a FROM t WHERE a > (SELECT MIN(a) FROM u) ORDER BY id",
    "SELECT id, RANK() OVER (PARTITION BY a ORDER BY b), DENSE_RANK() OVER (PARTITION BY a ORDER BY b) FROM t ORDER BY id",
    "SELECT id, LAG(b) OVER (PARTITION BY a ORDER BY id), LEAD(b) OVER (PARTITION BY a ORDER BY id) FROM t ORDER BY id",
    "WITH iv AS (SELECT id, a, b FROM t WHERE b IS NOT NULL) SELECT a, SUM(b) FROM iv GROUP BY a ORDER BY a",
    "SELECT a FROM t WHERE a > 2 AND b IS NOT NULL UNION SELECT a FROM u WHERE a < 6 ORDER BY a",
    "SELECT a, b FROM t WHERE a IS NULL OR b IS NULL OR a > 8 ORDER BY id",
    "SELECT a, b FROM t ORDER BY 1, 2 NULLS LAST LIMIT 5",
    "SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY 2 DESC, 1 NULLS LAST",
    "SELECT id, a, SUM(b) OVER (PARTITION BY a ORDER BY id) FROM t ORDER BY 1, 2, 3 NULLS LAST",
    "SELECT id, a % 2, (a + b) % 3 FROM t ORDER BY 1, 2, 3 NULLS LAST",
    "SELECT a % 2, COUNT(*), SUM(b) FROM t GROUP BY a % 2 ORDER BY 1, 2, 3 NULLS LAST",
    "SELECT id, a FROM t WHERE a % 2 = 1 OR (a + b) % 3 = -1 ORDER BY 1, 2 NULLS LAST",
    # 统计聚合、窗口帧、3VL 与分页：第三轮 DuckDB 差分共同子集
    "SELECT a, STDDEV(b), STDDEV_SAMP(b), STDDEV_POP(b) FROM t GROUP BY a ORDER BY a",
    "SELECT a, VARIANCE(b), VAR_SAMP(b), VAR_POP(b) FROM t GROUP BY a ORDER BY a",
    "SELECT MEDIAN(b), STDDEV(b), VARIANCE(b) FROM t",
    "SELECT CORR(a, b) FROM t",
    "SELECT a, COUNT(*) FROM t GROUP BY a HAVING STDDEV(b) > 0 ORDER BY a",
    "SELECT id, a, NTILE(2) OVER (ORDER BY id) FROM t ORDER BY id",
    "SELECT id, a, NTILE(3) OVER (PARTITION BY a ORDER BY id) FROM t ORDER BY id",
    "SELECT id, a, FIRST_VALUE(b) OVER (PARTITION BY a ORDER BY id) FROM t ORDER BY id",
    "SELECT id, a, LAST_VALUE(b) OVER (PARTITION BY a ORDER BY id) FROM t ORDER BY id",
    "SELECT id, SUM(b) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id",
    "SELECT id, AVG(b) OVER (PARTITION BY a ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t ORDER BY id",
    "SELECT id, LAG(b, 2, -9) OVER (PARTITION BY a ORDER BY id), LEAD(b, 2, -9) OVER (PARTITION BY a ORDER BY id) FROM t ORDER BY id",
    "SELECT id, COUNT(*) OVER (PARTITION BY a ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id",
    "SELECT id, a FROM t WHERE a IS DISTINCT FROM b ORDER BY id",
    "SELECT id, a FROM t WHERE a IS NOT DISTINCT FROM b ORDER BY id",
    "SELECT id, a FROM t WHERE (a > 3) IS TRUE OR (a > 3) IS UNKNOWN ORDER BY id",
    "SELECT id, s FROM t WHERE s ILIKE 'ABC%' ORDER BY id",
    "SELECT id, s FROM t WHERE s NOT ILIKE 'abc%' ORDER BY id",
    "SELECT id, s FROM t WHERE s LIKE 'a#_%' ESCAPE '#' ORDER BY id",
    "SELECT id, a FROM t WHERE a NOT IN (SELECT a FROM u) ORDER BY id",
    "SELECT id, CAST(a AS TEXT), CAST(s AS TEXT) FROM t ORDER BY id",
    "SELECT id, CAST('12' AS INT), CAST('1.5' AS FLOAT) FROM t ORDER BY id",
    "SELECT id, CONCAT(s, '!'), s || '!' FROM t ORDER BY id",
    "SELECT id, CONCAT(s, '!', s), CONCAT('x', NULL, 'y') FROM t ORDER BY id",
    "SELECT id, REPLACE(s, 'a', 'X'), LENGTH(s), UPPER(s), LOWER(s) FROM t ORDER BY id",
    "SELECT a, b FROM t ORDER BY a LIMIT 4 OFFSET 2",
    "SELECT a, b FROM t ORDER BY 1 ASC NULLS FIRST, 2 DESC NULLS LAST LIMIT 6 OFFSET 1",
    "SELECT a FROM t UNION ALL SELECT a FROM u ORDER BY a LIMIT 8 OFFSET 2",
    "SELECT a FROM t EXCEPT ALL SELECT a FROM u ORDER BY a",
    "SELECT a FROM t INTERSECT ALL SELECT a FROM u ORDER BY a",
]


@pytest.mark.parametrize("sql", QUERIES, ids=[f"q{i:02d}" for i in range(len(QUERIES))])
def test_lumendb_matches_duckdb(pair_db, sql):
    lum, duck = pair_db
    r1, r2 = _lum(lum, sql), _duck(duck, sql)
    assert r1[0] == r2[0] == "ok", (sql, r1, r2)
    if "ORDER BY" in sql:
        assert r1[1] == r2[1], (sql, r1, r2)
    else:
        assert Counter(r1[1]) == Counter(r2[1]), (sql, r1, r2)


def test_negative_control_detects_row_mutation(pair_db):
    lum, duck = pair_db
    lum.execute_one("UPDATE t SET a = 99 WHERE id = 1")
    r1 = _lum(lum, "SELECT id, a FROM t WHERE a > 50 ORDER BY id")
    r2 = _duck(duck, "SELECT id, a FROM t WHERE a > 50 ORDER BY id")
    assert r1 != r2


def _lit(v):
    if v is None:
        return "NULL"
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    return str(v)


def _rows_for(rng, n, with_str):
    rows = []
    for i in range(n):
        a = rng.choice([None, -3, 0, 1, 2, 3, 4, 5, 8])
        b = rng.choice([None, -2, 0, 1, 2, 3, 4, 7])
        if with_str:
            rows.append((i + 1, a, b, rng.choice([None, "abc1", "abc2", "ABD", "xyz"])))
        else:
            rows.append((i + 1, a, b))
    return rows


T_ATOMS = [
    "t.a > 3", "t.a <= 2", "t.a = t.b", "t.a IS NULL", "t.b IS NOT NULL",
    "t.a IN (1, 3, 5)", "t.a NOT IN (2, 4)", "t.b BETWEEN 1 AND 4",
    "t.s LIKE 'a%'", "t.s = 'abc1'",
    "t.a % 2 = 1", "(t.a + t.b) % 3 = -1",
    "t.s ILIKE 'abc%'", "t.s LIKE 'a#_%' ESCAPE '#'", "t.a IS DISTINCT FROM t.b",
    "t.s = 'abc1' OR t.s IS NULL", "(t.a > 3) IS UNKNOWN",
    "LENGTH(t.s) > 2", "t.s || 'x' = 'abc1x'", "CONCAT(t.s, 'x') = 'abc1x'",
    "ABS(t.a - t.b) > 2", "GREATEST(t.a, t.b) >= 3",
]
U_ATOMS = [
    "u.a > 2", "u.b IS NULL", "t.a > u.a", "t.a = u.a", "t.b < u.b",
    "u.a IS DISTINCT FROM u.b", "u.b > 1", "t.a + u.b > 4",
]
FROM_CLAUSES = [
    "FROM t",
    "FROM t JOIN u ON t.a = u.a",
    "FROM t LEFT JOIN u ON t.a = u.a",
]
PLAIN_ITEMS = [
    ["t.id", "t.a", "t.b", "t.s"],
    ["t.id", "COALESCE(t.b, t.a)", "t.a"],
    ["t.id", "CASE WHEN t.b IS NULL THEN -1 ELSE t.b END"],
    ["t.a", "t.b"],
    ["t.id", "t.a % 2", "(t.a + t.b) % 3"],
    ["t.id", "CONCAT(t.s, '!')", "t.s || '!'"],
    ["t.id", "CONCAT(t.s, '!', t.s)", "CONCAT('x', NULL, 'y')"],
    ["t.id", "REPLACE(t.s, 'a', 'X')", "LENGTH(t.s)", "UPPER(t.s)", "LOWER(t.s)"],
    ["t.id", "ABS(t.a - t.b)", "SIGN(t.a - t.b)", "GREATEST(t.a, t.b)", "LEAST(t.a, t.b)"],
    ["t.id", "ROUND(t.a + 0.5, 1)", "FLOOR(t.a / 2)", "CEIL(t.a / 2)"],
    ["t.id", "NULLIF(t.a, t.b)", "COALESCE(NULLIF(t.a, t.b), -1)"],
    ["t.id", "CASE t.a WHEN 3 THEN 'three' WHEN 5 THEN 'five' ELSE 'other' END"],
    ["t.id", "(t.a > 3) IS TRUE", "(t.a > 3) IS UNKNOWN", "t.a IS NOT DISTINCT FROM t.b"],
]
JOIN_PLAIN_ITEMS = [
    ["t.id", "COALESCE(t.b, t.a)", "COALESCE(u.b, -1)"],
    ["t.id", "CONCAT(t.s, CAST(u.b AS TEXT))", "COALESCE(u.b, -1)"],
    ["t.id", "GREATEST(t.a, u.a)", "LEAST(t.b, u.b)"],
]
GROUP_ITEMS = [
    (["t.a", "COUNT(*)", "SUM(t.b)", "AVG(t.b)"], "GROUP BY t.a"),
    (["t.a", "t.b", "COUNT(*)"], "GROUP BY t.a, t.b"),
    (["t.a", "COUNT(DISTINCT t.b)", "MIN(t.b)", "MAX(t.b)"], "GROUP BY t.a"),
    (["t.a % 2", "COUNT(*)", "SUM(t.b)"], "GROUP BY t.a % 2"),
    (["t.a", "STDDEV(t.b)", "VARIANCE(t.b)", "MEDIAN(t.b)"], "GROUP BY t.a"),
    (["t.a", "COUNT(DISTINCT t.b)", "SUM(DISTINCT t.b)"], "GROUP BY t.a"),
    (["t.a", "COUNT(*) FILTER (WHERE t.b > 2)"], "GROUP BY t.a"),
]
AGG_ITEMS = [["COUNT(*)", "SUM(t.a)", "AVG(t.a)"]]
LIMITS = ["", "LIMIT 3", "LIMIT 0", "LIMIT 4 OFFSET 2"]
HAVINGS = ["", "HAVING COUNT(*) > 1", "HAVING SUM(t.b) IS NOT NULL", "HAVING MIN(t.a) > 0"]
ORDERS = ["NULLS LAST", "NULLS FIRST", "DESC NULLS LAST", "ASC NULLS FIRST"]


def _make_query(rng):
    frm = rng.choice(FROM_CLAUSES)
    choice = rng.randrange(6)
    if choice < 3:
        pool = PLAIN_ITEMS + (JOIN_PLAIN_ITEMS if "JOIN u" in frm else [])
        src, grp, hav = rng.choice(pool), "", ""
    elif choice < 5:
        src, grp = rng.choice(GROUP_ITEMS)
        hav = rng.choice(HAVINGS)
    else:
        src, grp, hav = rng.choice(AGG_ITEMS), "", ""
    where = ""
    if rng.random() < 0.6:
        pool = T_ATOMS + (U_ATOMS if "JOIN u" in frm else [])
        parts = [rng.choice(pool) for _ in range(rng.choice([1, 2, 3]))]
        where = "WHERE " + rng.choice([" AND ", " OR "]).join(parts)
    # 输出序号 + 显式 NULLS FIRST/LAST 消除 NULL 排序方向歧义；同时覆盖 ORDER BY 列序号路径。
    order = "ORDER BY " + ", ".join(str(i) for i in range(1, len(src) + 1)) + " " + rng.choice(ORDERS)
    limit = rng.choice(LIMITS)
    return f"SELECT {', '.join(src)} {frm} {where} {grp} {hav} {order} {limit}".replace("  ", " ").strip()


@pytest.mark.parametrize("seed", list(range(100)))
def test_random_duckdb_diff(seed):
    """随机共同 SQL 子集差分：100 seeds × 12 查询 × 有/无索引。"""
    rng = random.Random(seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumendb")
    duck = duckdb.connect(str(root / "duckdb"))
    lum.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
    lum.execute_one("CREATE TABLE u (id INT PRIMARY KEY, a INT, b INT)")
    duck.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
    duck.execute("CREATE TABLE u (id INT PRIMARY KEY, a INT, b INT)")
    for row in _rows_for(rng, 12, True):
        lit = ", ".join(_lit(v) for v in row)
        lum.execute_one(f"INSERT INTO t VALUES ({lit})")
        duck.execute(f"INSERT INTO t VALUES ({lit})")
    for row in _rows_for(rng, 6, False):
        lit = ", ".join(_lit(v) for v in row)
        lum.execute_one(f"INSERT INTO u VALUES ({lit})")
        duck.execute(f"INSERT INTO u VALUES ({lit})")
    if seed % 2 == 0:
        lum.execute_one("CREATE INDEX ix_t_a ON t (a)")
        lum.execute_one("ANALYZE t")
        lum.execute_one("ANALYZE u")
    try:
        for q in range(12):
            sql = _make_query(rng)
            r1, r2 = _lum(lum, sql), _duck(duck, sql)
            assert r1[0] == r2[0] == "ok", (seed, q, sql, r1, r2)
            assert r1[1] == r2[1], (seed, q, sql, r1, r2)
    finally:
        lum.close()
        duck.close()


def test_order_by_ordinal_never_sorts_constant(pair_db):
    """ORDER BY 列序号必须指向输出列；越界序号必须显式报错，不能静默不排序。"""
    lum, duck = pair_db
    sql = "SELECT a, b FROM t ORDER BY 1, 2 NULLS LAST LIMIT 5"
    assert _lum(lum, sql) == _duck(duck, sql)
    sql_desc = "SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY 2 DESC, 1 NULLS LAST"
    assert _lum(lum, sql_desc) == _duck(duck, sql_desc)
    with pytest.raises(LumenError):
        lum.execute_one("SELECT a, b FROM t ORDER BY 3 NULLS LAST")


@pytest.mark.parametrize(
    "expr",
    ["(-7) % 3", "7 % (-3)", "(-7) % (-3)", "0 % (-3)", "(-3.5) % 2", "3.5 % (-2)"],
)
def test_modulo_sign_follows_dividend(pair_db, expr):
    """SQL 取模符号跟随被除数（向零截断），不能用 Python 的 floor 余数。"""
    lum, duck = pair_db
    sql = f"SELECT {expr}"
    assert _lum(lum, sql) == _duck(duck, sql), (expr, _lum(lum, sql), _duck(duck, sql))
