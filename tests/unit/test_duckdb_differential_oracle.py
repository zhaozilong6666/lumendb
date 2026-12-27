"""LumenDB vs DuckDB 跨 DBMS 差分 oracle（独立 C++ 参照实现）。"""
from __future__ import annotations

import tempfile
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
