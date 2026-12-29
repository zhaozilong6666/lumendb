"""ANY/SOME/ALL 量化比较差分 oracle：对齐 DuckDB 的 3VL 与空集语义。

ANY = OR、ALL = AND；空集 ANY FALSE / ALL TRUE；NULL 参与得 UNKNOWN；
同时覆盖相关子查询、NOT、投影列、别名与 WHERE 组合。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = (
    "CREATE TABLE t (id INT PRIMARY KEY, x INT, s VARCHAR(16));"
    "CREATE TABLE u (y INT);"
)

QUERIES = [
    "SELECT id FROM t WHERE x = ANY (SELECT y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE x <> ALL (SELECT y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE x > ANY (SELECT y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE x >= ALL (SELECT y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE x < ANY (SELECT y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE x <= ALL (SELECT y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE x = ALL (SELECT y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE x <> ANY (SELECT y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE x = SOME (SELECT y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE x = ANY (SELECT y FROM u WHERE y > 10) ORDER BY id",
    "SELECT id FROM t WHERE x <> ALL (SELECT y FROM u WHERE y > 10) ORDER BY id",
    "SELECT id FROM t WHERE x > ALL (SELECT y FROM u WHERE y < 0) ORDER BY id",
    "SELECT id FROM t WHERE x = ANY (SELECT 3) ORDER BY id",
    "SELECT id, x = ANY (SELECT y FROM u) AS a, x <> ALL (SELECT y FROM u) AS b FROM t ORDER BY id",
    "SELECT id FROM t WHERE NOT (x = ANY (SELECT y FROM u)) ORDER BY id",
    "SELECT id FROM t WHERE x = ANY (SELECT y FROM u WHERE y = t.x) ORDER BY id",
    "SELECT id FROM t u2 WHERE u2.x = ANY (SELECT y FROM u) AND s = 'a' ORDER BY id",
    "SELECT id FROM t WHERE x = ANY (SELECT y FROM u) OR x IS NULL ORDER BY id",
]

VALS_X = [None, 0, 1, 2, 3, 5, 7]
VALS_Y = [None, -1, 1, 3, 4]
VALS_S = [None, "a", "b"]


def _lit(value):
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value + "'"
    return str(value)


@pytest.mark.parametrize("seed", range(4))
def test_quantified_comparison_matches_duckdb(seed):
    """量化比较在空集、NULL、相关子查询与 3VL 下完全对齐 DuckDB。"""
    rng = random.Random(99800 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        for i in range(1, 13):
            vals = (i, rng.choice(VALS_X), rng.choice(VALS_S))
            lit = ", ".join(_lit(v) for v in vals)
            lum.execute_one(f"INSERT INTO t VALUES ({lit})")
            duck.execute(f"INSERT INTO t VALUES ({lit})")
        for _ in range(4):
            y = rng.choice(VALS_Y)
            lit = _lit(y)
            lum.execute_one(f"INSERT INTO u VALUES ({lit})")
            duck.execute(f"INSERT INTO u VALUES ({lit})")

        for q in QUERIES:
            expected = duck.execute(q).fetchall()
            actual = lum.execute_one(q).rows
            assert actual == expected, f"seed={seed} query={q}\n  duck={expected}\n  lum ={actual}"
    finally:
        duck.close()
        lum.close()
