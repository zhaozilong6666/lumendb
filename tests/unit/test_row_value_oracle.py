"""行值/元组比较差分 oracle：对齐 DuckDB 的 NULLS LAST 全序与三值语义。

二元行比较使用 NULLS LAST 全序（NULL = NULL 为真）；IN 值列表用 null-safe
相等；IN 子查询与 ANY/ALL 的相等用 3VL，排序比较沿用 NULLS LAST 全序。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = (
    "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT);"
    "CREATE TABLE u (x INT, y INT);"
)

QUERIES = [
    "SELECT id FROM t WHERE (a, b) = (1, 2) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) <> (1, 2) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) < (2, 3) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) <= (1, 3) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) > (1, 2) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) >= (2, 3) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) = (NULL, 2) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) < (NULL, 2) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) > (NULL, 2) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) IN (SELECT x, y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) NOT IN (SELECT x, y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) IN ((1, 2), (2, 3), (NULL, 4)) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) NOT IN ((1, 2), (2, 3)) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) IN (SELECT x, y FROM u WHERE x > 10) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) NOT IN (SELECT x, y FROM u WHERE x > 10) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) = ANY (SELECT x, y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) = ALL (SELECT x, y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) <> ANY (SELECT x, y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) < ANY (SELECT x, y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) <= ALL (SELECT x, y FROM u) ORDER BY id",
    "SELECT id FROM t WHERE (a, b) > SOME (SELECT x, y FROM u) ORDER BY id",
    "SELECT id, (a, b) = (1, 2) AS eq, (a, b) < (2, 3) AS lt, "
    "(a, b) IN (SELECT x, y FROM u) AS hit FROM t ORDER BY id",
    "SELECT id FROM t WHERE (a, b) NOT IN ((NULL, 2), (1, 3)) ORDER BY id",
]

VALS = [None, 0, 1, 2, 3, 5]


def _lit(value):
    return "NULL" if value is None else str(value)


@pytest.mark.parametrize("seed", range(4))
def test_row_value_matches_duckdb(seed):
    """行值比较、IN 与量化比较在 NULL 与空集下完全对齐 DuckDB。"""
    rng = random.Random(99100 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        for i in range(1, 13):
            lit = ", ".join(_lit(v) for v in (i, rng.choice(VALS), rng.choice(VALS)))
            lum.execute_one(f"INSERT INTO t VALUES ({lit})")
            duck.execute(f"INSERT INTO t VALUES ({lit})")
        for _ in range(5):
            lit = ", ".join(_lit(rng.choice(VALS)) for _ in range(2))
            lum.execute_one(f"INSERT INTO u VALUES ({lit})")
            duck.execute(f"INSERT INTO u VALUES ({lit})")

        for q in QUERIES:
            expected = duck.execute(q).fetchall()
            actual = lum.execute_one(q).rows
            assert actual == expected, f"seed={seed} query={q}\n  duck={expected}\n  lum ={actual}"
    finally:
        duck.close()
        lum.close()
