"""QUALIFY 差分 oracle：对齐 DuckDB。

QUALIFY 在窗口计算后、投影/DISTINCT/ORDER BY/LIMIT 之前过滤行；支持
SELECT 输出别名（含窗口别名）、直接书写窗口函数、与 WHERE/ORDER BY/LIMIT/
DISTINCT 组合。与 SELECT 列表里的同定义窗口调用合并到同一趟。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = "CREATE TABLE t (id INT PRIMARY KEY, i INT, d DOUBLE, s VARCHAR(64));"

QUERIES = [
    "SELECT id, ROW_NUMBER() OVER (PARTITION BY s ORDER BY i NULLS LAST, id) AS rn FROM t QUALIFY rn <= 2 ORDER BY id",
    "SELECT id, RANK() OVER (PARTITION BY s ORDER BY i DESC NULLS LAST, id) AS r FROM t QUALIFY r = 1 ORDER BY id",
    "SELECT id, SUM(i) OVER (PARTITION BY s) AS sm FROM t QUALIFY sm > 6 ORDER BY id",
    "SELECT id, i, ROW_NUMBER() OVER (ORDER BY i NULLS LAST, id) AS rn FROM t WHERE i IS NOT NULL QUALIFY rn <= 3 ORDER BY id",
    "SELECT id, s, ROW_NUMBER() OVER (PARTITION BY s ORDER BY id) AS rn FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY s ORDER BY id) = 1 ORDER BY id",
    "SELECT id, i, DENSE_RANK() OVER (ORDER BY i NULLS LAST, id) AS dr FROM t QUALIFY dr < 3 ORDER BY id",
    "SELECT id, i FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY s ORDER BY i NULLS LAST, id) = 1 ORDER BY id",
    "SELECT id, i, LAG(i) OVER (PARTITION BY s ORDER BY id) AS prev_i FROM t QUALIFY prev_i IS NOT NULL ORDER BY id",
    "SELECT id, i, ROW_NUMBER() OVER (PARTITION BY s ORDER BY i NULLS LAST, id) AS rn FROM t QUALIFY rn <= 2 ORDER BY s NULLS LAST, i NULLS LAST, id",
    "SELECT id, i, ROW_NUMBER() OVER (PARTITION BY s ORDER BY i NULLS LAST, id) AS rn FROM t QUALIFY rn <= 2 ORDER BY id LIMIT 3",
    "SELECT DISTINCT s, ROW_NUMBER() OVER (PARTITION BY s ORDER BY id) AS rn FROM t QUALIFY rn = 1 ORDER BY s NULLS LAST",
    "SELECT id, s, ROW_NUMBER() OVER (PARTITION BY s ORDER BY id) AS rn FROM t QUALIFY rn > 1 AND s IS NOT NULL ORDER BY id",
    "SELECT id, COUNT(*) OVER (PARTITION BY s) AS c FROM t QUALIFY c >= 2 ORDER BY id",
]

VALS_I = [None, 0, 1, 2, 3, 5, 7]
VALS_D = [None, -2.5, 1.5, 4.0, 7.0]
VALS_S = [None, "", "a", "b", "aa", "ab"]


def _lit(value):
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value + "'"
    return str(value)


@pytest.mark.parametrize("seed", range(3))
def test_qualify_matches_duckdb(seed):
    """QUALIFY 的窗口过滤、别名重写与计划位置完全对齐 DuckDB。"""
    rng = random.Random(88100 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        for i in range(1, 15):
            row = (i, rng.choice(VALS_I), rng.choice(VALS_D), rng.choice(VALS_S))
            values = ", ".join(_lit(v) for v in row)
            lum.execute_one(f"INSERT INTO t VALUES ({values})")
            duck.execute(f"INSERT INTO t VALUES ({values})")
        for q in QUERIES:
            expected = duck.execute(q).fetchall()
            actual = lum.execute_one(q).rows
            assert actual == expected, q
    finally:
        lum.close()
        duck.close()


def test_qualify_actually_filters():
    """负向对照：QUALIFY 确实减少行数，而不是被解析器忽略。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    try:
        lum.execute_one(DDL)
        for i in range(1, 8):
            lum.execute_one(f"INSERT INTO t VALUES ({i}, {i}, {i}.0, 'a')")
        base = lum.execute_one(
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY s ORDER BY i) AS rn FROM t ORDER BY id"
        ).rows
        qualified = lum.execute_one(
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY s ORDER BY i) AS rn FROM t QUALIFY rn <= 2 ORDER BY id"
        ).rows
        assert len(base) == 7
        assert qualified == base[:2]
    finally:
        lum.close()
