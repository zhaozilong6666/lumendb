"""列表字面量/下标/列表函数/UNNEST 差分 oracle：对齐 DuckDB 语义。

下标从 1 开始、负数从尾计、0/越界/NULL 得 NULL；多个 UNNEST 按位置 zip 并补 NULL；
空列表或全 NULL 列表展开为 0 行。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = "CREATE TABLE t (g INT, v INT)"
BASE_DATA = [(1, 10), (1, 20), (2, None), (3, 30)]

QUERIES = [
    "SELECT [1, 2, 3]",
    "SELECT ['a', NULL, 'b']",
    "SELECT []",
    "SELECT LIST_VALUE(1, 2, 3)",
    "SELECT [1, 2, 3][2]",
    "SELECT [1, 2, 3][-1]",
    "SELECT [1, 2, 3][0]",
    "SELECT [1, 2, 3][9]",
    "SELECT [1, 2, 3][NULL]",
    "SELECT LENGTH([1, 2, 3])",
    "SELECT CARDINALITY([1, 2, 3])",
    "SELECT LENGTH('abc')",
    "SELECT LIST_CONTAINS([1, 2, 3], 2)",
    "SELECT LIST_CONTAINS([1, NULL, 3], NULL)",
    "SELECT LIST_EXTRACT([1, 2, 3], 2)",
    "SELECT [1, 2] || [3, 4]",
    "SELECT UNNEST([1, 2, 3])",
    "SELECT UNNEST([])",
    "SELECT g, UNNEST(LIST(v ORDER BY v)) FROM t GROUP BY g ORDER BY g",
    "SELECT g, UNNEST([1, 2]) FROM t ORDER BY g",
    "SELECT UNNEST([1, 2]) AS a, UNNEST([3, 4]) AS b",
    "SELECT UNNEST([1, 2, 3]) AS a, UNNEST([4, 5]) AS b",
    "SELECT g, LIST(v ORDER BY v)[1] FROM t GROUP BY g ORDER BY g NULLS LAST",
]


def _norm(rows):
    return [tuple(tuple(x) if isinstance(x, list) else x for x in row) for row in rows]


@pytest.mark.parametrize("seed", range(3))
def test_list_unnest_match_duckdb(seed):
    """列表字面量、下标、列表函数与 UNNEST 在并列/NULL 数据下对齐 DuckDB。"""
    rng = random.Random(99890 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        rows = list(BASE_DATA)
        if seed:
            rows += [(rng.choice([1, 2, 3, None]), rng.choice([None, rng.randint(1, 30)])) for _ in range(3)]
        for g, v in rows:
            sql = f"INSERT INTO t VALUES ({'NULL' if g is None else g}, {'NULL' if v is None else v})"
            lum.execute_one(sql)
            duck.execute(sql)

        for q in QUERIES:
            expected = _norm(duck.execute(q).fetchall())
            actual = _norm(lum.execute_one(q).rows)
            assert actual == expected, f"seed={seed} query={q}\n  duck={expected}\n  lum ={actual}"
    finally:
        duck.close()


def test_unnest_expands_rows():
    """负向对照：UNNEST 必须把单行的列表展开成多行。"""
    root = Path(tempfile.mkdtemp())
    db = Database(root / "lumdb")
    assert db.execute_one("SELECT UNNEST([10, 20, 30])").rows == [(10,), (20,), (30,)]
