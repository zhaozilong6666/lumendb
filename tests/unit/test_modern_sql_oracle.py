"""现代 SQL 语法簇差分 oracle：对齐 DuckDB 的 GROUP/ORDER BY ALL、UNION BY NAME、
TRY_CAST、星号修饰器（EXCLUDE/REPLACE/RENAME）与 PIVOT/UNPIVOT 语义。

UNPIVOT 默认丢弃被展开列为 NULL 的行，且物理列序为 [保留列..., 名称列, 值列]。
PIVOT 在派生表上展开为条件聚合，按分组集下标顺序与插入序产出。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = "CREATE TABLE s (a INT, b INT, c INT, v INT)"
DDL_T = "CREATE TABLE t (a INT, b INT, w INT)"

QUERIES = [
    "SELECT a, SUM(v) FROM s GROUP BY ALL ORDER BY 1 NULLS LAST",
    "SELECT 1 AS k, a, SUM(v) FROM s GROUP BY ALL ORDER BY 2 NULLS LAST",
    "SELECT * FROM s ORDER BY ALL",
    "SELECT a, b FROM s UNION BY NAME SELECT b, a FROM t ORDER BY 1, 2",
    "SELECT a, v FROM s UNION BY NAME SELECT a, w FROM t ORDER BY 1, 2",
    "SELECT CAST('123' AS INT) + 1 AS x",
    "SELECT CAST('123' AS VARCHAR) AS x",
    "SELECT TRY_CAST('abc' AS INT) AS x",
    "SELECT TRY_CAST('42' AS INT) AS x",
    "SELECT * REPLACE (v * 2 AS v) FROM s ORDER BY 1, 2, 3",
    "SELECT * RENAME (a AS aa) FROM s ORDER BY 1, 2, 3",
    "SELECT a, * EXCLUDE (a) FROM s ORDER BY 1, 2, 3",
    "SELECT * EXCLUDE (a, c) REPLACE (v + 1 AS v) FROM s ORDER BY 1, 2",
    "SELECT * FROM (SELECT a, b, v FROM s) PIVOT (SUM(v) FOR b IN (10, 20)) ORDER BY a NULLS LAST",
    "SELECT a, v FROM s PIVOT (COUNT(*) FOR b IN (10, 20))",
    "SELECT c, v, val, k FROM s UNPIVOT (val FOR k IN (a, b)) ORDER BY 1, 2, 3, 4",
    "SELECT * FROM (SELECT a, b, v FROM s) UNPIVOT (val FOR k IN (a, b)) ORDER BY 1, 2, 3",
]

VALS = [None, 1, 2, 10, 20]


def _lit(value):
    return "NULL" if value is None else str(value)


def _canonical(rows):
    return sorted(
        rows,
        key=lambda r: tuple(
            (v is None, isinstance(v, str), str(v) if isinstance(v, str) else (v if v is not None else 0))
            for v in r
        ),
    )


@pytest.mark.parametrize("seed", range(3))
def test_modern_sql_match_duckdb(seed):
    """现代 SQL 语法簇在 NULL 与列对齐下对齐 DuckDB。"""
    rng = random.Random(77420 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        for ddl in (DDL, DDL_T):
            lum.execute_one(ddl)
            duck.execute(ddl)
        for _ in range(10):
            row = [rng.choice(VALS) if i < 3 else rng.randint(1, 9) for i in range(4)]
            lit = ", ".join(_lit(v) for v in row)
            lum.execute_one(f"INSERT INTO s VALUES ({lit})")
            duck.execute("INSERT INTO s VALUES (?, ?, ?, ?)", row)
            t_row = [rng.choice([None, 1, 2, 10]), rng.choice([10, 20]), rng.randint(1, 9)]
            lit_t = ", ".join(_lit(v) for v in t_row)
            lum.execute_one(f"INSERT INTO t VALUES ({lit_t})")
            duck.execute("INSERT INTO t VALUES (?, ?, ?)", t_row)

        for q in QUERIES:
            expected = _canonical(duck.execute(q).fetchall())
            actual = _canonical(lum.execute_one(q).rows)
            assert actual == expected, f"seed={seed} query={q}\n  duck={expected}\n  lum ={actual}"
    finally:
        duck.close()
