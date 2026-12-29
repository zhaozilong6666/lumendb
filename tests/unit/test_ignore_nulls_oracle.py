"""窗口函数 IGNORE/RESPECT NULLS 差分 oracle：对齐 DuckDB 的空值跳过语义。

IGNORE NULLS 对 FIRST_VALUE/LAST_VALUE/NTH_VALUE 过滤帧内空值；
对 LAG/LEAD 按非 NULL 值计数偏移，分区内找不到足够非 NULL 值时回退默认值。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = "CREATE TABLE t (g INT, v INT)"

QUERIES = [
    "SELECT g, v, FIRST_VALUE(v IGNORE NULLS) OVER (PARTITION BY g ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS f FROM t ORDER BY g, v",
    "SELECT g, v, LAST_VALUE(v IGNORE NULLS) OVER (PARTITION BY g ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS l FROM t ORDER BY g, v",
    "SELECT g, v, NTH_VALUE(v, 2 IGNORE NULLS) OVER (PARTITION BY g ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS n FROM t ORDER BY g, v",
    "SELECT g, v, LAG(v IGNORE NULLS) OVER (PARTITION BY g ORDER BY v) AS p FROM t ORDER BY g, v",
    "SELECT g, v, LAG(v, 2 IGNORE NULLS) OVER (PARTITION BY g ORDER BY v) AS p FROM t ORDER BY g, v",
    "SELECT g, v, LEAD(v IGNORE NULLS) OVER (PARTITION BY g ORDER BY v) AS n FROM t ORDER BY g, v",
    "SELECT g, v, LAG(v, 1, -1 IGNORE NULLS) OVER (PARTITION BY g ORDER BY v) AS p FROM t ORDER BY g, v",
    "SELECT g, v, LAG(v RESPECT NULLS) OVER (PARTITION BY g ORDER BY v) AS p FROM t ORDER BY g, v",
    "SELECT g, v, FIRST_VALUE(v RESPECT NULLS) OVER (PARTITION BY g ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS f FROM t ORDER BY g, v",
    "SELECT g, v, LAST_VALUE(v IGNORE NULLS) OVER (PARTITION BY g ORDER BY v) AS l FROM t ORDER BY g, v",
    "SELECT g, v, FIRST_VALUE(v IGNORE NULLS) OVER (PARTITION BY g ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS f, LAG(v IGNORE NULLS) OVER (PARTITION BY g ORDER BY v) AS p FROM t ORDER BY g, v",
    "SELECT g, v, LAST_VALUE(v IGNORE NULLS) OVER (PARTITION BY g ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS l FROM t ORDER BY g, v",
    "SELECT g, v, LEAD(v, 2, -1 IGNORE NULLS) OVER (PARTITION BY g ORDER BY v) AS n FROM t ORDER BY g, v",
]


@pytest.mark.parametrize("seed", range(3))
def test_ignore_nulls_match_duckdb(seed):
    """IGNORE/RESPECT NULLS 在 NULL 分区、默认值与 EXCLUDE 帧下对齐 DuckDB。"""
    rng = random.Random(99850 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        rows = [
            (1, None), (1, 10), (1, None), (1, 20), (1, None),
            (2, None), (2, 30), (2, None), (3, None), (3, None),
        ]
        if seed:
            rows += [
                (rng.choice([1, 2, 3, 4]), rng.choice([None, None, rng.randint(100, 200)]))
                for _ in range(3)
            ]
        for g, v in rows:
            lit = "NULL" if v is None else str(v)
            lum.execute_one(f"INSERT INTO t VALUES ({g}, {lit})")
            duck.execute(f"INSERT INTO t VALUES ({g}, {lit})")

        for q in QUERIES:
            expected = duck.execute(q).fetchall()
            actual = lum.execute_one(q).rows
            assert actual == expected, f"seed={seed} query={q}\n  duck={expected}\n  lum ={actual}"
    finally:
        duck.close()
