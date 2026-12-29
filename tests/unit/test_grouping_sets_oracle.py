"""GROUPING SETS / ROLLUP / CUBE 差分 oracle：对齐 DuckDB 分组集与 GROUPING 位语义。

按分组集下标顺序输出，每个分组集内按插入序累积；重复分组集不去重。
GROUPING / GROUPING_ID 的位次序与参数顺序一致（高位在前）。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = "CREATE TABLE s (a INT, b INT, c INT, v INT)"

QUERIES = [
    "SELECT a, b, SUM(v) FROM s GROUP BY GROUPING SETS ((a, b), (a), ()) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT a, b, c, SUM(v) FROM s GROUP BY ROLLUP (a, b, c) ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST",
    "SELECT a, b, SUM(v) FROM s GROUP BY CUBE (a, b) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT a, b, GROUPING(a, b) AS g, SUM(v) FROM s GROUP BY ROLLUP (a, b) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT a, GROUPING(a) AS ga, SUM(v) FROM s GROUP BY GROUPING SETS ((a), ()) ORDER BY 1 NULLS LAST",
    "SELECT COALESCE(a, -1) AS ca, SUM(v) FROM s GROUP BY CUBE (a) ORDER BY 1",
    "SELECT a, b, COUNT(*) FROM s GROUP BY GROUPING SETS ((a), (b)) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT a, SUM(v) FROM s WHERE a > 1 GROUP BY ROLLUP (a) ORDER BY 1 NULLS LAST",
    "SELECT a, b, SUM(v) FROM s GROUP BY GROUPING SETS ((a, b), ()) HAVING SUM(v) > 10 ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT a, b, GROUPING_ID() AS gid, SUM(v) FROM s GROUP BY ROLLUP (a, b) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT a, b, GROUPING_ID(a, b) AS gid, SUM(v) FROM s GROUP BY ROLLUP (a, b) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT a, b, GROUPING(a) AS ga, GROUPING(b) AS gb, SUM(v) FROM s GROUP BY CUBE (a, b) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT a, b, SUM(v) FROM s GROUP BY a, ROLLUP (b) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT a, b, SUM(v) FROM s GROUP BY GROUPING SETS ((a, b), (a)), ROLLUP (c) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT GROUPING(a), a, SUM(v) FROM s GROUP BY GROUPING SETS ((a), ()) ORDER BY 2 NULLS LAST",
    "SELECT a, b, SUM(v) FROM s GROUP BY GROUPING SETS ((a, b), (a, b)) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT a, COUNT(*) FROM s GROUP BY ROLLUP (a) HAVING GROUPING(a) = 1",
    "SELECT a + 1, SUM(v) FROM s GROUP BY ROLLUP (a + 1) ORDER BY 1 NULLS LAST",
    "SELECT a, b, SUM(v) FROM s GROUP BY GROUPING SETS ((), (b), (a, b)) ORDER BY 1 NULLS LAST, 2 NULLS LAST",
]

VALS = [None, 1, 2, 10, 20]


def _lit(value):
    return "NULL" if value is None else str(value)


def _canonical(rows):
    return sorted(rows, key=lambda r: tuple((v is None, v if v is not None else 0) for v in r))


@pytest.mark.parametrize("seed", range(3))
def test_grouping_sets_match_duckdb(seed):
    """分组集聚合与 GROUPING/GROUPING_ID 位掩码在 NULL 与重复集下对齐 DuckDB。"""
    rng = random.Random(77400 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        for _ in range(12):
            lit = ", ".join(
                _lit(rng.choice(VALS) if i < 3 else rng.randint(1, 9)) for i in range(4)
            )
            lum.execute_one(f"INSERT INTO s VALUES ({lit})")
            duck.execute(f"INSERT INTO s VALUES ({lit})")

        for q in QUERIES:
            expected = _canonical(duck.execute(q).fetchall())
            actual = _canonical(lum.execute_one(q).rows)
            assert actual == expected, f"seed={seed} query={q}\n  duck={expected}\n  lum ={actual}"
    finally:
        duck.close()
