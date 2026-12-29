"""窗口帧 EXCLUDE 差分 oracle：对齐 DuckDB 的 CURRENT ROW/GROUP/TIES/NO OTHERS 语义。

EXCLUDE 同时作用于聚合、NTH_VALUE、FIRST_VALUE 与 LAST_VALUE；
TIES 仅剔除与当前行同排序键的其他行，GROUP 剔除整个并列组。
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
    "SELECT g, v, SUM(v) OVER (ORDER BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE NO OTHERS) AS s FROM t ORDER BY g, v",
    "SELECT g, v, SUM(v) OVER (ORDER BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS s FROM t ORDER BY g, v",
    "SELECT g, v, SUM(v) OVER (ORDER BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) AS s FROM t ORDER BY g, v",
    "SELECT g, v, SUM(v) OVER (ORDER BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) AS s FROM t ORDER BY g, v",
    "SELECT g, v, SUM(v) OVER (ORDER BY g RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS s FROM t ORDER BY g, v",
    "SELECT g, v, SUM(v) OVER (ORDER BY g RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) AS s FROM t ORDER BY g, v",
    "SELECT g, v, SUM(v) OVER (ORDER BY g RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) AS s FROM t ORDER BY g, v",
    "SELECT g, v, COUNT(*) OVER (ORDER BY g RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING EXCLUDE TIES) AS c FROM t ORDER BY g, v",
    "SELECT g, v, FIRST_VALUE(v) OVER (ORDER BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS f FROM t ORDER BY g, v",
    "SELECT g, v, LAST_VALUE(v) OVER (ORDER BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) AS l FROM t ORDER BY g, v",
    "SELECT g, v, SUM(v) OVER (ORDER BY g ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) AS s FROM t ORDER BY g, v",
    "SELECT g, v, SUM(v) OVER (PARTITION BY g ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS s FROM t ORDER BY g, v",
    "SELECT g, v, SUM(v) OVER w AS s FROM t WINDOW w AS (ORDER BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) ORDER BY g, v",
]


@pytest.mark.parametrize("seed", range(3))
def test_frame_exclude_match_duckdb(seed):
    """窗口帧四种 EXCLUDE 模式与位置函数在 NULL/并列/分区下对齐 DuckDB。"""
    rng = random.Random(99800 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        rows = [
            (1, 10), (1, 20), (2, 30), (3, 40), (3, 50), (4, 60),
            (None, 70), (None, 80),
        ]
        if seed:
            rows += [(rng.choice([1, 2, 3, None]), rng.randint(100, 200)) for _ in range(3)]
        for g, v in rows:
            lit = "NULL" if g is None else str(g)
            lum.execute_one(f"INSERT INTO t VALUES ({lit}, {v})")
            duck.execute(f"INSERT INTO t VALUES ({lit}, {v})")

        for q in QUERIES:
            expected = duck.execute(q).fetchall()
            actual = lum.execute_one(q).rows
            assert actual == expected, f"seed={seed} query={q}\n  duck={expected}\n  lum ={actual}"
    finally:
        duck.close()
