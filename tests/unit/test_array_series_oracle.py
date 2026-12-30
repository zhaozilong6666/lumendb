"""数组增删改查函数与 RANGE / GENERATE_SERIES WITH ORDINALITY 的 DuckDB 差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

QUERIES = [
    "SELECT list_position([1,2,3], 2)",
    "SELECT list_position(['a','b'], 'b')",
    "SELECT list_position([1,2,3], 9)",
    "SELECT list_position([1,NULL,2], NULL)",
    "SELECT list_position(NULL, 1)",
    "SELECT array_pop_back([1,2,3])",
    "SELECT array_pop_back([])",
    "SELECT array_pop_back(NULL)",
    "SELECT array_pop_front([1,2,3])",
    "SELECT array_pop_front([])",
    "SELECT array_pop_front(NULL)",
    "SELECT array_push_back([1,2], 3)",
    "SELECT array_push_back(NULL, 3)",
    "SELECT array_push_back([1], NULL)",
    "SELECT array_push_front([1,2], 0)",
    "SELECT array_push_front(NULL, 3)",
    "SELECT array_slice([1,2,3,4], 2, 3)",
    "SELECT array_slice([1,2,3,4], -2, NULL)",
    "SELECT array_slice([1,2,3,4], 2, 2)",
    "SELECT array_slice([1,2,3,4], 1, NULL)",
    "SELECT array_slice([1,2,3,4], NULL, 2)",
    "SELECT array_slice([1,2,3,4], -2, -1)",
    "SELECT array_slice([1,2,3,4], -10, 2)",
    "SELECT array_slice([1,2,3,4], 2, 10)",
    "SELECT array_slice([1,2,3,4], 3, 2)",
    "SELECT array_slice([1,2,3,4], 0, 2)",
    "SELECT array_slice([1,2,3,4], 2, 0)",
    "SELECT array_slice(NULL, 1, 2)",
    "SELECT array_distinct([1,1,2,NULL,NULL])",
    "SELECT array_distinct([])",
    "SELECT array_distinct(NULL)",
    "SELECT * FROM range(1, 4)",
    "SELECT * FROM range(0, 10, 3)",
    "SELECT * FROM range(5, 1, -2)",
    "SELECT * FROM range(3)",
    "SELECT * FROM range(3) AS r(x)",
    "SELECT * FROM range(1, 4) WITH ORDINALITY",
    "SELECT * FROM range(1, 4) WITH ORDINALITY AS r(x, i)",
    "SELECT * FROM generate_series(1,4) WITH ORDINALITY",
    "SELECT * FROM generate_series(1,4) WITH ORDINALITY AS g(x, i)",
    "SELECT * FROM (VALUES (2),(3)) t(n) JOIN generate_series(1, t.n) g(i) ON i < t.n ORDER BY ALL",
    "SELECT * FROM (VALUES (2),(3)) t(n) LEFT JOIN generate_series(1, t.n) g(i) ON i = 2 ORDER BY ALL",
    "SELECT * FROM range(1, 4) r JOIN range(1, 3) s ON r.range <= s.range ORDER BY ALL",
]


@pytest.mark.parametrize("q", QUERIES)
def test_array_and_series_match_duckdb(q):
    """数组函数族与 RANGE/ORDINALITY 表函数对齐 DuckDB。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        assert lum.execute_one(q).rows == duck.execute(q).fetchall(), q
    finally:
        duck.close()


@pytest.mark.parametrize(
    "q",
    [
        "SELECT list_position([1,2])",
        "SELECT list_position([1,2], 2, 1)",
        "SELECT array_pop_back([1,2], 1)",
        "SELECT array_push_front([1,2])",
        "SELECT array_slice([1,2], 'a', 2)",
        "SELECT * FROM range()",
        "SELECT * FROM range(1, 2, 3, 4)",
        "SELECT * FROM range(1, 4, 0)",
        "SELECT * FROM range(1, 4, 1.5)",
        "SELECT * FROM generate_series(1, 4, 0)",
    ],
)
def test_array_and_series_reject_bad_args(q):
    """非法参数个数/类型在 DuckDB 与 LumenDB 中都应报错。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        with pytest.raises(Exception):
            duck.execute(q)
        with pytest.raises(Exception):
            lum.execute_one(q)
    finally:
        duck.close()
