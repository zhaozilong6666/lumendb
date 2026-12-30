"""DuckDB lambda 语法与列表高阶函数差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

QUERIES = [
    "SELECT list_transform([1, 2, 3], lambda x: x * 2)",
    "SELECT list_transform([1, 2, 3], lambda x, i: x + i)",
    "SELECT list_transform([1, 2, 3], lambda x, i: x * i)",
    "SELECT list_filter([1, 2, 3, 4], lambda x: x % 2 = 0)",
    "SELECT list_filter([1, 2, 3, 4], lambda x, i: i > 2)",
    "SELECT list_filter([1, NULL, 3], lambda x: x IS NOT NULL)",
    "SELECT list_reduce([1, 2, 3], lambda acc, x: acc + x)",
    "SELECT list_reduce([1, 2, 3], lambda acc, x: acc + x, 10)",
    "SELECT list_apply([1, 2, 3], lambda x: x + 1)",
    "SELECT list_transform(['a', 'bb'], lambda x: len(x))",
    "SELECT list_sum(list_transform([1, 2, 3], lambda x: x * 2))",
    "SELECT list_transform([1, 2, 3], lambda x: -x)",
    "SELECT list_transform(NULL, lambda x: x + 1)",
    "SELECT list_transform([], lambda x: x + 1)",
    "SELECT list_transform([1, 2], lambda x: upper(cast(x as varchar)))",
]


@pytest.mark.parametrize("q", QUERIES)
def test_lambda_list_functions_match_duckdb(q):
    """lambda x[, i]: expr 与 transform/apply/filter/reduce 对齐 DuckDB。"""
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
        "SELECT list_reduce([], lambda acc, x: acc + x)",
        "SELECT list_transform([1, 2], lambda x, i, j: x + i + j)",
        "SELECT list_transform([1, 2], 10)",
    ],
)
def test_lambda_reject_bad_args(q):
    """空列表归约、非法 lambda 参数个数与非 lambda 参数都应报错。"""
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
