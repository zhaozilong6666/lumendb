"""DuckDB 内建别名、字符串编码与标量 generate_series / concat_ws 差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

QUERIES = [
    "SELECT concat_ws(',', 'a', 'b', 'c')",
    "SELECT concat_ws(',', 'a', NULL, 'c')",
    "SELECT concat_ws(NULL, 'a', 'b')",
    "SELECT concat_ws(',', NULL)",
    "SELECT concat_ws(',', 1, 2)",
    "SELECT generate_series(1, 4, 1)",
    "SELECT generate_series(1, 4, 2)",
    "SELECT generate_series(4, 1, -1)",
    "SELECT generate_series(1, 4, 0)",
    "SELECT generate_series(1)",
    "SELECT generate_series(3)",
    "SELECT generate_series(NULL, 4, 1)",
    "SELECT generate_series(1, 4, 1)[2]",
    "SELECT list_sum(generate_series(1, 4, 1))",
    "SELECT generate_series(1, 1)",
    "SELECT generate_series(4, 1, 1)",
    "SELECT array_cat([1,2],[3])",
    "SELECT array_contains([1,2],2)",
    "SELECT array_extract([1,2,3],2)",
    "SELECT array_position([1,2,3],2)",
    "SELECT array_value(1,2,3)",
    "SELECT str_split('a,b,c',',')",
    "SELECT split('a,b,c',',')",
    "SELECT string_to_array('a,b,c',',')",
    "SELECT str_split_regex('a1b2','[0-9]')",
    "SELECT char_length('abc')",
    "SELECT pow(2,3)",
    "SELECT sha1('abc')",
    "SELECT to_base64('abc')",
    "SELECT to_hex('abc')",
    "SELECT hex('abc')",
    "SELECT base64('abc')",
    "SELECT url_encode('a b+c')",
    "SELECT ascii('A')",
    "SELECT chr(65)",
    "SELECT translate('abc','a','A')",
    "SELECT regexp_escape('a.b')",
    "SELECT pi()",
    "SELECT degrees(1.0)",
    "SELECT radians(180.0)",
    "SELECT signbit(-1.0)",
    "SELECT bit_length('abc')",
    "SELECT constant_or_null(1, true)",
    "SELECT constant_or_null(1, false)",
    "SELECT constant_or_null(1, NULL)",
    "SELECT array_sort([3,1,2])",
    "SELECT array_reverse_sort([3,1,2])",
    "SELECT list_zip([1,2],['a','b'])",
    "SELECT array_zip([1,2],['a','b'])",
    "SELECT typeof(1)",
]


@pytest.mark.parametrize("q", QUERIES)
def test_builtin_aliases_match_duckdb(q):
    """内建别名、编码与标量序列函数对齐 DuckDB。"""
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
        "SELECT concat_ws(1, 'a', 'b')",
        "SELECT concat_ws(',')",
        "SELECT generate_series(1, 4, 1.5)",
        "SELECT generate_series(1, 2, 3, 4)",
        "SELECT char_length(1)",
        "SELECT ascii(1)",
        "SELECT chr('a')",
        "SELECT to_base64(1)",
        "SELECT typeof()",
    ],
)
def test_builtin_aliases_reject_bad_args(q):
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
