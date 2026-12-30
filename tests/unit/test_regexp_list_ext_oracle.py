"""REGEXP_EXTRACT_ALL / REGEXP_SPLIT_TO_ARRAY / STRING_SPLIT / ARRAY_TO_STRING / LIST_AGGREGATE 差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

QUERIES = [
    "SELECT regexp_extract_all('a1b2', '[0-9]+')",
    "SELECT regexp_extract_all('abc', '([a-z])')",
    "SELECT regexp_extract_all(NULL, 'a')",
    "SELECT regexp_extract_all('abc', NULL)",
    "SELECT regexp_extract_all('abc', 'z')",
    "SELECT regexp_extract_all('a1b2', '[0-9]+')[2]",
    "SELECT regexp_split_to_array('a,b,c', ',')",
    "SELECT regexp_split_to_array('a,,b', ',')",
    "SELECT regexp_split_to_array('abc', 'z')",
    "SELECT regexp_split_to_array(NULL, ',')",
    "SELECT string_split('a,b,c', ',')",
    "SELECT string_split('a', ',')",
    "SELECT array_to_string([1, 2, 3], ',')",
    "SELECT array_to_string([1, NULL, 3], ',')",
    "SELECT array_to_string(NULL, ',')",
    "SELECT array_to_string(string_split('a,b,c', ','), '-')",
    "SELECT list_aggregate([1, 2, 3], 'sum')",
    "SELECT list_aggregate([1, 2, 3], 'avg')",
    "SELECT list_aggregate([1, 2, 3], 'min')",
    "SELECT list_aggregate([1, 2, 3], 'max')",
    "SELECT list_aggregate([1, 2, 3], 'count')",
    "SELECT list_aggregate([1, NULL, 3], 'sum')",
    "SELECT list_aggregate([], 'sum')",
    "SELECT list_aggregate(NULL, 'sum')",
]


@pytest.mark.parametrize("q", QUERIES)
def test_regexp_and_list_ext_match_duckdb(q):
    """正则全匹配/切分、数组拼接与列表聚合对齐 DuckDB。"""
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
        "SELECT regexp_extract_all('abc', '[')",
        "SELECT array_to_string([1, 2, 3], ',', 'X')",
        "SELECT list_aggregate([1, 2, 3], 'unknown')",
    ],
)
def test_regexp_and_list_ext_reject_bad_args(q):
    """非法正则、多余参数与未知聚合名在 DuckDB 与 LumenDB 中都应报错。"""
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
