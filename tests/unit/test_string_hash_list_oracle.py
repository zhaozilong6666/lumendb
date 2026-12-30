"""字符串切分/判断/切片、哈希与列表聚合快捷函数的 DuckDB 差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

QUERIES = [
    "SELECT split_part('a,b,c', ',', 2)",
    "SELECT split_part('a,b,c', ',', 1)",
    "SELECT split_part('a,b,c', ',', 4)",
    "SELECT split_part('a,b,c', ',', 0)",
    "SELECT split_part('a,b,c', ',', -1)",
    "SELECT split_part('a,b,c', ',', -3)",
    "SELECT split_part('a,b,c', ',', NULL)",
    "SELECT split_part(NULL, ',', 1)",
    "SELECT split_part('abc', '', 1)",
    "SELECT string_split_regex('a1b2', '[0-9]')",
    "SELECT string_split_regex('abc', 'z')",
    "SELECT string_split_regex(NULL, 'a')",
    "SELECT string_split_regex('abc', NULL)",
    "SELECT contains('hello', 'ell')",
    "SELECT contains(NULL, 'a')",
    "SELECT starts_with('hello', 'he')",
    "SELECT starts_with('hello', NULL)",
    "SELECT ends_with('hello', 'lo')",
    "SELECT left('hello', 2)",
    "SELECT left('hello', 0)",
    "SELECT left('hello', -2)",
    "SELECT left('hello', 99)",
    "SELECT right('hello', 2)",
    "SELECT right('hello', 0)",
    "SELECT right('hello', -2)",
    "SELECT right('hello', 99)",
    "SELECT repeat('ab', 3)",
    "SELECT repeat('ab', 0)",
    "SELECT repeat('ab', -1)",
    "SELECT repeat('ab', NULL)",
    "SELECT reverse('abc')",
    "SELECT reverse(NULL)",
    "SELECT instr('hello', 'l')",
    "SELECT instr('hello', 'z')",
    "SELECT instr('hello', '')",
    "SELECT instr('hello', NULL)",
    "SELECT md5('abc')",
    "SELECT md5(NULL)",
    "SELECT sha256('abc')",
    "SELECT sha256(NULL)",
    "SELECT list_sum([1, 2, 3])",
    "SELECT list_sum([1, NULL, 3])",
    "SELECT list_sum([])",
    "SELECT list_sum([1.5, 2.5])",
    "SELECT list_avg([1, 2, 3])",
    "SELECT list_avg([])",
    "SELECT list_min([1, NULL, 3])",
    "SELECT list_min(['a', 'b'])",
    "SELECT list_max([1, NULL, 3])",
    "SELECT list_max(NULL)",
    "SELECT ifnull(NULL, 2)",
    "SELECT ifnull(1, 2)",
    "SELECT left('hello', 2) || right('hello', 2)",
]


@pytest.mark.parametrize("q", QUERIES)
def test_string_hash_list_match_duckdb(q):
    """字符串/哈希/列表快捷函数对齐 DuckDB。"""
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
        "SELECT string_split_regex('abc', '[')",
        "SELECT left('hello')",
        "SELECT right('hello', 1.5)",
        "SELECT repeat('ab', 1.5)",
        "SELECT md5(123)",
        "SELECT sha256(123)",
        "SELECT ifnull(1, 2, 3)",
        "SELECT list_sum(['a', 'b'])",
    ],
)
def test_string_hash_list_reject_bad_args(q):
    """非法正则、参数个数/类型错误在 DuckDB 与 LumenDB 中都应报错。"""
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
