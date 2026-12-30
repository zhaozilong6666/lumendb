"""STRUCT / MAP 字面量、struct_pack、map() 与下标访问差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

QUERIES = [
    "SELECT {'a': 1, 'b': 2}",
    "SELECT {'a': 1}['a']",
    "SELECT {'a': 1}.a",
    "SELECT {'a': NULL, 'b': 'x'}",
    "SELECT struct_pack(a := 1, b := 2)",
    "SELECT struct_pack(a := 1, b := 2).b",
    "SELECT MAP {'a': 1, 'b': 2}",
    "SELECT MAP {'a': 1}['a']",
    "SELECT map(['a', 'b'], [1, 2])",
    "SELECT map([1, 2], ['x', 'y'])[1]",
    "SELECT struct_extract({'a': 1}, 'a')",
    "SELECT {'x': [1, 2]}['x'][2]",
    "SELECT {'a': 1 + 2}['a']",
    "SELECT ROW(1, 2)",
    "SELECT ROW(1, 'a', NULL)",
]


@pytest.mark.parametrize("q", QUERIES)
def test_struct_map_matches_duckdb(q):
    """STRUCT/MAP 字面量、命名参数构造与下标/字段访问对齐 DuckDB。"""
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
        "SELECT {'a': 1}['z']",
        "SELECT struct_extract({'a': 1}, 'z')",
    ],
)
def test_struct_missing_key_rejects(q):
    """STRUCT 访问不存在的键在 DuckDB 与 LumenDB 中都应报错。"""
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
