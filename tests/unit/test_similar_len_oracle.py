"""SIMILAR TO 正则谓词与 LEN 列表长度别名差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

QUERIES = [
    "SELECT 'abc' SIMILAR TO 'a.c'",
    "SELECT 'abc' NOT SIMILAR TO 'a.c'",
    "SELECT 'a.b' SIMILAR TO 'a\\.b'",
    "SELECT 'a%b' SIMILAR TO 'a%b'",
    "SELECT NULL SIMILAR TO 'a'",
    "SELECT 'abc' SIMILAR TO NULL",
    "SELECT len([1, 2, 3])",
    "SELECT len('abc')",
    "SELECT len([1, 2, 3]) + len([4])",
]


@pytest.mark.parametrize("q", QUERIES)
def test_similar_to_and_len_match_duckdb(q):
    """SIMILAR TO 正则全匹配与 LEN 别名对齐 DuckDB。"""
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
        "SELECT 'abc' SIMILAR TO 'a.c' ESCAPE '\\'",
        "SELECT 'abc' SIMILAR TO '['",
    ],
)
def test_similar_to_reject_bad_args(q):
    """ESCAPE 子句与非法正则在 DuckDB 与 LumenDB 中都应报错。"""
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
