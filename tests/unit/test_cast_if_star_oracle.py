""":: 转换、IF 条件函数与 SELECT * EXCLUDE/REPLACE/RENAME 差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

QUERIES = [
    "SELECT 1::INTEGER",
    "SELECT 1::BIGINT",
    "SELECT 1::DOUBLE",
    "SELECT 1::VARCHAR",
    "SELECT '1'::INTEGER",
    "SELECT 1::INTEGER + 2::INTEGER",
    "SELECT [1, 2]::INTEGER[]",
    "SELECT 1::INTEGER::VARCHAR",
    "SELECT ['1', '2']::INTEGER[]",
    "SELECT [1, 2]::VARCHAR[]",
    "SELECT IF(1 = 1, 'a', 'b')",
    "SELECT IF(1 = 0, 'a', 'b')",
    "SELECT IF(NULL, 1, 2)",
    "SELECT IF(1, 'a', 'b')",
    "SELECT IF(TRUE, 1, NULL)",
    "SELECT IF(1 = 1, 1, 2) + IF(FALSE, 10, 20)",
    "SELECT * EXCLUDE (b) FROM (SELECT 1 AS a, 2 AS b) t",
    "SELECT * REPLACE (a + 1 AS a) FROM (SELECT 1 AS a) t",
    "SELECT * RENAME (a AS c) FROM (SELECT 1 AS a) t",
    "SELECT * EXCLUDE (b) REPLACE (a + 1 AS a) RENAME (c AS d) FROM (SELECT 1 AS a, 2 AS b, 3 AS c) t",
    "SELECT a FROM (SELECT 1 AS a, 2 AS b) t",
    "SELECT * FROM (SELECT 1 AS a) t",
    "SELECT * RENAME (z AS c) FROM (SELECT 1 AS a) t",
    "SELECT col0 FROM (VALUES (10), (20))",
]


@pytest.mark.parametrize("q", QUERIES)
def test_cast_if_star_match_duckdb(q):
    """:: 转换、IF 与星号列修饰对齐 DuckDB。"""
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
        "SELECT 'abc'::INTEGER",
        "SELECT [1, 'x']::INTEGER[]",
        "SELECT IF(TRUE, 'a')",
        "SELECT * EXCLUDE (b, c) FROM (VALUES (1, 2, 3))",
    ],
)
def test_cast_if_star_reject_bad_args(q):
    """非法转换、参数与修饰列名在 DuckDB 与 LumenDB 中都应报错。"""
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
