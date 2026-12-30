"""DESCRIBE / DESC 表与查询描述差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

SETUP = [
    "CREATE TABLE t(id INT PRIMARY KEY, v VARCHAR(64) NOT NULL DEFAULT 'x', n INT)",
    "INSERT INTO t VALUES (1, 'a', NULL)",
]

QUERIES = [
    "DESCRIBE t",
    "DESC t",
    "DESCRIBE SELECT 1 AS a, 'x' AS b",
    "DESCRIBE SELECT 1 + 2 AS s",
    "DESCRIBE (SELECT id + 0 AS i, v || '' AS s FROM t)",
    "DESCRIBE SELECT [1, 2] AS arr",
]


@pytest.mark.parametrize("q", QUERIES)
def test_describe_matches_duckdb(q):
    """DESCRIBE 的 6 列形状、类型名映射和约束信息对齐 DuckDB。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        for s in SETUP:
            duck.execute(s)
            lum.execute_one(s)
        assert lum.execute_one(q).rows == duck.execute(q).fetchall(), q
    finally:
        duck.close()


def test_describe_rejects_missing_table():
    """不存在的表在 DuckDB 与 LumenDB 中都应报错。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        with pytest.raises(Exception):
            duck.execute("DESCRIBE nonexistent")
        with pytest.raises(Exception):
            lum.execute_one("DESCRIBE nonexistent")
    finally:
        duck.close()
