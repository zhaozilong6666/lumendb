"""INTERVAL 字面量、日期加减与乘法差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

QUERIES = [
    "SELECT DATE '2024-03-15' + INTERVAL 1 DAY",
    "SELECT DATE '2024-03-15' + INTERVAL 2 MONTH",
    "SELECT DATE '2024-03-15' + INTERVAL 1 YEAR",
    "SELECT INTERVAL 3 DAY",
    "SELECT TIMESTAMP '2024-03-15 12:00:00' + INTERVAL 90 MINUTE",
    "SELECT DATE '2024-03-15' - INTERVAL 1 WEEK",
    "SELECT INTERVAL '1 day 2 hours'",
    "SELECT INTERVAL 1 YEAR + INTERVAL 2 MONTH",
    "SELECT INTERVAL 3 DAY * 2",
    "SELECT 2 * INTERVAL 3 DAY",
    "SELECT DATE '2024-03-15' + INTERVAL '1 day'",
    "SELECT DATE '2024-03-15' + INTERVAL 1 DAY - INTERVAL 2 HOUR",
]


@pytest.mark.parametrize("q", QUERIES)
def test_interval_matches_duckdb(q):
    """INTERVAL 构造与日期/时间戳算术结果对齐 DuckDB。"""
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
        "SELECT INTERVAL 3 FORTNIGHT",
        "SELECT INTERVAL 'nonsense'",
    ],
)
def test_interval_rejects_bad_args(q):
    """非法单位与字面量在 DuckDB 与 LumenDB 中都应报错。"""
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
