"""DATE/TIMESTAMP/TIME 字面量、日期字段与日期算术差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

QUERIES = [
    "SELECT DATE '2024-03-15'",
    "SELECT TIMESTAMP '2024-03-15 12:30:00'",
    "SELECT TIME '12:30:00'",
    "SELECT CAST('2024-03-15' AS DATE)",
    "SELECT CAST(DATE '2024-03-15' AS VARCHAR)",
    "SELECT YEAR(DATE '2024-03-15')",
    "SELECT MONTH(DATE '2024-03-15')",
    "SELECT DAY(DATE '2024-03-15')",
    "SELECT QUARTER(DATE '2024-03-15')",
    "SELECT DAYOFWEEK(DATE '2024-03-15')",
    "SELECT DAYOFYEAR(DATE '2024-03-15')",
    "SELECT WEEK(DATE '2024-03-15')",
    "SELECT EXTRACT(YEAR FROM DATE '2024-03-15')",
    "SELECT EXTRACT(MONTH FROM DATE '2024-03-15')",
    "SELECT EXTRACT(DAY FROM DATE '2024-03-15')",
    "SELECT date_part('year', DATE '2024-03-15')",
    "SELECT date_trunc('month', DATE '2024-03-15')",
    "SELECT date_trunc('year', DATE '2024-03-15')",
    "SELECT strptime('2024-03-15', '%Y-%m-%d')",
    "SELECT strftime(DATE '2024-03-15', '%Y/%m/%d')",
    "SELECT DATE '2024-03-15' + 7",
    "SELECT DATE '2024-03-15' - 7",
    "SELECT DATE '2024-03-15' - DATE '2024-03-01'",
    "SELECT CURRENT_DATE",
    "SELECT MAKE_DATE(2024, 3, 15)",
    "SELECT MAKE_TIMESTAMP(2024, 3, 15, 12, 30, 0)",
    "SELECT EPOCH(DATE '2024-03-15')",
    "SELECT DATE_DIFF('day', DATE '2024-03-01', DATE '2024-03-15')",
    "SELECT DATE_ADD(DATE '2024-03-15', INTERVAL 2 DAY)",
    "SELECT DATE_ADD(DATE '2024-03-15', INTERVAL 1 MONTH)",
    "SELECT DATE_ADD(DATE '2024-03-15', INTERVAL '-3 days')",
    "SELECT DATE_TRUNC('day', TIMESTAMP '2024-03-15 12:30:00')",
    "SELECT GREATEST(DATE '2024-03-15', DATE '2024-01-01')",
]


@pytest.mark.parametrize("q", QUERIES)
def test_typed_date_literals_match_duckdb(q):
    """日期字面量、字段抽取、截断与算术结果对齐 DuckDB。"""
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
        "SELECT DATE '2024-13-45'",
        "SELECT DATE_DIFF('fortnight', DATE '2024-03-01', DATE '2024-03-15')",
    ],
)
def test_typed_date_reject_bad_args(q):
    """非法日期字面量与未知粒度在 DuckDB 与 LumenDB 中都应报错。"""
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
