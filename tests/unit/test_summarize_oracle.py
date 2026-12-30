"""SUMMARIZE 12 列统计摘要差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

CASES = [
    (
        "CREATE TABLE t(id INT PRIMARY KEY, v VARCHAR(64) NOT NULL DEFAULT 'x', n INT)",
        ["INSERT INTO t VALUES (1, 'a', 10), (2, 'b', NULL), (3, 'c', 30)"],
    ),
    (
        "CREATE TABLE t(a DOUBLE, b INT)",
        ["INSERT INTO t VALUES (1.5, 10), (2.5, 20), (3.5, 30)"],
    ),
    ("CREATE TABLE t(a INT, b VARCHAR(16))", []),
    (
        "CREATE TABLE t(a INT, b BOOLEAN)",
        ["INSERT INTO t VALUES (1, TRUE), (2, FALSE), (3, TRUE)"],
    ),
]


@pytest.mark.parametrize("setup,inserts", CASES)
def test_summarize_matches_duckdb(setup, inserts):
    """SUMMARIZE 的极值、分位数、空值率与计数对齐 DuckDB。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        duck.execute(setup)
        lum.execute_one(setup)
        for s in inserts:
            duck.execute(s)
            lum.execute_one(s)
        assert lum.execute_one("SUMMARIZE t").rows == duck.execute(
            "SUMMARIZE t"
        ).fetchall()
    finally:
        duck.close()


def test_summarize_rejects_missing_table():
    """不存在的表在 DuckDB 与 LumenDB 中都应报错。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        with pytest.raises(Exception):
            duck.execute("SUMMARIZE nonexistent")
        with pytest.raises(Exception):
            lum.execute_one("SUMMARIZE nonexistent")
    finally:
        duck.close()
