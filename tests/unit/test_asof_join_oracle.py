"""ASOF JOIN / ASOF LEFT JOIN 最近匹配语义差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

SETUP = [
    "CREATE TABLE t(id INT, k INT, v VARCHAR(64))",
    "INSERT INTO t VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c'), (4, 1, 'd')",
    "CREATE TABLE s(id INT, k INT, w VARCHAR(64))",
    "INSERT INTO s VALUES (2, 1, 'x'), (3, 2, 'y')",
]

QUERIES = [
    "SELECT * FROM t ASOF JOIN s ON t.id >= s.id ORDER BY 1, 2",
    "SELECT * FROM t ASOF JOIN s ON t.id <= s.id ORDER BY 1, 2",
    "SELECT * FROM t ASOF LEFT JOIN s ON t.id >= s.id ORDER BY 1, 2",
    "SELECT * FROM s ASOF JOIN t ON s.id >= t.id ORDER BY 1, 2",
    "SELECT * FROM t ASOF JOIN s ON t.k = s.k AND t.id >= s.id ORDER BY 1, 2",
    "SELECT * FROM t ASOF LEFT JOIN s ON t.k = s.k AND t.id <= s.id ORDER BY 1, 2",
]


@pytest.mark.parametrize("q", QUERIES)
def test_asof_join_matches_duckdb(q):
    """ASOF 最近匹配、等值附加条件与 LEFT 补空对齐 DuckDB。"""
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


@pytest.mark.parametrize(
    "q",
    [
        "SELECT * FROM t ASOF JOIN s ON t.id = s.id",
        "SELECT * FROM t ASOF JOIN s ON t.id >= s.id AND t.id <= s.id",
    ],
)
def test_asof_join_rejects_bad_on(q):
    """ON 缺少不等式或含多个不等式时 DuckDB 与 LumenDB 都应报错。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        for s in SETUP:
            duck.execute(s)
            lum.execute_one(s)
        with pytest.raises(Exception):
            duck.execute(q)
        with pytest.raises(Exception):
            lum.execute_one(q)
    finally:
        duck.close()
