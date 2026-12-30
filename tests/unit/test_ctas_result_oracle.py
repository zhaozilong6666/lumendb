"""CREATE TABLE AS SELECT 的返回行数对齐 DuckDB。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database


@pytest.mark.parametrize(
    "q",
    [
        "CREATE TABLE cp AS SELECT * FROM t",
        "CREATE TABLE cp AS SELECT id FROM t WHERE id > 100",
        "CREATE TABLE cp AS SELECT 1 AS a, 'x' AS b",
    ],
)
def test_ctas_returns_row_count(q):
    """CTAS 返回插入行数，与 DuckDB 一致。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        setup = "CREATE TABLE t(id INT, v VARCHAR(64))"
        inserts = "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')"
        duck.execute(setup)
        lum.execute_one(setup)
        duck.execute(inserts)
        lum.execute_one(inserts)
        assert lum.execute_one(q).rows == duck.execute(q).fetchall(), q
        assert lum.execute_one("SELECT * FROM cp ORDER BY 1").rows == duck.execute(
            "SELECT * FROM cp ORDER BY 1"
        ).fetchall(), q
    finally:
        duck.close()
