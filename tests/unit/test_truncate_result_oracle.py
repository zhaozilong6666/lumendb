"""TRUNCATE 返回删除行数对齐 DuckDB。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database


@pytest.mark.parametrize(
    "inserts",
    [
        [],
        ["INSERT INTO t VALUES (1, 'a')"],
        ["INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')"],
    ],
)
def test_truncate_returns_removed_count(inserts):
    """TRUNCATE 返回被清空的行数，与 DuckDB 一致。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        setup = "CREATE TABLE t(id INT, v VARCHAR(64))"
        duck.execute(setup)
        lum.execute_one(setup)
        for s in inserts:
            duck.execute(s)
            lum.execute_one(s)
        assert lum.execute_one("TRUNCATE TABLE t").rows == duck.execute(
            "TRUNCATE TABLE t"
        ).fetchall()
        assert lum.execute_one("SELECT COUNT(*) FROM t").rows == [(0,)]
    finally:
        duck.close()
