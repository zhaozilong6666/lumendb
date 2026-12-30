"""SEMI / ANTI JOIN 与 current_schema() 差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

SETUP = [
    "CREATE TABLE t(id INT, v VARCHAR(64))",
    "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    "CREATE TABLE s(id INT, w VARCHAR(64))",
    "INSERT INTO s VALUES (1, 'x'), (3, 'y'), (4, 'z')",
]

QUERIES = [
    "SELECT * FROM t SEMI JOIN s ON t.id = s.id",
    "SELECT * FROM t ANTI JOIN s ON t.id = s.id",
    "SELECT * FROM t SEMI JOIN s USING (id)",
    "SELECT * FROM t ANTI JOIN s USING (id)",
    "SELECT * FROM t SEMI JOIN s USING (id) WHERE v > 'a'",
    "SELECT * FROM t ANTI JOIN s USING (id) ORDER BY id DESC",
    "SELECT t.id FROM t SEMI JOIN s ON t.id = s.id",
    "SELECT * FROM t NATURAL SEMI JOIN s",
    "SELECT * FROM t NATURAL ANTI JOIN s",
    "SELECT * FROM t SEMI JOIN (SELECT id FROM s WHERE id = 1) u ON t.id = u.id",
    "SELECT * FROM t ANTI JOIN s ON t.id = s.id SEMI JOIN (SELECT 1 AS k) k ON TRUE",
    "SELECT current_schema()",
]


@pytest.mark.parametrize("q", QUERIES)
def test_semi_anti_join_match_duckdb(q):
    """SEMI/ANTI JOIN 只输出左表列，USING/NATURAL/ON 与嵌套链式对齐 DuckDB。"""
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
