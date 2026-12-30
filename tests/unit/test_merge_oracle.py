"""MERGE INTO 与 DESCRIBE/SUMMARIZE 差异场景的 DuckDB oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

SETUP = [
    "CREATE TABLE t(id INT PRIMARY KEY, v VARCHAR(64) NOT NULL DEFAULT 'x', n INT)",
    "INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)",
    "CREATE TABLE s(id INT, w VARCHAR(64), k INT)",
    "INSERT INTO s VALUES (2, 'x', 1), (3, 'y', 0), (4, 'z', 1)",
]

QUERIES = [
    "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.w",
    "MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.w, s.k)",
    "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE",
    "MERGE INTO t AS t USING s AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.w WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.w, s.k)",
    "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED AND s.k = 1 THEN UPDATE SET v = s.w WHEN NOT MATCHED AND s.k = 1 THEN INSERT (id, v) VALUES (s.id, s.w)",
    "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED AND s.k = 0 THEN DELETE WHEN NOT MATCHED THEN INSERT (id, v, n) VALUES (s.id, s.w, s.k)",
    "MERGE INTO t USING (SELECT id + 10 AS id, w FROM s) AS src ON t.id = src.id WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.w)",
    "MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, s.k)",
]


@pytest.mark.parametrize("q", QUERIES)
def test_merge_matches_duckdb(q):
    """MERGE 的影响行数与执行后目标表内容都对齐 DuckDB。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        for s in SETUP:
            duck.execute(s)
            lum.execute_one(s)
        assert lum.execute_one(q).rows == duck.execute(q).fetchall(), q
        assert lum.execute_one("SELECT * FROM t ORDER BY id").rows == duck.execute(
            "SELECT * FROM t ORDER BY id"
        ).fetchall(), q
    finally:
        duck.close()
