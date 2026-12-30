"""MAP 访问器与 PIVOT COUNT(*) 条件聚合差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

SETUP = [
    "CREATE TABLE t(id INT, grp VARCHAR(16), v INT)",
    "INSERT INTO t VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'b', 40)",
]

QUERIES = [
    "SELECT map_entries(MAP {'a': 1})",
    "SELECT map_keys(MAP {'a': 1, 'b': 2})",
    "SELECT map_values(MAP {'a': 1, 'b': 2})",
    "SELECT * FROM (SELECT grp, id FROM t) PIVOT (COUNT(*) FOR grp IN ('a', 'b'))",
    "SELECT * FROM t PIVOT (SUM(v) FOR grp IN ('a', 'b'))",
    "SELECT id, v FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY v DESC) = 1 ORDER BY id",
    "SELECT grp, LIST(v ORDER BY v DESC) FROM t GROUP BY grp ORDER BY grp",
    "SELECT grp, STRING_AGG(CAST(v AS VARCHAR), ',' ORDER BY v DESC) FROM t GROUP BY grp ORDER BY grp",
    "SELECT grp, SUM(v) FROM t GROUP BY GROUPING SETS ((grp), ()) ORDER BY grp",
    "SELECT grp, SUM(v) FROM t GROUP BY ROLLUP(grp) ORDER BY grp",
]


@pytest.mark.parametrize("q", QUERIES)
def test_map_pivot_match_duckdb(q):
    """MAP_KEYS/VALUES/ENTRIES 与 PIVOT 条件计数对齐 DuckDB。"""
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
