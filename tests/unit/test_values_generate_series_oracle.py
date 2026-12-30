"""VALUES 表构造与 GENERATE_SERIES 表函数差分 oracle：对齐 DuckDB 语义。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

VALUES_QUERIES = [
    "VALUES (1, 2), (3, 4)",
    "VALUES (1, NULL), (2, 3)",
    "VALUES ('a'), ('b')",
    "SELECT * FROM (VALUES (1, 2), (3, 4)) AS v(a, b)",
    "SELECT * FROM (VALUES (1), (NULL)) AS v(a)",
    "SELECT a FROM (VALUES (1), (2), (3)) AS v(a) WHERE a > 1 ORDER BY a",
    "SELECT a + b FROM (VALUES (1, 2), (3, 4)) AS v(a, b) ORDER BY a",
    "SELECT COUNT(*) FROM (VALUES (1), (2), (3)) AS v(a)",
    "SELECT col0 FROM (VALUES (10), (20))",
    "SELECT i, ROW_NUMBER() OVER (ORDER BY i) AS rn FROM (VALUES (1),(2),(3)) t(i) QUALIFY rn > 1",
    "VALUES (1), (2) UNION ALL VALUES (3)",
]

GENERATE_SERIES_QUERIES = [
    "SELECT * FROM generate_series(1, 4)",
    "SELECT * FROM generate_series(1, 4, 2)",
    "SELECT * FROM generate_series(4, 1, -1)",
    "SELECT * FROM generate_series(NULL, 4)",
    "SELECT * FROM generate_series(1, NULL)",
    "SELECT * FROM generate_series(4, 1)",
    "SELECT * FROM generate_series(1, 4) AS g",
    "SELECT * FROM generate_series(1, 4) g(i)",
    "SELECT i FROM generate_series(1, 4) g(i) WHERE i > 2",
    "SELECT t.id, g.i FROM t, generate_series(1, t.id) g(i) ORDER BY t.id, g.i",
    "SELECT t.id, g.i FROM t JOIN generate_series(1, t.id) g(i) ON g.i > 1 ORDER BY t.id, g.i",
    "SELECT t.id, g.i FROM t LEFT JOIN generate_series(1, t.id) g(i) ON g.i > 1 ORDER BY t.id, g.i",
    "SELECT t.id, g.i FROM t CROSS JOIN generate_series(1, t.id) g(i) ORDER BY t.id, g.i",
]


def _oracle_pair():
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    lum.execute_one("CREATE TABLE t(id INT)")
    duck.execute("CREATE TABLE t(id INT)")
    for sql in ("INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (3)"):
        lum.execute_one(sql)
        duck.execute(sql)
    return lum, duck


@pytest.mark.parametrize("q", VALUES_QUERIES)
def test_values_match_duckdb(q):
    """VALUES 行构造、列别名、NULL 与 QUALIFY 联用对齐 DuckDB。"""
    lum, duck = _oracle_pair()
    try:
        assert lum.execute_one(q).rows == duck.execute(q).fetchall(), q
    finally:
        duck.close()


@pytest.mark.parametrize("q", GENERATE_SERIES_QUERIES)
def test_generate_series_match_duckdb(q):
    """GENERATE_SERIES 的步长、NULL/空范围、列别名与相关 JOIN 对齐 DuckDB。"""
    lum, duck = _oracle_pair()
    try:
        assert lum.execute_one(q).rows == duck.execute(q).fetchall(), q
    finally:
        duck.close()


@pytest.mark.parametrize(
    "q",
    [
        "SELECT * FROM generate_series(1, 4, 0)",
        "SELECT * FROM generate_series(1, 4, 1.5)",
    ],
)
def test_generate_series_rejects_bad_args(q):
    """步长为 0 或非整数时 DuckDB 与 LumenDB 都应报错。"""
    lum, duck = _oracle_pair()
    try:
        with pytest.raises(Exception):
            duck.execute(q)
        with pytest.raises(Exception):
            lum.execute_one(q)
    finally:
        duck.close()
