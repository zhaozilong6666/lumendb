"""显式 FLOAT → INT/BIGINT 四舍五入对齐 DuckDB / PostgreSQL。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import TypeMismatchError

QUERIES = [
    "SELECT CAST(n AS INT) FROM t ORDER BY id",
    "SELECT CAST(n AS BIGINT) FROM t ORDER BY id",
    "SELECT TRY_CAST(n AS INT) FROM t ORDER BY id",
    "SELECT CAST(-n AS INT) FROM t ORDER BY id",
    "SELECT TRY_CAST(s AS INT) FROM t ORDER BY id",
    "SELECT CAST(2147483647.0 AS BIGINT)",
    "SELECT TRY_CAST(2147483648.0 AS INT)",
    "SELECT TRY_CAST('3.7' AS INT)",
]


def test_differential_against_duckdb(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    setup = [
        "CREATE TABLE t(id INT, n DOUBLE, s VARCHAR(16))",
        "INSERT INTO t VALUES (1, 1.5, '7'), (2, 2.5, 'abc'), "
        "(3, 3.4, '12'), (4, NULL, NULL), (5, -2.5, '9')",
    ]
    con = duckdb.connect()
    try:
        for sql in setup:
            con.execute(sql)
        expected = {sql: con.execute(sql).fetchall() for sql in QUERIES}
    finally:
        con.close()
    db = Database(tmp_path / "db")
    try:
        for sql in setup:
            db.execute_one(sql)
        for sql in QUERIES:
            assert db.execute_one(sql).rows == expected[sql], sql
    finally:
        db.close()


def test_explicit_cast_error_and_implicit_still_forbidden(tmp_path):
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE t(n DOUBLE)")
    db.execute_one("INSERT INTO t VALUES (1.5)")
    with pytest.raises(TypeMismatchError):
        db.execute_one("SELECT CAST(2147483648.0 AS INT)")
    with pytest.raises(TypeMismatchError):
        db.execute_one("CREATE TABLE bad(a INT)")
        db.execute_one("INSERT INTO bad VALUES (1.5)")  # 隐式仍拒绝
    db.close()
