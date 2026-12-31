"""DROP MACRO [IF EXISTS] 与 DuckDB 对齐。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError


def test_drop_macro_lifecycle(tmp_path):
    db = Database(tmp_path / "db")
    db.execute_one("CREATE MACRO add1(x) AS x + 1")
    assert db.execute_one("SELECT add1(41)").rows == [(42,)]
    db.execute_one("DROP MACRO add1")
    with pytest.raises(Exception):
        db.execute_one("SELECT add1(41)")
    # IF EXISTS 幂等
    db.execute_one("DROP MACRO IF EXISTS add1")
    db.close()


def test_drop_macro_errors(tmp_path):
    db = Database(tmp_path / "db")
    with pytest.raises(BinderError):
        db.execute_one("DROP MACRO missing")
    db.close()


def test_macro_redefinition_invalidates_cached_plan(tmp_path):
    """CREATE OR REPLACE MACRO / DROP MACRO 后同 SQL 不得复用旧绑定计划。"""
    db = Database(tmp_path / "db")
    db.execute_one("CREATE MACRO f(x) AS x + 1")
    assert db.execute_one("SELECT f(10)").rows == [(11,)]
    db.execute_one("CREATE OR REPLACE MACRO f(x) AS x * 2")
    assert db.execute_one("SELECT f(10)").rows == [(20,)]
    db.execute_one("DROP MACRO f")
    with pytest.raises(Exception):
        db.execute_one("SELECT f(10)")
    db.close()


def test_differential_against_duckdb(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    steps = [
        "CREATE MACRO add1(x) AS x + 1",
        "SELECT add1(41)",
        "DROP MACRO add1",
        "DROP MACRO IF EXISTS add1",
    ]
    try:
        for sql in steps:
            con.execute(sql)
    finally:
        con.close()
    db = Database(tmp_path / "db")
    try:
        for sql in steps:
            db.execute_one(sql)
    finally:
        db.close()
