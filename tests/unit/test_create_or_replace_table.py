"""CREATE OR REPLACE TABLE（DuckDB 对齐）。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError, TableAlreadyExistsError
from lumendb.sql.parser import parse_sql
from lumendb.errors import SQLSyntaxError


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "db")
    yield database
    database.close()


def test_replace_table_schema_and_rows(db):
    db.execute_one("CREATE TABLE t(id INT)")
    db.execute_one("INSERT INTO t VALUES (1), (2)")
    db.execute_one("CREATE OR REPLACE TABLE t(id INT, v VARCHAR(16) DEFAULT 'z')")
    assert db.execute_one("SELECT * FROM t").rows == []
    db.execute_one("INSERT INTO t(id) VALUES (3)")
    assert db.execute_one("SELECT * FROM t ORDER BY id").rows == [(3, "z")]


def test_replace_nonexistent_creates(db):
    db.execute_one("CREATE OR REPLACE TABLE fresh(a INT)")
    db.execute_one("INSERT INTO fresh VALUES (7)")
    assert db.execute_one("SELECT * FROM fresh").rows == [(7,)]


def test_replace_with_ctas(db):
    db.execute_one("CREATE TABLE src(a INT, b INT)")
    db.execute_one("INSERT INTO src VALUES (1, 10), (2, 20)")
    db.execute_one("CREATE OR REPLACE TABLE dst AS SELECT a FROM src WHERE a > 1")
    assert db.execute_one("SELECT * FROM dst").rows == [(2,)]
    db.execute_one("CREATE OR REPLACE TABLE dst AS SELECT b FROM src WHERE a = 1")
    assert db.execute_one("SELECT * FROM dst").rows == [(10,)]


def test_replace_and_if_not_exists_conflict(db):
    with pytest.raises(SQLSyntaxError):
        parse_sql("CREATE OR REPLACE TABLE IF NOT EXISTS t(a INT)")


def test_replace_failure_keeps_old_table(db):
    """新表建表失败时同事务回滚，旧表定义与数据完整保留。"""
    db.execute_one("CREATE TABLE t(id INT)")
    db.execute_one("INSERT INTO t VALUES (42)")
    with pytest.raises(Exception):
        db.execute_one("CREATE OR REPLACE TABLE t(id INT, id INT)")
    assert db.execute_one("SELECT * FROM t").rows == [(42,)]


def test_replace_rejects_dependent_view(db):
    db.execute_one("CREATE TABLE t(id INT)")
    db.execute_one("CREATE VIEW v AS SELECT id FROM t")
    with pytest.raises(BinderError):
        db.execute_one("CREATE OR REPLACE TABLE t(id INT, x INT)")
    assert db.execute_one("SELECT * FROM t").rows == []


def test_plain_create_still_rejects_existing(db):
    db.execute_one("CREATE TABLE t(id INT)")
    with pytest.raises(TableAlreadyExistsError):
        db.execute_one("CREATE TABLE t(id INT, x INT)")


def test_differential_against_duckdb(db):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    steps = [
        "CREATE TABLE t2(id INT)",
        "CREATE OR REPLACE TABLE t2(id INT, x INT)",
        "INSERT INTO t2 VALUES (1, 10), (2, 20)",
        "ALTER TABLE t2 ADD COLUMN y VARCHAR(16) DEFAULT 'z'",
        "ALTER TABLE t2 ALTER COLUMN x SET DEFAULT 99",
        "INSERT INTO t2(id) VALUES (3)",
        "SELECT * FROM t2 ORDER BY id",
        "ALTER TABLE t2 RENAME TO t3",
        "SELECT * FROM t3 ORDER BY id",
        "DROP TABLE IF EXISTS t3",
    ]
    try:
        for sql in steps:
            duck_rows = con.execute(sql).fetchall()
            lum_res = db.execute_one(sql)
            if sql.startswith("SELECT"):
                assert lum_res.rows == duck_rows, sql
    finally:
        con.close()
