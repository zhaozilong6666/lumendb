"""显式 ROWS 窗口帧：滑动帧、无界帧、空帧、FIRST/LAST_VALUE、命名窗口与错误边界。"""

from __future__ import annotations

import sqlite3

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError, SQLSyntaxError


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "window_frame")
    database.execute_one("CREATE TABLE t (g INT, v INT)")
    database.execute_one("INSERT INTO t VALUES (1,1),(1,2),(2,3),(2,5)")
    yield database
    database.close()


def _sqlite_rows(sql: str) -> list[tuple]:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (g INT, v INT)")
    conn.execute("INSERT INTO t VALUES (1,1),(1,2),(2,3),(2,5)")
    rows = conn.execute(sql).fetchall()
    conn.close()
    return rows


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT v, SUM(v) OVER (ORDER BY v ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t",
        "SELECT v, SUM(v) OVER (PARTITION BY g ORDER BY v ROWS UNBOUNDED PRECEDING) FROM t",
        "SELECT v, SUM(v) OVER (ORDER BY v ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t",
        "SELECT v, AVG(v) OVER (ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t",
        "SELECT v, COUNT(*) OVER (ORDER BY v ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING) FROM t",
        "SELECT v, SUM(v) OVER (ORDER BY v ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) FROM t",
        "SELECT v, MIN(v) OVER (ORDER BY v ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING), "
        "MAX(v) OVER (ORDER BY v ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM t",
        "SELECT v, FIRST_VALUE(v) OVER (ORDER BY v ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), "
        "LAST_VALUE(v) OVER (ORDER BY v ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t",
        "SELECT v, ROW_NUMBER() OVER (ORDER BY v ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t",
        "SELECT v, COUNT(*) OVER (ORDER BY v ROWS 2 PRECEDING) FROM t",
    ],
)
def test_rows_frame_matches_sqlite(db, sql):
    assert db.execute(sql)[0].rows == _sqlite_rows(sql)


def test_rows_frame_with_named_window(db):
    sql = (
        "SELECT v, SUM(v) OVER w FROM t "
        "WINDOW w AS (PARTITION BY g ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
    )
    assert db.execute(sql)[0].rows == _sqlite_rows(sql)


def test_rows_frame_rejects_invalid_bounds(db):
    with pytest.raises(SQLSyntaxError):
        db.execute_one(
            "SELECT SUM(v) OVER (ORDER BY v ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING) FROM t"
        )
    with pytest.raises(SQLSyntaxError):
        db.execute_one(
            "SELECT SUM(v) OVER (ORDER BY v ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING) FROM t"
        )
    with pytest.raises(NotSupportedError):
        db.execute_one(
            "SELECT SUM(v) OVER (ORDER BY v RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t"
        )
