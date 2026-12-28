"""显式 RANGE 窗口帧：按 ORDER BY 值划帧、数值偏移、并列行、NULL 与降序。"""

from __future__ import annotations

import sqlite3

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError, SQLSyntaxError


ROWS = [(1, 10), (1, 20), (2, 30), (4, 40), (6, 50), (None, 60)]


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "window_range")
    database.execute_one("CREATE TABLE t (g INT, v INT)")
    database.execute_one(
        "INSERT INTO t VALUES (1,10),(1,20),(2,30),(4,40),(6,50),(NULL,60)"
    )
    yield database
    database.close()


def _sqlite_rows(sql: str) -> list[tuple]:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (g INT, v INT)")
    conn.executemany("INSERT INTO t VALUES (?,?)", ROWS)
    rows = conn.execute(sql).fetchall()
    conn.close()
    return rows


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT g, SUM(v) OVER (ORDER BY g NULLS LAST RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM t ORDER BY g NULLS LAST",
        "SELECT g, SUM(v) OVER (ORDER BY g NULLS LAST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t ORDER BY g NULLS LAST",
        "SELECT g, SUM(v) OVER (ORDER BY g NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM t ORDER BY g NULLS LAST",
        "SELECT g, SUM(v) OVER (ORDER BY g DESC NULLS LAST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t ORDER BY g NULLS LAST",
        "SELECT g, COUNT(*) OVER (ORDER BY g NULLS LAST RANGE BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING) FROM t ORDER BY g NULLS LAST",
        "SELECT g, SUM(v) OVER (ORDER BY g NULLS LAST RANGE BETWEEN 2 PRECEDING AND 2 PRECEDING) FROM t ORDER BY g NULLS LAST",
        "SELECT g, FIRST_VALUE(v) OVER (ORDER BY g NULLS LAST RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING), "
        "LAST_VALUE(v) OVER (ORDER BY g NULLS LAST RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t ORDER BY g NULLS LAST",
        "SELECT g, SUM(v) OVER (ORDER BY g NULLS FIRST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING), "
        "COUNT(*) OVER (ORDER BY g NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM t ORDER BY g NULLS FIRST",
        "SELECT g, SUM(v) OVER (PARTITION BY g ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
        "FROM t ORDER BY g NULLS LAST, v",
        "SELECT g, SUM(v) OVER w FROM t WINDOW w AS (ORDER BY g NULLS LAST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) "
        "ORDER BY g NULLS LAST",
    ],
)
def test_range_frame_matches_sqlite(db, sql):
    assert db.execute(sql)[0].rows == _sqlite_rows(sql)


def test_range_frame_rejects_invalid_bounds(db):
    with pytest.raises(SQLSyntaxError):
        db.execute_one(
            "SELECT SUM(v) OVER (ORDER BY g RANGE BETWEEN 1 FOLLOWING AND 1 PRECEDING) FROM t"
        )
    # RANGE 无数值偏移帧按完整 ORDER BY tuple 定界，与 DuckDB 一致：无 ORDER BY 时整组互为 peer
    assert db.execute(
        "SELECT SUM(v) OVER (RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM t"
    )[0].rows == [(210,)] * 6
    assert db.execute(
        "SELECT SUM(v) OVER (ORDER BY g, v RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM t "
        "ORDER BY g NULLS LAST, v"
    )[0].rows == [(10,), (20,), (30,), (40,), (50,), (60,)]
    with pytest.raises(NotSupportedError):
        db.execute_one(
            "SELECT SUM(v) OVER (ORDER BY g, v RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t"
        )
