"""聚合 FILTER (WHERE ...)：条数、NULL、三值逻辑、GROUP BY 与错误边界。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError, TypeMismatchError


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "agg_filter")
    yield database
    database.close()


def _setup(db: Database) -> None:
    db.execute_one("CREATE TABLE t (id INT, g TEXT, v INT, f BOOLEAN)")
    db.execute_one(
        "INSERT INTO t VALUES "
        "(1,'a',10,TRUE),(2,'a',20,FALSE),(3,'a',NULL,TRUE),"
        "(4,'b',30,TRUE),(5,'b',40,TRUE)"
    )


def test_filter_count_sum_avg(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT COUNT(*) FILTER (WHERE f), COUNT(v) FILTER (WHERE f), "
        "SUM(v) FILTER (WHERE f), AVG(v) FILTER (WHERE f) FROM t"
    ).rows
    assert rows == [(4, 3, 80, 80 / 3)]


def test_filter_group_by(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT g, COUNT(*) FILTER (WHERE f), SUM(v) FILTER (WHERE v > 15) FROM t "
        "GROUP BY g ORDER BY g"
    ).rows
    assert rows == [("a", 2, 20), ("b", 2, 70)]


def test_filter_null_and_distinct(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT COUNT(*) FILTER (WHERE NULL), SUM(DISTINCT v) FILTER (WHERE v IS NOT NULL) FROM t"
    ).rows
    assert rows == [(0, 100)]


def test_filter_stat_aggregates(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT STDDEV(v) FILTER (WHERE g = 'b'), MEDIAN(v) FILTER (WHERE g = 'a') FROM t"
    ).rows
    assert rows[0][1] == 15.0
    assert rows[0][0] == pytest.approx(50**0.5)


def test_filter_rejects_scalar_and_non_boolean(db):
    _setup(db)
    with pytest.raises(NotSupportedError):
        db.execute_one("SELECT ABS(v) FILTER (WHERE f) FROM t")
    with pytest.raises(TypeMismatchError):
        db.execute_one("SELECT COUNT(*) FILTER (WHERE v) FROM t")


def test_filter_rejects_nested_aggregate(db):
    _setup(db)
    with pytest.raises(NotSupportedError):
        db.execute_one("SELECT COUNT(*) FILTER (WHERE COUNT(*) > 1) FROM t")


def test_filter_column_named_filter(db):
    """FILTER 是非保留字，列名仍可用。"""
    db.execute_one("CREATE TABLE t (filter INT)")
    db.execute_one("INSERT INTO t VALUES (7)")
    assert db.execute_one("SELECT filter FROM t").rows == [(7,)]
