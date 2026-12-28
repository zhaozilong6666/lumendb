"""CORR 与 APPROX_QUANTILE：对齐 Stratum 统计聚合。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError, TypeMismatchError


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "corr")
    yield database
    database.close()


def _setup(db: Database) -> None:
    db.execute_one("CREATE TABLE t (g TEXT, x INT, y INT)")
    db.execute_one(
        "INSERT INTO t VALUES "
        "('a',1,2),('a',2,4),('a',3,6),('a',4,8),"
        "('b',10,1),('b',20,3),('b',30,2)"
    )


def test_corr_perfect_linear_and_negative(db):
    _setup(db)
    assert db.execute_one("SELECT CORR(y, x) FROM t WHERE g = 'a'").rows == [
        (pytest.approx(1.0),)
    ]
    assert db.execute_one("SELECT CORR(x, y) FROM t WHERE g = 'b'").rows[0][0] == pytest.approx(
        (10 * 1 + 20 * 3 + 30 * 2 - 3 * 20 * 2)
        / (((10 - 20) ** 2 + (20 - 20) ** 2 + (30 - 20) ** 2) * ((1 - 2) ** 2 + (3 - 2) ** 2 + (2 - 2) ** 2)) ** 0.5
    )


def test_corr_group_by_null_and_constant(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT g, CORR(y, x) FROM t GROUP BY g ORDER BY g"
    ).rows
    assert rows[0][1] == pytest.approx(1.0)
    assert rows[1][1] == pytest.approx(0.5)
    assert db.execute_one("SELECT CORR(y, x) FROM t WHERE x = 1").rows == [(None,)]
    assert db.execute_one("SELECT CORR(y, 5) FROM t").rows == [(None,)]


def test_corr_skips_null_pairs(db):
    """CORR 的第二参数为 NULL 时跳过该行，不抛未捕获异常。"""
    db.execute_one("CREATE TABLE p (x INT, y INT)")
    db.execute_one("INSERT INTO p VALUES (1, 2), (2, NULL), (3, 6), (NULL, 8)")
    assert db.execute_one("SELECT CORR(x, y) FROM p").rows == [(pytest.approx(1.0),)]
    assert db.execute_one("SELECT CORR(x, y) FROM p WHERE x = 2").rows == [(None,)]


def test_approx_quantile(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT APPROX_QUANTILE(x, 0.5), APPROX_QUANTILE(x, 0.95) FROM t WHERE g = 'a'"
    ).rows
    assert rows == [(pytest.approx(2.5), pytest.approx(3.85))]
    grouped = db.execute_one(
        "SELECT g, APPROX_QUANTILE(x, 0.5) FROM t GROUP BY g ORDER BY g"
    ).rows
    assert grouped == [("a", 2.5), ("b", 20.0)]


def test_approx_quantile_rejects_bad_fraction(db):
    _setup(db)
    with pytest.raises(TypeMismatchError):
        db.execute_one("SELECT APPROX_QUANTILE(x, 2) FROM t")
    with pytest.raises(TypeMismatchError):
        db.execute_one("SELECT CORR(y, 'bad') FROM t")


def test_two_arg_stat_aggregates_reject_distinct(db):
    _setup(db)
    with pytest.raises(NotSupportedError):
        db.execute_one("SELECT CORR(DISTINCT y, x) FROM t")
    with pytest.raises(NotSupportedError):
        db.execute_one("SELECT APPROX_QUANTILE(DISTINCT x, 0.5) FROM t")
    with pytest.raises(NotSupportedError):
        db.execute_one("SELECT PERCENTILE_CONT(DISTINCT 0.5, x) FROM t")
