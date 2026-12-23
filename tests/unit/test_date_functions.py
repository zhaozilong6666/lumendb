"""日期/时间标量函数：对齐 Stratum 的 DATE_TRUNC/EXTRACT/DATE_ADD/DATE_DIFF。"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from lumendb.engine.database import Database
from lumendb.errors import TypeMismatchError


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "datefuncs")
    yield database
    database.close()


def _us(year, month, day, hour=0, minute=0, second=0, microsecond=0) -> int:
    dt = datetime(year, month, day, hour, minute, second, microsecond, tzinfo=timezone.utc)
    delta = dt - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def _setup(db: Database) -> None:
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, ts BIGINT NULL)")
    # 2026-01-17 12:34:56.123456 UTC，星期六；另两行覆盖月初/月末与 NULL
    db.execute_one(
        "INSERT INTO t VALUES "
        f"(1, {_us(2026, 1, 17, 12, 34, 56, 123456)}),"
        f"(2, {_us(2024, 1, 31, 23, 59, 59, 999999)}),"
        "(3, NULL)"
    )


def test_date_trunc_fixed_units(db):
    _setup(db)
    val = _us(2026, 1, 17, 12, 34, 56, 123456)
    cases = {
        "second": _us(2026, 1, 17, 12, 34, 56),
        "minute": _us(2026, 1, 17, 12, 34, 0),
        "hour": _us(2026, 1, 17, 12, 0, 0),
        "day": _us(2026, 1, 17),
        "week": _us(2026, 1, 12),  # 周一
        "millisecond": _us(2026, 1, 17, 12, 34, 56, 123000),
        "microsecond": val,
    }
    for unit, expected in cases.items():
        assert db.execute_one(
            f"SELECT DATE_TRUNC('{unit}', ts) FROM t WHERE id = 1"
        ).rows == [(expected,)], unit


def test_date_trunc_calendar_units(db):
    _setup(db)
    assert db.execute_one("SELECT DATE_TRUNC('month', ts) FROM t WHERE id = 1").rows == [
        (_us(2026, 1, 1),)
    ]
    assert db.execute_one("SELECT DATE_TRUNC('quarter', ts) FROM t WHERE id = 1").rows == [
        (_us(2026, 1, 1),)
    ]
    assert db.execute_one("SELECT DATE_TRUNC('quarter', ts) FROM t WHERE id = 2").rows == [
        (_us(2024, 1, 1),)
    ]
    assert db.execute_one("SELECT DATE_TRUNC('year', ts) FROM t WHERE id = 1").rows == [
        (_us(2026, 1, 1),)
    ]
    assert db.execute_one("SELECT DATE_TRUNC('decade', ts) FROM t WHERE id = 1").rows == [
        (_us(2020, 1, 1),)
    ]
    # Stratum 约定：世纪从第 01 年起（2001..2100）
    assert db.execute_one("SELECT DATE_TRUNC('century', ts) FROM t WHERE id = 1").rows == [
        (_us(2001, 1, 1),)
    ]
    assert db.execute_one("SELECT DATE_TRUNC('millennium', ts) FROM t WHERE id = 1").rows == [
        (_us(2001, 1, 1),)
    ]


def test_extract_fields_and_syntax(db):
    _setup(db)
    assert db.execute_one(
        "SELECT EXTRACT(YEAR FROM ts), EXTRACT(MONTH FROM ts), EXTRACT(DAY FROM ts), "
        "EXTRACT(HOUR FROM ts), EXTRACT(MINUTE FROM ts), EXTRACT(SECOND FROM ts), "
        "EXTRACT(MILLISECOND FROM ts), EXTRACT(MICROSECOND FROM ts), "
        "EXTRACT(NANOSECOND FROM ts), EXTRACT(EPOCH FROM ts), "
        "EXTRACT(DOW FROM ts), EXTRACT(ISODOW FROM ts), EXTRACT(WEEK FROM ts), "
        "EXTRACT(QUARTER FROM ts), EXTRACT(DECADE FROM ts), EXTRACT(CENTURY FROM ts), "
        "EXTRACT(MILLENNIUM FROM ts) FROM t WHERE id = 1"
    ).rows == [(
        2026, 1, 17, 12, 34, 56, 123, 123456, 123456000,
        1768653296, 6, 6, 3, 1, 202, 21, 3,
    )]
    # Stratum 函数形式：EXTRACT(field, timestamp) 与字符串字段
    assert db.execute_one("SELECT EXTRACT('hour', ts) FROM t WHERE id = 1").rows == [(12,)]
    assert db.execute_one("SELECT EXTRACT(YEAR, ts) FROM t WHERE id = 1").rows == [(2026,)]


def test_date_add_fixed_and_calendar(db):
    _setup(db)
    assert db.execute_one("SELECT DATE_ADD('hour', 2, ts) FROM t WHERE id = 1").rows == [
        (_us(2026, 1, 17, 14, 34, 56, 123456),)
    ]
    assert db.execute_one("SELECT DATE_ADD('day', -1, ts) FROM t WHERE id = 1").rows == [
        (_us(2026, 1, 16, 12, 34, 56, 123456),)
    ]
    assert db.execute_one("SELECT DATE_ADD('month', 1, ts) FROM t WHERE id = 2").rows == [
        (_us(2024, 2, 29, 23, 59, 59, 999999),)
    ]
    assert db.execute_one("SELECT DATE_ADD('year', 2, ts) FROM t WHERE id = 2").rows == [
        (_us(2026, 1, 31, 23, 59, 59, 999999),)
    ]
    assert db.execute_one("SELECT DATE_ADD('quarter', -1, ts) FROM t WHERE id = 1").rows == [
        (_us(2025, 10, 17, 12, 34, 56, 123456),)
    ]


def test_date_diff_fixed_and_calendar(db):
    _setup(db)
    a = _us(2026, 1, 17, 12, 0, 0)
    b = _us(2026, 1, 15, 0, 0, 0)
    assert db.execute_one(f"SELECT DATE_DIFF('day', {a}, {b})").rows == [(2.5,)]
    assert db.execute_one(f"SELECT DATE_DIFF('hour', {a}, {b})").rows == [(60.0,)]
    assert db.execute_one(
        f"SELECT DATE_DIFF('month', {_us(2026, 3, 1)}, {_us(2026, 1, 15)})"
    ).rows == [(1.0,)]
    assert db.execute_one(
        f"SELECT DATE_DIFF('year', {_us(2026, 1, 1)}, {_us(2020, 1, 1)})"
    ).rows == [(6.0,)]


def test_iso_string_arguments_and_null(db):
    _setup(db)
    assert db.execute_one(
        "SELECT DATE_TRUNC('day', '2026-01-17 12:34:56'), "
        "EXTRACT(YEAR FROM '2026-01-17'), "
        "DATE_ADD('day', 1, '2026-01-17'), "
        "DATE_DIFF('day', '2026-01-17', '2026-01-15')"
    ).rows == [(_us(2026, 1, 17), 2026, _us(2026, 1, 18), 2.0)]
    assert db.execute_one(
        "SELECT DATE_TRUNC('day', ts), EXTRACT(YEAR FROM ts), "
        "DATE_ADD('day', 1, ts), DATE_DIFF('day', ts, ts) FROM t WHERE id = 3"
    ).rows == [(None, None, None, None)]


def test_date_functions_in_where_group_by_order_by(db):
    _setup(db)
    assert db.execute_one(
        "SELECT EXTRACT(YEAR FROM ts) AS y, COUNT(*) FROM t "
        "WHERE ts IS NOT NULL GROUP BY EXTRACT(YEAR FROM ts) ORDER BY y"
    ).rows == [(2024, 1), (2026, 1)]
    assert db.execute_one(
        "SELECT id FROM t WHERE DATE_TRUNC('month', ts) = DATE_TRUNC('month', '2026-01-01')"
    ).rows == [(1,)]


@pytest.mark.parametrize("sql", [
    "SELECT DATE_TRUNC('fortnight', ts) FROM t",
    "SELECT EXTRACT(FORTNIGHT FROM ts) FROM t",
    "SELECT DATE_ADD('fortnight', 1, ts) FROM t",
    "SELECT DATE_DIFF('fortnight', ts, ts) FROM t",
    "SELECT DATE_TRUNC('day', 'not-a-time') FROM t",
])
def test_date_functions_reject_invalid_args(db, sql):
    _setup(db)
    with pytest.raises(TypeMismatchError):
        db.execute_one(sql)
