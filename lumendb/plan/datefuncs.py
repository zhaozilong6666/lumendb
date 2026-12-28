"""日期/时间标量函数，对齐 Stratum 的 SQL 接口。

LumenDB 的时间轴是 UTC 微秒整数（与 ``timeutil.parse_time_literal`` 一致），
所以 DATE_TRUNC / EXTRACT / DATE_ADD / DATE_DIFF 直接消费 BIGINT 微秒，
也接受 ISO-8601 字符串字面量。
"""

from __future__ import annotations

from calendar import monthrange
from datetime import datetime, timedelta, timezone

from ..datatypes import DataType, TypeSpec
from ..errors import BinderError, TypeMismatchError
from ..sql.timeutil import parse_time_literal

_INT_TYPE = TypeSpec(DataType.BIGINT)
_FLOAT_TYPE = TypeSpec(DataType.FLOAT)
_TEXT_TYPE = TypeSpec(DataType.TEXT)

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

_US = 1
_MS = 1_000 * _US
_SEC = 1_000_000 * _US
_MIN = 60 * _SEC
_HOUR = 60 * _MIN
_DAY = 24 * _HOUR

_FIXED_UNITS: dict[str, int] = {
    "microsecond": _US,
    "microseconds": _US,
    "us": _US,
    "millisecond": _MS,
    "milliseconds": _MS,
    "ms": _MS,
    "second": _SEC,
    "seconds": _SEC,
    "sec": _SEC,
    "minute": _MIN,
    "minutes": _MIN,
    "min": _MIN,
    "hour": _HOUR,
    "hours": _HOUR,
    "hr": _HOUR,
    "day": _DAY,
    "days": _DAY,
    "week": 7 * _DAY,
    "weeks": 7 * _DAY,
}

_CALENDAR_UNITS: dict[str, int] = {
    "month": 1,
    "months": 1,
    "quarter": 3,
    "quarters": 3,
    "year": 12,
    "years": 12,
    "decade": 120,
    "decades": 120,
    "century": 1200,
    "centuries": 1200,
    "millennium": 12000,
    "millennia": 12000,
}

_EXTRACT_FIELDS = frozenset({
    "year", "month", "day", "hour", "minute", "second",
    "millisecond", "microsecond", "nanosecond", "epoch",
    "dow", "dayofweek", "isodow", "week", "isoweek", "weekofyear",
    "quarter", "decade", "century", "millennium",
})


def _unit_name(value, fname: str) -> str:
    if not isinstance(value, str):
        raise TypeMismatchError(f"{fname} 的单位必须是字符串")
    unit = value.strip().lower()
    if not unit:
        raise TypeMismatchError(f"{fname} 的单位不能为空")
    return unit


def _to_micros(value, fname: str) -> int:
    if isinstance(value, bool):
        raise TypeMismatchError(f"{fname} 需要微秒时间戳或 ISO-8601 字符串")
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, str):
        try:
            return parse_time_literal(value, context=fname)
        except BinderError as exc:
            raise TypeMismatchError(
                f"{fname} 的时间参数无法解析", detail=str(exc)
            ) from exc
    raise TypeMismatchError(f"{fname} 需要微秒时间戳或 ISO-8601 字符串")


def _from_micros(us: int) -> datetime:
    return _EPOCH + timedelta(microseconds=us)


def _to_micros_from_dt(dt: datetime) -> int:
    delta = dt.astimezone(timezone.utc) - _EPOCH
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def _safe(call, fname: str):
    """把 Python datetime 越界异常转成 SQL 类型错误，而非裸 ValueError/OverflowError。"""
    try:
        return call()
    except (ValueError, OverflowError) as exc:
        raise TypeMismatchError(
            f"{fname} 的时间参数超出可表示范围", detail=str(exc)
        ) from exc


def _trunc(unit: str, us: int) -> int:
    if unit in ("week", "weeks"):
        dt = _from_micros(us)
        start = dt.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(
            days=dt.weekday()
        )
        return _to_micros_from_dt(start)
    if unit in _FIXED_UNITS:
        step = _FIXED_UNITS[unit]
        return (us // step) * step
    if unit not in _CALENDAR_UNITS:
        raise TypeMismatchError(
            f"DATE_TRUNC 不支持单位 {unit!r}",
            hint="支持 microsecond/millisecond/second/minute/hour/day/week/"
            "month/quarter/year/decade/century/millennium",
        )
    dt = _from_micros(us)
    if unit in ("month", "months"):
        new = dt.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    elif unit in ("quarter", "quarters"):
        month = ((dt.month - 1) // 3) * 3 + 1
        new = dt.replace(month=month, day=1, hour=0, minute=0, second=0, microsecond=0)
    elif unit in ("year", "years"):
        new = dt.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
    elif unit in ("decade", "decades"):
        new = dt.replace(year=(dt.year // 10) * 10, month=1, day=1,
                         hour=0, minute=0, second=0, microsecond=0)
    elif unit in ("century", "centuries"):
        # Stratum 约定：世纪从第 01 年起（2001..2100 → 2001）
        new = dt.replace(year=((dt.year - 1) // 100) * 100 + 1, month=1, day=1,
                         hour=0, minute=0, second=0, microsecond=0)
    else:  # millennium
        new = dt.replace(year=((dt.year - 1) // 1000) * 1000 + 1, month=1, day=1,
                         hour=0, minute=0, second=0, microsecond=0)
    return _to_micros_from_dt(new)


def _add_months(us: int, months: int) -> int:
    dt = _from_micros(us)
    total = dt.year * 12 + (dt.month - 1) + months
    year, month_idx = divmod(total, 12)
    month = month_idx + 1
    day = min(dt.day, monthrange(year, month)[1])
    return _to_micros_from_dt(
        dt.replace(year=year, month=month, day=day)
    )


def _extract(field: str, us: int) -> int:
    dt = _from_micros(us)
    if field == "epoch":
        return us // _SEC
    if field == "millisecond":
        return (us // _MS) % 1000
    if field == "microsecond":
        return us % _SEC
    if field == "nanosecond":
        return (us % _SEC) * 1000
    if field in ("dow", "dayofweek"):
        return (dt.weekday() + 1) % 7  # PG/DuckDB: Sunday = 0
    if field == "isodow":
        return dt.isoweekday()  # ISO: Monday = 1
    if field in ("week", "isoweek", "weekofyear"):
        return dt.isocalendar()[1]
    if field == "quarter":
        return (dt.month - 1) // 3 + 1
    if field == "decade":
        return dt.year // 10
    if field == "century":
        return (dt.year - 1) // 100 + 1
    if field == "millennium":
        return (dt.year - 1) // 1000 + 1
    return getattr(dt, field)


def _date_trunc(args):
    if len(args) != 2:
        raise TypeMismatchError("DATE_TRUNC 需要 2 个参数 (unit, timestamp)")
    (unit_fn, _), (ts_fn, _) = args

    def _call(ctx):
        unit = unit_fn(ctx)
        ts = ts_fn(ctx)
        if unit is None or ts is None:
            return None
        u = _unit_name(unit, "DATE_TRUNC")
        us = _to_micros(ts, "DATE_TRUNC")
        return _safe(lambda: _trunc(u, us), "DATE_TRUNC")

    return _call, _INT_TYPE


def _extract_fn(args):
    if len(args) != 2:
        raise TypeMismatchError("EXTRACT 需要 2 个参数 (field, timestamp)")
    (field_fn, _), (ts_fn, _) = args

    def _call(ctx):
        field = field_fn(ctx)
        ts = ts_fn(ctx)
        if field is None or ts is None:
            return None
        name = _unit_name(field, "EXTRACT")
        if name not in _EXTRACT_FIELDS:
            raise TypeMismatchError(
                f"EXTRACT 不支持字段 {name!r}",
                hint="支持 year/month/day/hour/minute/second/millisecond/microsecond/"
                "dow/isodow/week/quarter/decade/century/millennium/epoch",
            )
        us = _to_micros(ts, "EXTRACT")
        return _safe(lambda: _extract(name, us), "EXTRACT")

    return _call, _INT_TYPE


def _date_add(args):
    if len(args) != 3:
        raise TypeMismatchError("DATE_ADD 需要 3 个参数 (unit, interval, timestamp)")
    (unit_fn, _), (n_fn, _), (ts_fn, _) = args

    def _call(ctx):
        unit = unit_fn(ctx)
        n = n_fn(ctx)
        ts = ts_fn(ctx)
        if unit is None or n is None or ts is None:
            return None
        name = _unit_name(unit, "DATE_ADD")
        us = _to_micros(ts, "DATE_ADD")
        if isinstance(n, bool) or not isinstance(n, (int, float)):
            raise TypeMismatchError("DATE_ADD 的增量必须是数值")
        if name in _FIXED_UNITS:
            return us + int(n) * _FIXED_UNITS[name]
        if name in _CALENDAR_UNITS:
            months = int(n) * _CALENDAR_UNITS[name]
            return _safe(lambda: _add_months(us, months), "DATE_ADD")
        raise TypeMismatchError(
            f"DATE_ADD 不支持单位 {name!r}",
            hint="支持 microsecond/millisecond/second/minute/hour/day/week/"
            "month/quarter/year/decade/century/millennium",
        )

    return _call, _INT_TYPE


def _date_diff(args):
    if len(args) != 3:
        raise TypeMismatchError("DATE_DIFF 需要 3 个参数 (unit, timestamp1, timestamp2)")
    (unit_fn, _), (a_fn, _), (b_fn, _) = args

    def _call(ctx):
        unit = unit_fn(ctx)
        a = a_fn(ctx)
        b = b_fn(ctx)
        if unit is None or a is None or b is None:
            return None
        name = _unit_name(unit, "DATE_DIFF")
        us_a = _to_micros(a, "DATE_DIFF")
        us_b = _to_micros(b, "DATE_DIFF")
        if name in _FIXED_UNITS:
            return (us_a - us_b) / _FIXED_UNITS[name]
        if name in _CALENDAR_UNITS:
            dt_a = _safe(lambda: _from_micros(us_a), "DATE_DIFF")
            dt_b = _safe(lambda: _from_micros(us_b), "DATE_DIFF")
            months = (dt_a.year - dt_b.year) * 12 + (dt_a.month - dt_b.month)
            if (dt_a.day, dt_a.hour, dt_a.minute, dt_a.second, dt_a.microsecond) < (
                dt_b.day, dt_b.hour, dt_b.minute, dt_b.second, dt_b.microsecond
            ):
                months -= 1
            return months // _CALENDAR_UNITS[name]
        raise TypeMismatchError(
            f"DATE_DIFF 不支持单位 {name!r}",
            hint="支持 microsecond/millisecond/second/minute/hour/day/week/"
            "month/quarter/year/decade/century/millennium",
        )

    # 固定单位返回浮点（可表示不足一整单位的部分），日历单位也以浮点承载整数值
    return _call, _FLOAT_TYPE


DATE_FUNCTIONS = {
    "DATE_TRUNC": _date_trunc,
    "EXTRACT": _extract_fn,
    "DATE_ADD": _date_add,
    "DATE_DIFF": _date_diff,
}
