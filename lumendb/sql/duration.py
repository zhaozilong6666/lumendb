"""时长字面量解析：``'90s'`` / ``'30 minutes'`` / ``'24h'`` / ``'7 days'``。

SQL 的 ``VACUUM ... RETAIN INTERVAL`` 与 CLI 的 ``--retain-history`` 共用这一份
规则。只支持“整数 + 单位”，不做 ``1h30m`` 这类复合解析：写错单位的代价是历史
被提前回收，宁可少支持一种写法。
"""

from __future__ import annotations

_UNITS = {
    "s": 1,
    "sec": 1,
    "secs": 1,
    "second": 1,
    "seconds": 1,
    "m": 60,
    "min": 60,
    "mins": 60,
    "minute": 60,
    "minutes": 60,
    "h": 3600,
    "hr": 3600,
    "hrs": 3600,
    "hour": 3600,
    "hours": 3600,
    "d": 86400,
    "day": 86400,
    "days": 86400,
    "w": 604800,
    "week": 604800,
    "weeks": 604800,
}


class DurationError(ValueError):
    """时长写法不合法；消息直接面向用户。"""


def parse_duration(text: str) -> int:
    """把时长字面量解析成秒；调用方负责给出上下文相关的报错提示。"""
    raw = str(text).strip().lower()
    if not raw:
        raise DurationError("时长不能为空")
    parts = raw.split()
    if len(parts) > 2:
        raise DurationError(
            f"无法解析时长 {text!r}；用 90s / 30 minutes / 24h / 7 days"
        )
    if len(parts) == 1:
        number = parts[0]
        unit = ""
        for suffix in ("seconds", "second", "minutes", "minute", "hours", "hour",
                       "days", "day", "weeks", "week"):
            if number.endswith(suffix) and number[: -len(suffix)].lstrip("-").isdigit():
                with_unit = number[: -len(suffix)]
                amount = int(with_unit)
                scale = _UNITS[suffix]
                if amount <= 0:
                    raise DurationError("时长必须为正数")
                return amount * scale
        for suffix in ("secs", "sec", "mins", "min", "hrs", "hr", "s", "m", "h", "d", "w"):
            if number.endswith(suffix) and number[: -len(suffix)].strip().isdigit():
                amount = int(number[: -len(suffix)])
                if amount <= 0:
                    raise DurationError("时长必须为正数")
                return amount * _UNITS[suffix]
        unit = ""
        if number.isdigit():
            amount = int(number)
            if amount <= 0:
                raise DurationError("时长必须为正数")
            return amount
    else:
        number, unit = parts
    try:
        amount = int(number)
    except ValueError:
        raise DurationError(
            f"无法解析时长 {text!r}；用 90s / 30 minutes / 24h / 7 days"
        ) from None
    if amount <= 0:
        raise DurationError("时长必须为正数")
    scale = _UNITS.get(unit)
    if scale is None:
        raise DurationError(
            f"无法识别的时长单位 {unit!r}；用 s/m/h/d/w 或英文全称"
        )
    return amount * scale
