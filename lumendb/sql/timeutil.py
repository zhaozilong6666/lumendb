"""SQL 时间字面量解析。

``AS OF SYSTEM TIME``（事务时间）与 ``FOR VALID_TIME AS OF``（有效时间）共用
同一套解析规则：不带时区的一律按 UTC，避免同一条 SQL 在不同机器上读到不同时间点。
"""

from __future__ import annotations

from datetime import datetime, timezone

from ..errors import BinderError

#: 时间字面量的统一格式提示。
TIME_FORMAT_HINT = (
    "支持 'YYYY-MM-DD'、'YYYY-MM-DD HH:MM:SS'、带小数秒，或以 Z / +08:00 "
    "结尾的 ISO-8601；不带时区的按 UTC 解释"
)


def parse_time_literal(text: str, *, context: str = "AS OF") -> int:
    """把时间字面量解析成微秒时间戳（与 ``time.time_ns() // 1000`` 同基）。

    ``context`` 只出现在错误文案里；解析规则与结果对两个时间轴完全一致。
    """
    raw = text.strip()
    if not raw:
        raise BinderError(
            f"{context} 的时间字面量不能为空", hint=TIME_FORMAT_HINT
        )
    if raw.endswith(("Z", "z")):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise BinderError(
            f"无法解析 {context} 的时间 {text!r}",
            detail=str(exc),
            hint=TIME_FORMAT_HINT,
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1_000_000)


# Stratum 的 START_OF_TIME / END_OF_TIME 哨兵：有效时间轴用 int64 边界表示
# 无界历史， Allen 区间谓词（< / >）和半开窗相交无需特判。
START_OF_TIME = -(1 << 63)
END_OF_TIME = (1 << 63) - 1


def parse_valid_time_bound(text: str, *, context: str) -> int:
    """有效时间边界：ISO-8601 字面量或 START_OF_TIME / END_OF_TIME 哨兵。"""
    raw = text.strip().upper()
    if raw == "START_OF_TIME":
        return START_OF_TIME
    if raw == "END_OF_TIME":
        return END_OF_TIME
    return parse_time_literal(text, context=context)
