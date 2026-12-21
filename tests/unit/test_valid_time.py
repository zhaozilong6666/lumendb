"""``FOR VALID_TIME AS OF``：行级有效时间（bitemporal 的有效时间轴）。

有效时间是一组普通谓词（``valid_from <= t AND valid_to > t``，左闭右开），
与事务时间 ``AS OF SYSTEM TIME``（走版本链）正交。这一组用例钉住：

1. 半开区间语义：``valid_from`` 含、``valid_to`` 不含；
2. 有效时间谓词与 WHERE / JOIN / 别名叠加时列限定正确；
3. 与 SYSTEM TIME 双轴叠加时两个子句都生效；
4. 时间字面量解析规则（UTC、Z、带时区、小数秒）与错误路径；
5. 缺列、非字面量目标等错误明确报错，不静默。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError, NotSupportedError
from lumendb.sql.parser import parse_sql


def _ts(us: int) -> str:
    """微秒时间戳 -> UTC ISO-8601 字面量（与 format_commit_time 同格式）。"""
    from datetime import datetime, timezone

    return (
        datetime.fromtimestamp(us / 1_000_000, tz=timezone.utc)
        .isoformat(sep=" ", timespec="microseconds")
        .replace("+00:00", "Z")
    )


def _setup(tmp_path):
    db = Database(tmp_path)
    db.execute(
        "CREATE TABLE t (id INT PRIMARY KEY, v TEXT, "
        "valid_from BIGINT, valid_to BIGINT)"
    )
    # 区间 [1000000, 2000000) 与 [1500000, 3000000)
    db.execute("INSERT INTO t VALUES (1, 'a', 1000000, 2000000)")
    db.execute("INSERT INTO t VALUES (2, 'b', 1500000, 3000000)")
    return db


def test_valid_time_half_open_interval(tmp_path):
    db = _setup(tmp_path)
    try:
        # 1.2s：只落在第一行区间。
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01.2'"
        )[0].rows == [(1,)]
        # 1.8s：两行都有效（重叠区间）。
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01.8'"
        )[0].rows == [(1,), (2,)]
        # 2.0s 正好是第一行 valid_to：左闭右开，第一行不再有效。
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:02'"
        )[0].rows == [(2,)]
        # 1.0s 正好是第一行 valid_from：含下界。
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01'"
        )[0].rows == [(1,)]
        # 区间外：0。
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:00.5'"
        )[0].rows == []
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:03'"
        )[0].rows == []
    finally:
        db.close()


def test_valid_time_parsed_into_ast(tmp_path):
    stmt = parse_sql("SELECT * FROM t FOR VALID_TIME AS OF '2026-01-01'")[0]
    assert stmt.select.from_[0].valid_time_as_of == "2026-01-01"
    assert stmt.select.from_[0].as_of_time is None


def test_valid_time_with_where(tmp_path):
    db = _setup(tmp_path)
    try:
        # 有效时间先筛掉 id=1，再与 WHERE id=1 取交集 -> 空。
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01.2' "
            "WHERE id = 1"
        )[0].rows == [(1,)]
        # id=2 在 1.2s 无效 -> 空。
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01.2' "
            "WHERE id = 2"
        )[0].rows == []
        # 1.8s 两行都有效，WHERE 正常收窄。
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01.8' "
            "WHERE id = 2"
        )[0].rows == [(2,)]
    finally:
        db.close()


def test_valid_time_with_alias(tmp_path):
    db = _setup(tmp_path)
    try:
        assert db.execute(
            "SELECT x.id FROM t AS x FOR VALID_TIME AS OF '1970-01-01 00:00:01.8'"
        )[0].rows == [(1,), (2,)]
        # 后置别名同样支持。
        assert db.execute(
            "SELECT y.id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01.2' AS y"
        )[0].rows == [(1,)]
    finally:
        db.close()


def test_valid_time_join(tmp_path):
    db = _setup(tmp_path)
    try:
        db.execute(
            "CREATE TABLE u (id INT PRIMARY KEY, w TEXT, "
            "valid_from BIGINT, valid_to BIGINT)"
        )
        # u 的有效区间只覆盖 1.8s 之后。
        db.execute("INSERT INTO u VALUES (1, 'x', 1700000, 3000000)")
        db.execute("INSERT INTO u VALUES (2, 'y', 1000000, 1600000)")
        # 1.2s：t 两行里 id=1 有效，u 里只有 id=2 有效 -> 无交集。
        assert db.execute(
            "SELECT t.id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01.2' "
            "JOIN u FOR VALID_TIME AS OF '1970-01-01 00:00:01.2' ON t.id = u.id"
        )[0].rows == []
        # 1.8s：t 两行有效，u 只有 id=1 有效 -> 交集 id=1。
        assert db.execute(
            "SELECT t.id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01.8' "
            "JOIN u FOR VALID_TIME AS OF '1970-01-01 00:00:01.8' ON t.id = u.id"
        )[0].rows == [(1,)]
    finally:
        db.close()


def test_valid_time_dual_axis_with_system_time(tmp_path):
    db = _setup(tmp_path)
    try:
        # 两种语序都支持，且两个轴都生效。
        for sql in (
            "SELECT id FROM t FOR SYSTEM_TIME AS OF '2030-01-01' "
            "FOR VALID_TIME AS OF '1970-01-01 00:00:01.2'",
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01.2' "
            "FOR SYSTEM_TIME AS OF '2030-01-01'",
            "SELECT id FROM t AS OF SYSTEM TIME '2030-01-01' "
            "FOR VALID_TIME AS OF '1970-01-01 00:00:01.2'",
        ):
            assert db.execute(sql)[0].rows == [(1,)], sql
    finally:
        db.close()


def test_valid_time_literal_formats(tmp_path):
    db = _setup(tmp_path)
    try:
        # Z 后缀、带时区偏移、纯日期，都按同一绝对时刻解释。
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01T00:00:01.2Z'"
        )[0].rows == [(1,)]
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 08:00:01.2+08:00'"
        )[0].rows == [(1,)]
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01'"
        )[0].rows == []
    finally:
        db.close()


def test_valid_time_rejects_non_string_target():
    with pytest.raises(NotSupportedError, match="只支持时间字面量"):
        parse_sql("SELECT * FROM t FOR VALID_TIME AS OF LSN 5")


def test_valid_time_rejects_bad_time_literal(tmp_path):
    db = _setup(tmp_path)
    try:
        with pytest.raises(BinderError, match="无法解析"):
            db.execute("SELECT * FROM t FOR VALID_TIME AS OF 'not-a-time'")
    finally:
        db.close()


def test_valid_time_requires_columns(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute("INSERT INTO t VALUES (1, 'a')")
        with pytest.raises(BinderError):
            db.execute("SELECT * FROM t FOR VALID_TIME AS OF '2026-01-01'")
    finally:
        db.close()


def test_valid_time_survives_reopen(tmp_path):
    db = _setup(tmp_path)
    db.close()
    db = Database(tmp_path)
    try:
        # 有效时间是行上的普通列，重启后数据还在、谓词照常生效。
        assert db.execute(
            "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01.8'"
        )[0].rows == [(1,), (2,)]
    finally:
        db.close()


def test_valid_time_is_plain_predicate_in_write_and_transaction(tmp_path):
    """有效时间是普通行过滤，不是历史读：写语句与事务内都正常生效。"""
    db = _setup(tmp_path)
    try:
        db.execute("CREATE TABLE u (id INT PRIMARY KEY)")
        db.execute(
            "INSERT INTO u SELECT id FROM t "
            "FOR VALID_TIME AS OF '1970-01-01 00:00:01.8'"
        )
        assert db.execute("SELECT id FROM u ORDER BY id")[0].rows == [(1,), (2,)]

        db.execute("BEGIN")
        try:
            assert db.execute(
                "SELECT id FROM t FOR VALID_TIME AS OF '1970-01-01 00:00:01.2'"
            )[0].rows == [(1,)]
        finally:
            db.execute("ROLLBACK")
    finally:
        db.close()
