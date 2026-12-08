"""自动历史保留（``history_retention_us``）：VACUUM 不再一律推进到最新。

保留策略的判据是**区间**，不是单点：截止点之后创建的版本，即使当时还不可见，
在 ``[截止点, 现在]`` 这段窗口里也会被某个目标点读到。只保护“截止点那一刻
可见”的版本会漏掉“截止点之后插入、之后又删除”的行——那正是最常见的
“误删历史”场景。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError
from lumendb.storage.commit_ledger import format_commit_time


HOUR_US = 3_600_000_000


def test_vacuum_keeps_history_inside_the_retention_window(tmp_path):
    db = Database(tmp_path / "db", history_retention_us=HOUR_US)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute_one("INSERT INTO t VALUES (1, 'a')")
        at_insert = db.commit_timeline()[-1][2]
        db.execute_one("UPDATE t SET v = 'b' WHERE id = 1")
        at_update = db.commit_timeline()[-1][2]
        db.execute_one("DELETE FROM t WHERE id = 1")

        db.execute_one("VACUUM t")
        floor = db.execute_one("SHOW HISTORY WINDOW").rows[0][1]
        assert floor <= at_insert
        assert db.execute_one(
            f"SELECT v FROM t AS OF SYSTEM TIME '{format_commit_time(at_insert)}'"
        ).rows == [("a",)]
        assert db.execute_one(
            f"SELECT v FROM t AS OF SYSTEM TIME '{format_commit_time(at_update)}'"
        ).rows == [("b",)]
    finally:
        db.close()


def test_retention_zero_keeps_the_old_behaviour(tmp_path):
    """不配置保留时，VACUUM 照旧推进到最新：旧目标点明确拒绝，不是假历史。"""
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute_one("INSERT INTO t VALUES (1, 'a')")
        at_insert = db.commit_timeline()[-1][2]
        db.execute_one("DELETE FROM t WHERE id = 1")
        db.execute_one("VACUUM t")
        with pytest.raises(BinderError):
            db.execute_one(
                f"SELECT v FROM t AS OF SYSTEM TIME '{format_commit_time(at_insert)}'"
            )
    finally:
        db.close()


def test_retention_older_than_the_ledger_keeps_everything(tmp_path):
    """保留时长比账本还长（例如刚建的库配 30 天）：下界不该前移。"""
    db = Database(tmp_path / "db", history_retention_us=30 * 24 * HOUR_US)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute_one("INSERT INTO t VALUES (1, 'a')")
        at_insert = db.commit_timeline()[-1][2]
        before = db.execute_one("SHOW HISTORY WINDOW").rows[0][1]
        db.execute_one("DELETE FROM t WHERE id = 1")
        db.execute_one("VACUUM t")
        after = db.execute_one("SHOW HISTORY WINDOW").rows[0][1]
        assert after == before
        assert db.execute_one(
            f"SELECT v FROM t AS OF SYSTEM TIME '{format_commit_time(at_insert)}'"
        ).rows == [("a",)]
    finally:
        db.close()


def test_vacuum_full_is_not_blocked_by_the_policy(tmp_path):
    """FULL 是显式“只留根元组”，保留策略让位，而不是让 FULL 永久失败。"""
    db = Database(tmp_path / "db", history_retention_us=HOUR_US)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute_one("INSERT INTO t VALUES (1, 'a')")
        db.execute_one("UPDATE t SET v = 'b' WHERE id = 1")
        db.execute_one("VACUUM FULL t")
        assert db.execute_one("SELECT v FROM t").rows == [("b",)]
    finally:
        db.close()


def test_cli_duration_parser():
    from lumendb.cli import _parse_duration

    assert _parse_duration("90s") == 90
    assert _parse_duration("30m") == 1800
    assert _parse_duration("24h") == 86400
    assert _parse_duration("7d") == 7 * 86400
    assert _parse_duration("120") == 120
    with pytest.raises(ValueError):
        _parse_duration("1h30m")
    with pytest.raises(ValueError):
        _parse_duration("0h")


def test_vacuum_retain_interval_keeps_the_window(tmp_path):
    """SQL 入口：``VACUUM t RETAIN INTERVAL '1 hour'`` 等价于一次性的库级保留。"""
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute_one("INSERT INTO t VALUES (1, 'a')")
        at_insert = db.commit_timeline()[-1][2]
        db.execute_one("UPDATE t SET v = 'b' WHERE id = 1")
        at_update = db.commit_timeline()[-1][2]
        db.execute_one("DELETE FROM t WHERE id = 1")
        db.execute_one("VACUUM t RETAIN INTERVAL '1 hour'")
        floor = db.execute_one("SHOW HISTORY WINDOW").rows[0][1]
        assert floor <= at_insert
        assert db.execute_one(
            f"SELECT v FROM t AS OF SYSTEM TIME '{format_commit_time(at_insert)}'"
        ).rows == [("a",)]
        assert db.execute_one(
            f"SELECT v FROM t AS OF SYSTEM TIME '{format_commit_time(at_update)}'"
        ).rows == [("b",)]
    finally:
        db.close()


def test_vacuum_retain_interval_parses_units_and_rejects_garbage(tmp_path):
    from lumendb.errors import SQLSyntaxError

    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        db.execute_one("INSERT INTO t VALUES (1)")
        db.execute_one("VACUUM t RETAIN INTERVAL '30 minutes'")
        for bad in ("'1h30m'", "'-1h'", "'soon'"):
            with pytest.raises(SQLSyntaxError):
                db.execute_one(f"VACUUM t RETAIN INTERVAL {bad}")
    finally:
        db.close()


def test_vacuum_retain_interval_with_full_is_rejected(tmp_path):
    from lumendb.errors import NotSupportedError

    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        db.execute_one("INSERT INTO t VALUES (1)")
        with pytest.raises(NotSupportedError):
            db.execute_one("VACUUM FULL t RETAIN INTERVAL '1 hour'")
    finally:
        db.close()
