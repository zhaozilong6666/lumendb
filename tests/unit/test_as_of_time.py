"""``AS OF SYSTEM TIME '<时间>'``：把墙钟时间映射到提交点。

时间语义容易做错的地方有三个，这三个都有用例钉住：

1. 目标时刻落在两次提交之间时必须读**目标时刻及以前**的最后一次提交，
   不能读“最近的一次提交”。
2. 同一查询里的多张表必须在**同一个 LSN** 上读——时间字面量在绑定阶段
   解析一次，而不是每张表各解析一次。
3. 重启（checkpoint 之后 WAL 已裁剪）后仍要能按时间回溯，靠的是持久
   提交账本 v2 里的提交时刻；v1 账本没有时间戳时必须明确报错。
"""

from __future__ import annotations

import struct
import time
from datetime import datetime, timedelta, timezone

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError, SQLSyntaxError
from lumendb.storage.commit_ledger import CommitLedger, format_commit_time
from lumendb.sql.parser import parse_sql


def _utc(stamp_us: int) -> str:
    return format_commit_time(stamp_us)


def _timeline(db: Database) -> list[tuple[int, int, int]]:
    return db.commit_timeline()


def test_as_of_time_reads_last_commit_at_or_before_target(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute("INSERT INTO t VALUES (1, 'old')")
        insert_time = _timeline(db)[-1][2]
        time.sleep(0.001)

        db.execute("UPDATE t SET v = 'new' WHERE id = 1")

        # 目标时间正好是插入提交：读到插入后的状态。
        assert db.execute(
            f"SELECT * FROM t AS OF SYSTEM TIME '{_utc(insert_time)}'"
        )[0].rows == [(1, "old")]

        # 目标时间在两次提交之间（插入之后、更新之前）：仍然只能看到插入。
        between = _utc(insert_time + 1)
        assert db.execute(
            f"SELECT * FROM t AS OF SYSTEM TIME '{between}'"
        )[0].rows == [(1, "old")]

        # 晚于最后一次提交：读到最新状态。
        later = _utc(db.commit_timeline()[-1][2] + 1_000_000)
        assert db.execute(
            f"SELECT * FROM t AS OF SYSTEM TIME '{later}'"
        )[0].rows == [(1, "new")]
    finally:
        db.close()


def test_as_of_time_same_target_for_every_table_in_join(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute("CREATE TABLE u (id INT PRIMARY KEY, v TEXT)")
        db.execute("INSERT INTO t VALUES (1, 't-old')")
        db.execute("INSERT INTO u VALUES (1, 'u-old')")
        old = _timeline(db)[-1][2]
        time.sleep(0.001)
        db.execute("UPDATE t SET v = 't-new' WHERE id = 1")
        time.sleep(0.001)
        db.execute("UPDATE u SET v = 'u-new' WHERE id = 1")
        new = _timeline(db)[-1][2]

        # 同一时间点：两张表都必须停在旧版本，不能一张新一张旧。
        assert db.execute(
            f"SELECT t.v, u.v FROM t AS OF SYSTEM TIME '{_utc(old + 1)}' "
            f"JOIN u AS OF SYSTEM TIME '{_utc(old + 1)}' ON t.id = u.id"
        )[0].rows == [("t-old", "u-old")]
        assert db.execute(
            f"SELECT t.v, u.v FROM t AS OF SYSTEM TIME '{_utc(new + 1)}' "
            f"JOIN u AS OF SYSTEM TIME '{_utc(new + 1)}' ON t.id = u.id"
        )[0].rows == [("t-new", "u-new")]

        # 两个时间落在不同提交之间时，绑定阶段解析出的 LSN 必须一致；
        # 不一致时沿用已有的“目标点不一致”报错。
        with pytest.raises(BinderError, match="目标点不一致"):
            db.execute(
                f"SELECT t.v, u.v FROM t AS OF SYSTEM TIME '{_utc(old + 1)}' "
                f"JOIN u AS OF SYSTEM TIME '{_utc(new + 1)}' ON t.id = u.id"
            )
    finally:
        db.close()


def test_as_of_time_survives_reopen_with_persistent_ledger(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute("INSERT INTO t VALUES (1, 'old')")
        old_time = _timeline(db)[-1][2]
    finally:
        db.close()

    db = Database(tmp_path)
    try:
        # 重开时 recover() 会 checkpoint 并重写账本；提交时刻必须跟着活下来。
        db.execute("UPDATE t SET v = 'new' WHERE id = 1")
        assert db.execute(
            f"SELECT * FROM t AS OF SYSTEM TIME '{_utc(old_time)}'"
        )[0].rows == [(1, "old")]
        db.checkpoint()
        assert db.execute(
            f"SELECT * FROM t AS OF SYSTEM TIME '{_utc(old_time)}'"
        )[0].rows == [(1, "old")]
    finally:
        db.close()


def test_as_of_time_rejects_targets_outside_ledger_window(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY)")
        db.execute("INSERT INTO t VALUES (1)")
        earliest = _timeline(db)[0][2]
        too_early = _utc(earliest - 1_000_000)
        with pytest.raises(BinderError, match="早于提交账本能回溯的最早时刻"):
            db.execute(f"SELECT * FROM t AS OF SYSTEM TIME '{too_early}'")
        with pytest.raises(BinderError, match="无法解析"):
            db.execute("SELECT * FROM t AS OF SYSTEM TIME 'not-a-time'")
        with pytest.raises(BinderError, match="不能为空"):
            db.execute("SELECT * FROM t AS OF SYSTEM TIME ''")
    finally:
        db.close()


def test_as_of_time_accepts_iso8601_with_zone_offsets(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute("INSERT INTO t VALUES (1, 'old')")
        stamp = _timeline(db)[-1][2]
        moment = datetime.fromtimestamp(stamp / 1_000_000, tz=timezone.utc)

        # 同一时刻的三种写法都必须解析到同一个提交点。
        for text in (
            moment.isoformat(),
            moment.astimezone(timezone(timedelta(hours=8))).isoformat(),
            (moment + timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S"),
        ):
            assert db.execute(
                f"SELECT * FROM t AS OF SYSTEM TIME '{text}'"
            )[0].rows == [(1, "old")], text
    finally:
        db.close()


def test_as_of_time_reports_ledger_without_timestamps(tmp_path):
    """没有任何提交时刻时必须明确报错，不能把时间当成 LSN。"""
    path = tmp_path / "commit.ledger"
    body = struct.pack("<8sHQ", b"LUMENCGL", 1, 1) + struct.pack("<QQ", 1, 100)
    path.write_bytes(body)
    ledger = CommitLedger(path)
    assert ledger.entries() == [(1, 100)]
    # v1 条目没有提交时刻：按 0 读出来，表示“不知道”，不是 1970 年。
    assert ledger.stamped_entries() == [(1, 100, 0)]
    db = Database(tmp_path)
    try:
        # 空账本 + 未产生任何提交：时间无从映射。
        assert db.commit_timeline() == []
        with pytest.raises(BinderError, match="没有提交时间"):
            db.execute("SELECT * FROM t AS OF SYSTEM TIME '2026-12-08 00:00:00'")
    finally:
        db.close()


def test_commit_ledger_v2_round_trips_timestamps(tmp_path):
    path = tmp_path / "commit.ledger"
    ledger = CommitLedger(path)
    ledger.write([(1, 10, 111_000), (2, 20, 222_000), (3, 30)])
    reopened = CommitLedger(path)
    assert reopened.stamped_entries() == [
        (1, 10, 111_000),
        (2, 20, 222_000),
        (3, 30, 0),
    ]
    # 同 xid 的重复条目取更大的 LSN，时间也取非零的那个。
    ledger.write([(1, 10, 0), (1, 11, 0), (2, 20, 0)])
    assert ledger.stamped_entries()[0][2] == 111_000


def test_show_commit_log_exposes_time_usable_by_as_of(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute("INSERT INTO t VALUES (1, 'old')")
        db.execute("UPDATE t SET v = 'new' WHERE id = 1")
        rows = db.execute_one("SHOW COMMIT LOG").rows
        assert all(isinstance(row[2], str) for row in rows)
        old_time = rows[-2][2]
        assert old_time.endswith("Z")
        # SHOW 出来的时间可以直接喂回 AS OF。
        assert db.execute(
            f"SELECT * FROM t AS OF SYSTEM TIME '{old_time}'"
        )[0].rows == [(1, "old")]
    finally:
        db.close()


def test_parse_as_of_time_keeps_literal_verbatim():
    query = parse_sql(
        "SELECT * FROM t AS OF SYSTEM TIME '2026-12-08T10:00:00+08:00'"
    )[0]
    ref = query.select.from_[0]
    assert ref.as_of_time == "2026-12-08T10:00:00+08:00"


def test_commit_time_stays_strictly_increasing_when_clock_rolls_back(tmp_path, monkeypatch):
    """墙钟回拨（NTP 校正）不能让时间轴乱序，否则按时间查会选错提交。"""
    from lumendb.storage import txn as txn_module

    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY)")
        # 前三个值给三次 INSERT（模拟墙钟回拨）；后面几个给关闭期
        # checkpoint 的账本扫描——它还要取一次"当前时刻"做兜底戳，
        # 供值不够时 StopIteration 把用例本身炸掉。
        times = iter([
            1_000_000_000_000_000,
            900_000_000_000_000,
            950_000_000_000_000,
            960_000_000_000_000,
            970_000_000_000_000,
        ])
        monkeypatch.setattr(txn_module.time, "time_ns", lambda: next(times))
        for value in (1, 2, 3):
            db.execute(f"INSERT INTO t VALUES ({value})")
        stamps = [stamp for _xid, _lsn, stamp in db.commit_timeline()]
        assert stamps == sorted(stamps) and len(set(stamps)) == len(stamps)
    finally:
        db.close()


def test_commit_lsn_at_time_errors_on_unknown_commits_between(tmp_path):
    """目标时刻与可选提交之间有“时间未知”的提交时，必须报错而不是猜。"""
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute("INSERT INTO t VALUES (1, 'old')")
        db.execute("UPDATE t SET v = 'new' WHERE id = 1")
        timeline = db.commit_timeline()
        # 把中间一条的提交时刻抹掉，模拟“v1 条目/副本应用”在时间轴上留洞。
        middle_xid = timeline[1][0]
        db.txns._commit_times.pop(middle_xid)
        target = _utc(timeline[-1][2] - 1)
        with pytest.raises(BinderError, match="缺少提交时刻"):
            db.execute(f"SELECT * FROM t AS OF SYSTEM TIME '{target}'")
        # 目标晚于最新提交时不需要做区间判断，仍按最新提交读。
        latest = _utc(timeline[-1][2] + 1)
        assert db.execute(
            f"SELECT * FROM t AS OF SYSTEM TIME '{latest}'"
        )[0].rows == [(1, "new")]
    finally:
        db.close()


def test_show_history_window_exposes_time_range(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY)")
        db.execute("INSERT INTO t VALUES (1)")
        window = db.execute_one("SHOW HISTORY WINDOW")
        names = [column.name for column in window.columns]
        assert names[-2:] == ["earliest_commit_time", "latest_commit_time"]
        row = window.rows[0]
        earliest, latest = row[-2], row[-1]
        assert earliest.endswith("Z") and latest.endswith("Z")
        assert earliest <= latest
        # 用窗口给出的时间直接查，必须落在窗口内、能解析成 LSN。
        assert db.execute(
            f"SELECT COUNT(*) FROM t AS OF SYSTEM TIME '{latest}'"
        )[0].rows == [(1,)]
    finally:
        db.close()


def test_for_system_time_as_of_is_the_same_temporal_read(tmp_path):
    """SQL:2011 的 ``FOR SYSTEM_TIME AS OF`` 与 ``AS OF SYSTEM TIME`` 等价。"""
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute("INSERT INTO t VALUES (1, 'old')")
        old = _utc(_timeline(db)[-1][2])
        db.execute("UPDATE t SET v = 'new' WHERE id = 1")
        assert db.execute(
            f"SELECT * FROM t FOR SYSTEM_TIME AS OF '{old}'"
        )[0].rows == [(1, "old")]
        assert db.execute(
            f"SELECT * FROM t FOR SYSTEM_TIME AS OF LSN {db.txns.commit_log()[1][1]}"
        )[0].rows == [(1, "old")]
    finally:
        db.close()


def test_vacuum_retain_time_keeps_history_reachable(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute("INSERT INTO t VALUES (1, 'old')")
        old_lsn = db.txns.commit_log()[-1][1]
        old_time = _utc(_timeline(db)[-1][2])
        db.execute("UPDATE t SET v = 'new' WHERE id = 1")

        result = db.execute(f"VACUUM RETAIN TIME '{old_time}'")[0]
        assert "retain LSN" in result.tag
        # 时间解析成 LSN 后和 RETAIN LSN 走同一条路径：旧版本仍然可读。
        assert db.execute(
            f"SELECT * FROM t AS OF SYSTEM TIME LSN {old_lsn}"
        )[0].rows == [(1, "old")]
        assert db.execute("SELECT * FROM t")[0].rows == [(1, "new")]
    finally:
        db.close()


def test_vacuum_retain_time_rejects_bad_combinations(tmp_path):
    db = Database(tmp_path)
    try:
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        db.execute("INSERT INTO t VALUES (1, 'old')")
        stamp = _utc(_timeline(db)[-1][2])
        # FULL 会重排每行只剩根元组，和“保留历史点”直接冲突。
        with pytest.raises(Exception, match="FULL.*RETAIN|RETAIN.*FULL"):
            db.execute(f"VACUUM FULL RETAIN TIME '{stamp}'")
        with pytest.raises(BinderError, match="无法解析"):
            db.execute("VACUUM RETAIN TIME 'not-a-time'")
        with pytest.raises(SQLSyntaxError, match="期望时间字面量"):
            db.execute("VACUUM RETAIN TIME 42")
    finally:
        db.close()


def test_explain_shows_resolved_commit_time(tmp_path):
    """``EXPLAIN`` 要把“用户写的时刻”和“解析到的 LSN”一起显示。

    按时间回溯最容易踩的坑是：写的时刻其实落到了上一版，用户却以为看到了
    新版。EXPLAIN 把解析结果摆出来，一眼就能核对。
    """
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        db.execute_one("INSERT INTO t VALUES (1), (2)")
        stamp = db.commit_timeline()[-1][2]
        when = format_commit_time(stamp)
        plan = db.execute_one(
            f"EXPLAIN SELECT * FROM t AS OF SYSTEM TIME '{when}' WHERE id = 1"
        ).rows
        text = "\n".join(row[0] for row in plan)
        assert when in text
        assert "LSN" in text
        # 只写 LSN 时不出现时刻标注，保持输出简短
        lsn = db.commit_timeline()[-1][1]
        plan = db.execute_one(
            f"EXPLAIN SELECT * FROM t AS OF SYSTEM TIME LSN {lsn}"
        ).rows
        assert all("->" not in row[0] for row in plan)
    finally:
        db.close()


def test_show_commit_log_between_times(tmp_path):
    """`SHOW COMMIT LOG BETWEEN` 按提交时刻筛，两端都含；LIMIT 在筛完之后截。"""
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        db.execute_one("INSERT INTO t VALUES (1)")
        first = db.commit_timeline()[-1][2]
        db.execute_one("INSERT INTO t VALUES (2)")
        second = db.commit_timeline()[-1][2]
        db.execute_one("INSERT INTO t VALUES (3)")

        full = db.execute_one("SHOW COMMIT LOG").rows
        assert len(full) >= 3
        got = db.execute_one(
            "SHOW COMMIT LOG BETWEEN "
            f"'{format_commit_time(first)}' AND '{format_commit_time(second)}'"
        ).rows
        assert [row[1] for row in got] == [row[1] for row in full[1:3]]
        one = db.execute_one(
            "SHOW COMMIT LOG BETWEEN "
            f"'{format_commit_time(first)}' AND '{format_commit_time(second)}' LIMIT 1"
        ).rows
        assert one == got[-1:]
    finally:
        db.close()


def test_show_commit_log_between_rejects_reversed_bounds(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        db.execute_one("INSERT INTO t VALUES (1)")
        earlier = db.commit_timeline()[-2][2]
        later = db.commit_timeline()[-1][2]
        with pytest.raises(BinderError):
            db.execute_one(
                "SHOW COMMIT LOG BETWEEN "
                f"'{format_commit_time(later)}' AND '{format_commit_time(earlier)}'"
            )
    finally:
        db.close()


def test_show_commit_log_between_syntax(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        db.execute_one("INSERT INTO t VALUES (1)")
        stamp = format_commit_time(db.commit_timeline()[-1][2])
        for sql in (
            "SHOW COMMIT LOG BETWEEN 1 AND 2",
            f"SHOW COMMIT LOG BETWEEN '{stamp}'",
        ):
            with pytest.raises(SQLSyntaxError):
                db.execute_one(sql)
    finally:
        db.close()
