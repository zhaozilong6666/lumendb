"""副本上的 ``AS OF SYSTEM TIME``：可用范围与边界。

副本的历史读依赖两样东西：基准备份里的页（含旧版本）和它自己的提交账本
（只覆盖 bootstrap 之后的提交）。所以：

* **窗口下界 = bootstrap 的 checkpoint**：更早的历史根本不在这个数据文件里；
* 下界附近的行按「水位前已提交」处理（`xmin` 早于 floor 就当作已提交），
  不需要账本里有对应的提交点；
* 下界以下必须**明确报错**，不能静默退化成当前读——那是"看起来查到了，
  其实是错的"。

这组用例是为了钉住这条跨功能边界：副本 + 时间旅行，两个功能单独测都有覆盖，
组合起来的语义却没人验过。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError, NotSupportedError
from lumendb.replication.replica import Replica
from lumendb.storage.commit_ledger import format_commit_time


def _setup(tmp_path):
    primary = Database(tmp_path / "primary")
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    primary.execute_one("INSERT INTO t VALUES (1, 'old')")
    primary.execute_one("INSERT INTO t VALUES (2, 'two')")
    replica = Replica.bootstrap(primary, tmp_path / "replica")
    floor = replica.execute_one("SHOW HISTORY WINDOW").rows[0][0]
    return primary, replica, floor


def test_as_of_needs_a_commit_point_after_bootstrap(tmp_path):
    """刚 bootstrap 完的副本账本是空的：历史读会**明确拒绝**，不是静默返回空。

    这是一个已知限制而不是 bug：窗口下界（基准备份的 checkpoint）是知道的，
    但账本里一条提交都没有，引擎无法确认任何版本的结局，于是拒绝猜。
    等副本应用过至少一条提交之后，`AS OF` 在 ``[floor, latest]`` 内就可用。
    """
    primary, replica, floor = _setup(tmp_path)
    try:
        assert replica.execute_one("SHOW COMMIT LOG").rows == []
        with pytest.raises(NotSupportedError, match="提交账本为空"):
            replica.execute_one(f"SELECT id FROM t AS OF SYSTEM TIME LSN {floor}")
    finally:
        replica.db.close()
        primary.close()


def test_as_of_at_the_window_floor_reads_the_base_image(tmp_path):
    primary, replica, floor = _setup(tmp_path)
    try:
        # 先让副本有一条提交，账本才不是空的（见上一条用例）。
        primary.execute_one("UPDATE t SET v = 'touched' WHERE id = 1")
        replica.apply_from_primary(primary)

        rows = replica.execute_one(
            f"SELECT id, v FROM t AS OF SYSTEM TIME LSN {floor} ORDER BY id"
        ).rows
        # 下界处是基准备份的状态：id=1 还是 old，id=2 还在。
        assert rows == [(1, "old"), (2, "two")]
    finally:
        replica.db.close()
        primary.close()


def test_as_of_below_the_floor_is_a_clear_error(tmp_path):
    """不能静默降级成当前读——那会让"历史查不到"变成"历史是错的"。"""
    primary, replica, floor = _setup(tmp_path)
    try:
        with pytest.raises(BinderError, match="历史窗口"):
            replica.execute_one(
                f"SELECT id FROM t AS OF SYSTEM TIME LSN {floor - 1}"
            )
    finally:
        replica.db.close()
        primary.close()


def test_as_of_after_applying_sees_the_applied_history(tmp_path):
    primary, replica, floor = _setup(tmp_path)
    try:
        primary.execute_one("DELETE FROM t WHERE id = 2")
        replica.apply_from_primary(primary)
        applied_lsn = replica.applied_lsn

        # 提交点之后（等于当前）：删掉的行不在了
        rows = replica.execute_one(
            f"SELECT id FROM t AS OF SYSTEM TIME LSN {applied_lsn} ORDER BY id"
        ).rows
        assert rows == [(1,)]

        # 提交点之前（仍在下界之上）：删掉的行还在
        rows = replica.execute_one(
            f"SELECT id FROM t AS OF SYSTEM TIME LSN {floor} ORDER BY id"
        ).rows
        assert rows == [(1,), (2,)]
    finally:
        replica.db.close()
        primary.close()


def test_replica_learns_commit_time_from_the_commit_record(tmp_path):
    """提交时刻随 COMMIT 记录一起到副本，不是副本自己另记一次。

    副本按主库的提交顺序重放；只有拿到**主库的**时刻，``AS OF ... '<时间>'``
    才会和主库停在同一版。这条用例钉住的是：两边账本里同一 xid 的时间列一致。
    """
    primary, replica, floor = _setup(tmp_path)
    try:
        for i in range(3, 6):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'v{i}')")
        replica.apply_from_primary(primary)

        primary_log = {
            xid: (lsn, stamp) for xid, lsn, stamp in primary.commit_timeline()
        }
        replica_log = {
            xid: (lsn, stamp) for xid, lsn, stamp in replica.db.commit_timeline()
        }
        assert set(replica_log) <= set(primary_log)
        for xid, (lsn, stamp) in replica_log.items():
            assert (primary_log[xid][0], primary_log[xid][1]) == (lsn, stamp)

        # SHOW COMMIT LOG 的时间列也必须是真时刻，不是 'unknown'
        times = [row[-1] for row in replica.execute_one("SHOW COMMIT LOG").rows]
        assert times and all(":" in value for value in times)
    finally:
        replica.db.close()
        primary.close()


def test_as_of_by_commit_time_on_replica_matches_primary(tmp_path):
    primary, replica, floor = _setup(tmp_path)
    try:
        primary.execute_one("INSERT INTO t VALUES (3, 'three')")
        primary.execute_one("DELETE FROM t WHERE id = 2")
        replica.apply_from_primary(primary)

        timeline = replica.db.commit_timeline()
        assert timeline
        for xid, lsn, stamp in timeline:
            when = format_commit_time(stamp)
            expected = primary.execute(
                f"SELECT id FROM t AS OF SYSTEM TIME '{when}' ORDER BY id"
            )[0].rows
            actual = replica.execute_one(
                f"SELECT id FROM t AS OF SYSTEM TIME '{when}' ORDER BY id"
            ).rows
            assert actual == expected, f"xid={xid} when={when}"
    finally:
        replica.db.close()
        primary.close()


def test_replica_commit_times_survive_restart(tmp_path):
    """副本重启后账本里的时间还在：否则按时间回溯会退化成“未知时刻”。"""
    primary, replica, floor = _setup(tmp_path)
    try:
        primary.execute_one("INSERT INTO t VALUES (7, 'seven')")
        replica.apply_from_primary(primary)
        before = replica.db.commit_timeline()
        replica.db.close()

        replica = Replica(tmp_path / "replica")
        after = replica.db.commit_timeline()
        assert after == before
        stamp = after[-1][2]
        rows = replica.execute_one(
            f"SELECT id FROM t AS OF SYSTEM TIME '{format_commit_time(stamp)}' ORDER BY id"
        ).rows
        assert (7,) in rows
    finally:
        replica.db.close()
        primary.close()
