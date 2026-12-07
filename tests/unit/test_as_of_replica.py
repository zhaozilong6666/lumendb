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
