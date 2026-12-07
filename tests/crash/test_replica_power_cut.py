"""副本应用 WAL 时掉电：必须能续传、收敛、且不违反"页先落盘、marker 后推进"。

主库那侧已经有 `tests/stress/test_power_cut_fuzz.py`（WAL 模型）。副本是**另一条**
路径：它不写 WAL，而是把主库的页直接应用进自己的数据文件，再推进 ``replica.lsn``。
支点文件不同（数据文件 / marker / 账本），所以模型也不同——见
``tests/crash/replica_power_cut.py``。

这里钉四件事：

1. **顺序不变量**：`_write_marker` 必须在**没有脏页**时被调用（页先落盘）；
2. **任意 fsync 点掉电**都能续传收敛（不是"只有优雅关闭才一致"）；
3. **事务中间掉电**不会留下半个事务（应用是按事务边界切的）；
4. **幂等**：同一批记录重放两次，结果不变。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.integrity import check_open_database
from lumendb.replication.replica import Replica

from tests.crash.replica_power_cut import PowerCut, ReplicaPowerCut, abandon


def _primary(tmp_path, rows: int = 40) -> tuple[Database, type]:
    path = tmp_path / "primary"
    primary = Database(path)
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    for i in range(rows):
        primary.execute_one(f"INSERT INTO t VALUES ({i}, 'v{i}')")
    return primary, type(primary)


def _rows(replica) -> list:
    return replica.execute_one("SELECT id FROM t ORDER BY id").rows


def _primary_rows(primary) -> list:
    return primary.execute_one("SELECT id FROM t ORDER BY id").rows


def _apply_with_cut(replica, primary, replica_path, cut_at: int | None):
    """在掉电模型下应用一批记录；返回 (是否断电, fsync 次数)。"""
    cut = ReplicaPowerCut(replica_path, cut_at=cut_at)
    fired = False
    try:
        with cut:
            replica.apply_from_primary(primary)
    except PowerCut:
        fired = True
    finally:
        cut.uninstall()
    cut.crash()
    abandon(replica)
    return fired, cut.count


def test_marker_is_only_written_after_pages_are_flushed(tmp_path, monkeypatch):
    """顺序不变量：推进 ``replica.lsn`` 的那一刻，缓冲池里不能还有脏页。

    这条如果破了，崩溃后副本会从"声称已应用"的位置继续，而那一段的页从来没
    落过盘——永久分叉且不报错。所以直接在 `_write_marker` 入口断言。
    """
    primary, _ = _primary(tmp_path)
    replica = Replica.bootstrap(primary, tmp_path / "replica")
    observed: list[int] = []

    original = Replica._write_marker

    def checked(self):
        observed.append(len(self.db.bp._dirty))
        return original(self)

    monkeypatch.setattr(Replica, "_write_marker", checked)
    try:
        for i in range(40, 90):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'v{i}')")
        replica.apply_from_primary(primary)
        assert observed, "这批记录里应该有推进 marker 的动作"
        assert all(dirty == 0 for dirty in observed), (
            f"推进 marker 时还有脏页：{observed}"
        )
        assert _rows(replica) == _primary_rows(primary)
    finally:
        replica.db.close()
        primary.close()


def test_power_cut_at_every_fsync_converges(tmp_path):
    """扫掉电点：应用一批记录的过程中，每个 fsync 边界断电都要能续传收敛。"""
    primary, _ = _primary(tmp_path)

    # 先干跑一次数出 fsync 次数（不切断）。
    dry_path = tmp_path / "replica-dry"
    dry = Replica.bootstrap(primary, dry_path)
    try:
        for i in range(40, 100):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'v{i}')")
        _, total = _apply_with_cut(dry, primary, dry_path, None)
    finally:
        primary.close()

    assert total >= 2, f"这批应用只有 {total} 次 fsync，扫不出东西"

    # **每一个** fsync 点都扫：抽 3 个点会漏掉"marker 已落盘、页还没落盘"这种
    # 窄窗口——实测把 _write_marker 挪到 flush_all 之前时，3 个点全都没踩到，
    # 用例照样绿（只有顺序不变量那条变红）。
    points = list(range(1, total + 1))
    for index, cut_at in enumerate(points):
        # 每个断电点独立建主库 + 副本，避免互相污染。
        primary = Database(tmp_path / f"p{index}")
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        for i in range(40):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'v{i}')")
        replica_path = tmp_path / f"replica-{index}"
        replica = Replica.bootstrap(primary, replica_path)
        for i in range(40, 100):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'v{i}')")

        fired, _ = _apply_with_cut(replica, primary, replica_path, cut_at)
        assert fired, f"cut_at={cut_at} 没触发断电（总数 {total}），断电点漂了"

        resumed = Replica(replica_path)
        try:
            resumed.apply_from_primary(primary)
            assert _rows(resumed) == _primary_rows(primary), (
                f"cut_at={cut_at}：续传后与主库不一致"
            )
            report = check_open_database(resumed.db)
            assert report.ok, [f.code for f in report.findings]
        finally:
            resumed.db.close()
            primary.close()


def test_power_cut_mid_transaction_leaves_no_half_applied_rows(tmp_path):
    """掉电落在事务中间：恢复后不能出现"表页应用了、索引页没应用"的半行。"""
    primary, _ = _primary(tmp_path)
    replica_path = tmp_path / "replica"
    replica = Replica.bootstrap(primary, replica_path)

    # 一条事务里批量插入多行（每条会写表页 + 索引页），提高切在中间的概率。
    primary.execute_one("BEGIN")
    for i in range(40, 140):
        primary.execute_one(f"INSERT INTO t VALUES ({i}, 'v{i}')")
    primary.execute_one("COMMIT")

    fired, _ = _apply_with_cut(replica, primary, replica_path, 3)
    assert fired

    resumed = Replica(replica_path)
    try:
        resumed.apply_from_primary(primary)
        assert _rows(resumed) == _primary_rows(primary)
        report = check_open_database(resumed.db)
        # 半应用的事务会在这里暴露成重复键/索引缺失
        assert report.ok, [f.detail for f in report.findings]
    finally:
        resumed.db.close()
        primary.close()


def test_reapplying_a_batch_is_idempotent(tmp_path):
    """幂等有两层，分开验：

    * **游标没动**：重复调用不该再应用任何记录（返回 0）；
    * **游标被回拨**（崩溃后 marker 落后于页的真实状态）：会重新投递记录，
      但页级 pageLSN 必须让重放变成空操作——行不变、结构不乱。
    """
    primary, _ = _primary(tmp_path)
    replica_path = tmp_path / "replica"
    replica = Replica.bootstrap(primary, replica_path)
    try:
        for i in range(40, 80):
            primary.execute_one(f"INSERT INTO t VALUES ({i}, 'v{i}')")

        before = replica.applied_lsn
        replica.apply_from_primary(primary)
        rows_once = _rows(replica)
        assert rows_once == _primary_rows(primary)

        # (a) 游标没动：真正的"重复投递"
        assert replica.apply_from_primary(primary) == 0

        # (b) 游标回拨：强制把同一批记录再喂一遍
        replica._applied_lsn = before
        replica._expected_end_lsn = 0
        replica.apply_from_primary(primary)
        assert _rows(replica) == rows_once, "重放改变了行内容——pageLSN 幂等失效"
        report = check_open_database(replica.db)
        assert report.ok, [f.detail for f in report.findings]
    finally:
        replica.db.close()
        primary.close()
