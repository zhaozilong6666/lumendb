"""异步复制乱序 oracle：WAL 乱序/重传/缺口下副本不得静默分叉。

参照 DepState（arXiv/DOI 10.1145/3728965）的同步故障视角与
Replication-Aware Linearizability（arXiv:1903.06560）对异步传播的建模：
WAL 流在传输层可能重排或重传，副本层必须把"按 LSN 连续"当成硬不变量，
而不是假设到达顺序天然等于 LSN 顺序。

回归目标：修复前，把一批 WAL 倒序交给 ``Replica.apply``，批尾的 COMMIT
会被当成唯一事务边界先应用，``applied_lsn`` 直接跳到批尾，早于它的记录
永远追不上——副本静默变成空表，且 ``lag_from_server`` 归零。
"""

from __future__ import annotations

import random

import pytest

from lumendb.engine.database import Database
from lumendb.errors import StorageError
from lumendb.replication.replica import Replica
from lumendb.replication.wal_stream import WALClient, WALServer


def _setup(tmp_path):
    primary = Database(tmp_path / "primary", checkpoint_wal_bytes=0)
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    server = WALServer(primary).start()
    replica = Replica.bootstrap_from_server(
        server.host, server.port, tmp_path / "replica"
    )
    # 基准备份之后写入，保证后续增量确实走 WAL 流而不是初始快照。
    for i in range(6):
        primary.execute_one(f"INSERT INTO t VALUES ({i}, {i * 10})")
    return primary, server, replica


def _expected_rows(primary):
    return primary.execute_one("SELECT id, v FROM t ORDER BY id").rows


def _mutate(kind: str, recs):
    if kind == "reverse":
        return list(reversed(recs))
    if kind == "swap_first_two":
        return recs[1:2] + recs[0:1] + recs[2:]
    if kind == "swap_last_commit":
        return recs[:-2] + recs[-1:] + recs[-2:-1]
    if kind == "duplicate_first":
        return recs[:1] + recs
    if kind == "drop_middle":
        return recs[: len(recs) // 2] + recs[len(recs) // 2 + 1 :]
    if kind.startswith("shuffle_"):
        seed = int(kind.split("_", 1)[1])
        return random.Random(seed).sample(recs, len(recs))
    raise AssertionError(kind)


@pytest.mark.parametrize(
    "kind",
    [
        "reverse",
        "swap_first_two",
        "swap_last_commit",
        "duplicate_first",
        "shuffle_0",
        "shuffle_7",
        "shuffle_42",
    ],
)
def test_reordered_wal_batch_converges_without_cursor_skip(tmp_path, monkeypatch, kind):
    """乱序与重复不能让 applied_lsn 越过尚未应用的记录。"""
    primary, server, replica = _setup(tmp_path)
    real_fetch = WALClient.fetch
    injected = False

    def fetch(self, start_lsn, max_records=1000):
        nonlocal injected
        recs = real_fetch(self, start_lsn, max_records=max_records)
        if not injected and recs:
            injected = True
            return _mutate(kind, recs)
        return recs

    monkeypatch.setattr(WALClient, "fetch", fetch)
    try:
        replica.replicate_from_server(server.host, server.port)
        assert injected
        # 用真实顺序再追一次：已应用前缀不能制造永久缺口。
        monkeypatch.setattr(WALClient, "fetch", real_fetch)
        replica.replicate_from_server(server.host, server.port)
        assert replica.execute_one("SELECT id, v FROM t ORDER BY id").rows == _expected_rows(primary)
        assert replica.lag_from_server(server.host, server.port) == 0
        assert replica._pending_records == []
    finally:
        replica.db.close()
        server.stop()
        primary.close()


@pytest.mark.parametrize("kind", ["drop_middle", "shuffle_drop_middle"])
def test_wal_gap_is_rejected_even_when_reordered(tmp_path, monkeypatch, kind):
    """排序只能恢复顺序，不能凭空补齐缺失 LSN；缺口必须显式拒绝。"""
    primary, server, replica = _setup(tmp_path)
    real_fetch = WALClient.fetch
    injected = False

    def fetch(self, start_lsn, max_records=1000):
        nonlocal injected
        recs = real_fetch(self, start_lsn, max_records=max_records)
        if not injected and recs:
            injected = True
            recs = _mutate("drop_middle", recs)
            if kind == "shuffle_drop_middle":
                recs = random.Random(3).sample(recs, len(recs))
            return recs
        return recs

    monkeypatch.setattr(WALClient, "fetch", fetch)
    try:
        with pytest.raises(StorageError, match="不连续"):
            replica.replicate_from_server(server.host, server.port)
        assert injected
        monkeypatch.setattr(WALClient, "fetch", real_fetch)
        replica.replicate_from_server(server.host, server.port)
        assert replica.execute_one("SELECT id, v FROM t ORDER BY id").rows == _expected_rows(primary)
        assert replica.lag_from_server(server.host, server.port) == 0
    finally:
        replica.db.close()
        server.stop()
        primary.close()


def test_tail_chunk_first_never_advances_applied_lsn(tmp_path, monkeypatch):
    """异步分块乱序：已建立连续前缀后，尾块先到不能越过中间缺口。"""
    primary, server, replica = _setup(tmp_path)
    real_fetch = WALClient.fetch
    inject_second = False
    before = None

    def fetch(self, start_lsn, max_records=1000):
        nonlocal inject_second
        recs = real_fetch(self, start_lsn, max_records=max_records)
        if inject_second and recs:
            return [recs[-1]]  # 尾块先到，跳过中间记录
        return recs

    monkeypatch.setattr(WALClient, "fetch", fetch)
    try:
        replica.replicate_from_server(server.host, server.port, max_records=10)
        inject_second = True
        before = replica.applied_lsn
        with pytest.raises(StorageError, match="不连续"):
            replica.replicate_from_server(server.host, server.port)
        # 暂存区中的连续前缀可以正常应用，但绝不能越过缺口推进到批尾。
        assert before <= replica.applied_lsn < primary.wal.last_lsn
        monkeypatch.setattr(WALClient, "fetch", real_fetch)
        replica.replicate_from_server(server.host, server.port)
        assert replica.execute_one("SELECT id, v FROM t ORDER BY id").rows == _expected_rows(primary)
        assert replica.lag_from_server(server.host, server.port) == 0
    finally:
        replica.db.close()
        server.stop()
        primary.close()
