"""多分区故障组合 + 乱序批次下的并发读者单调一致性 oracle。

文献依据：
- Xiang, Zhong, Rigger, *Detecting Join Bugs...* 之外的同步故障脉络：
  DepState (doi:10.1145/3728965) 与 DistSQL (doi:10.1145/3786673) 指出
  分布式故障要组合注入而非逐个单测；
- 2026 SIGOPS *Understanding and Detecting Atomicity Violation Bugs in
  Distributed Database Transaction Mechanisms* (doi:10.1145/3828523.3857096)
  强调多节点事务机制的原子性违例。

本 oracle 把既有单副本 WAL 乱序探针扩展到 3 个独立副本分区：每轮主库
提交一个新版本，3 个副本线程各自注入不同的传输故障（倒序、洗牌、重传、
丢中间、小分片），在每轮应用后作为并发读者读取同一行，要求：
1. 每个副本观察到的版本序列都是主库提交序列的**非回退前缀**（单调读、
   无凭空版本、无旧值覆盖）；
2. 故障清除后多轮追平，全部副本精确收敛到主库内容；
3. 负向对照：人工注入一次版本回退，检查器必须拒绝（证明判据非空洞）。
"""

from __future__ import annotations

import random
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from lumendb.engine.database import Database
from lumendb.errors import StorageError
from lumendb.replication.replica import Replica
from lumendb.replication.wal_stream import WALClient, WALServer

ROUNDS = 12
MODES = ("reverse", "shuffle_7", "drop_middle", "duplicate_first", "chunk2")


def _mutate(kind: str, recs):
    if kind == "reverse":
        return list(reversed(recs))
    if kind == "duplicate_first":
        return recs[:1] + recs
    if kind == "drop_middle" and len(recs) > 2:
        return recs[: len(recs) // 2] + recs[len(recs) // 2 + 1 :]
    if kind == "shuffle_7":
        return random.Random(7).sample(recs, len(recs))
    return recs


def _assert_monotonic_prefix(observed: list[int | None], committed: list[int]) -> None:
    """并发读者单调性：每次读到的值必须是已提交版本，且序号不回退。"""
    rank = {value: idx for idx, value in enumerate(committed)}
    last = -1
    for value in observed:
        if value is None:
            continue
        assert value in rank, f"读到未提交/凭空版本 {value!r}"
        idx = rank[value]
        assert idx >= last, f"单调读违背：版本序号从 {last} 回退到 {idx}（值 {value!r}）"
        last = idx


@pytest.fixture
def cluster(tmp_path):
    primary = Database(tmp_path / "primary", checkpoint_wal_bytes=0)
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    primary.execute_one("INSERT INTO t VALUES (1, 0)")
    server = WALServer(primary).start()
    replicas = [
        Replica.bootstrap_from_server(server.host, server.port, tmp_path / f"r{i}")
        for i in range(3)
    ]
    yield primary, server, replicas
    for replica in replicas:
        replica.close()
    server.stop()
    primary.close()


def test_multipartition_fault_combo_concurrent_readers_monotonic(cluster, monkeypatch):
    primary, server, replicas = cluster
    committed = [0]
    observations: dict[int, list[int | None]] = {i: [] for i in range(3)}
    real_fetch = WALClient.fetch
    tls = threading.local()
    # 每个副本线程通过 thread-local 独立注入故障模式；主库提交与新轮由屏障协调。
    # 必须用 Barrier 而非 Event：Event 在线程跑完本轮、主库尚未 clear 时会被
    # 下一轮 wait 立刻放行，导致单轮消耗两次迭代、故障轮次与主库提交错位。
    barrier = threading.Barrier(4)

    def fetch(self, start_lsn, max_records=1000):
        mode = getattr(tls, "mode", "")
        recs = real_fetch(self, start_lsn, max_records=max_records)
        if mode and recs:
            if mode == "chunk2":
                return recs[:2]
            return _mutate(mode, recs)
        return recs

    monkeypatch.setattr(WALClient, "fetch", fetch)

    def replica_loop(idx: int):
        replica = replicas[idx]
        for r in range(ROUNDS):
            barrier.wait(timeout=10)
            tls.mode = MODES[(idx + r) % len(MODES)] if r < ROUNDS - 2 else ""
            try:
                replica.replicate_from_server(server.host, server.port)
            except StorageError:
                # 丢中间/乱序可能被显式拒绝；干净下一轮会从断点续传。
                pass
            rows = replica.db.execute_one("SELECT v FROM t WHERE id = 1").rows
            observations[idx].append(rows[0][0] if rows else None)

    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [pool.submit(replica_loop, i) for i in range(3)]
        for r in range(1, ROUNDS + 1):
            value = r * 10
            primary.execute_one(f"UPDATE t SET v = {value} WHERE id = 1")
            committed.append(value)
            barrier.wait(timeout=10)
        for fut in futures:
            fut.result(timeout=20)

    for idx, seq in observations.items():
        assert len(seq) == ROUNDS, f"副本 {idx} 读者轮次缺失：{len(seq)}"
        assert any(v is not None for v in seq), f"副本 {idx} 从未读到任何值，判据空洞"
        _assert_monotonic_prefix(seq, committed)
        # 最后两轮故障已清除，副本应已追平到主库最新版本。
        assert seq[-1] == committed[-1], (
            f"副本 {idx} 故障清除后未追平：{seq[-1]} != {committed[-1]}"
        )

    # 故障全部清除后多轮追平，三副本必须精确收敛。
    for _ in range(4):
        for replica in replicas:
            try:
                replica.replicate_from_server(server.host, server.port)
            except StorageError:
                pass
    expected = primary.execute_one("SELECT id, v FROM t ORDER BY id").rows
    for idx, replica in enumerate(replicas):
        actual = replica.db.execute_one("SELECT id, v FROM t ORDER BY id").rows
        assert actual == expected, f"副本 {idx} 未收敛：{actual} != {expected}"


def test_monotonic_checker_rejects_regression():
    """负向对照：版本回退与凭空版本都必须被检查器拒绝。"""
    committed = [0, 10, 20, 30]
    _assert_monotonic_prefix([None, 10, 20, 30], committed)
    with pytest.raises(AssertionError, match="单调读违背"):
        _assert_monotonic_prefix([None, 20, 10], committed)
    with pytest.raises(AssertionError, match="凭空版本"):
        _assert_monotonic_prefix([None, 999], committed)
