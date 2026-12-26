"""副本时间轴上的组提交因果时钟 oracle。

文献依据：Nguyen et al., *Autonomous Commit and Commit Causality Clocks*
(ACM TODS 2026, doi:10.1145/3859374；SIGMOD 2025, doi:10.1145/3725328)
用提交因果时钟记录日志依赖；DistSQL (doi:10.1145/3786673) 用同步/差分
视角比较不同执行模式的正确性。本 oracle 把主库组提交的因果时钟传播到副本
时间轴，验证跨模式因果一致性：
1. 主库 10 个并发写者经慢 flush + Barrier 合并进同组提交，真实时间先后确定；
2. 副本按三种 WAL 同步边界（整批 / 2 条小分片 / 倒序+重传）追平后，
   commit_log_with_time 必须与主库的 (xid, commit_lsn, commit_time_us) 逐条相等；
3. 副本时间轴的因果时钟单调性与真实时间偏序与主库一致；
4. 副本重启后从持久账本恢复的提交时刻仍与主库一致；
5. 负向对照：交换副本两条时钟 / 抹掉某条 COMMIT 的时钟载荷，检查器必须拒绝。
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from lumendb.engine.database import Database
from lumendb.replication.replica import Replica
from lumendb.server.pgwire import PGWireServer, Session
from lumendb.sql.parser import parse_sql

WRITERS = 10


def _run(server: PGWireServer, session, sql: str):
    return [server._run_statement(session, stmt) for stmt in parse_sql(sql)]


def _check_causality(
    events: dict[int, tuple[int, int]],
    commits: list[tuple[int, int, int]],
) -> None:
    """检查提交因果时钟与真实时间偏序一致；任一违例抛 AssertionError。"""
    xids = [x for x, _, _ in commits]
    assert len(set(xids)) == len(xids), "同一事务出现多条 COMMIT 记录"
    assert set(xids) == set(events), "COMMIT 集合与写者事务集合不一致"
    order = {x: i for i, x in enumerate(xids)}
    stamps = {x: stamp for x, _, stamp in commits}
    assert all(stamp > 0 for stamp in stamps.values()), "提交因果时钟缺失（0）"
    for i in range(1, len(commits)):
        assert commits[i][1] > commits[i - 1][1], "COMMIT LSN 不严格递增"
        assert commits[i][2] > commits[i - 1][2], (
            f"因果时钟随 LSN 回退：{commits[i - 1]} -> {commits[i]}"
        )
    pairs = 0
    for a, (a_inv, a_ret) in events.items():
        for b, (b_inv, b_ret) in events.items():
            if a == b:
                continue
            if a_ret < b_inv:
                pairs += 1
                assert order[a] < order[b], (
                    f"真实时间反转：xid {a} 完成于 {b} 发起之前，"
                    f"但 COMMIT LSN 顺序为 {order[a]} > {order[b]}"
                )
                assert stamps[a] < stamps[b], (
                    f"因果时钟反转：xid {a} 早于 {b}，但时钟 {stamps[a]} >= {stamps[b]}"
                )
    assert pairs > 0, "没有真实时间先后可检，判据为空"


def _produce_group_commits(primary: Database, monkeypatch):
    """在主库上制造 10 个并发写者同组提交 + 1 个真实时间严格在后的写者。"""
    server = PGWireServer(primary)
    real_flush = primary.wal.flush
    calls = {"n": 0}

    def slow_flush():
        calls["n"] += 1
        if calls["n"] <= 3:
            time.sleep(0.04)
        return real_flush()

    monkeypatch.setattr(primary.wal, "flush", slow_flush)
    real_begin = primary.txns.begin
    lock = threading.Lock()
    by_thread: dict[int, int] = {}

    def tracked_begin(read_only: bool = False):
        txn = real_begin(read_only=read_only)
        if not read_only:
            with lock:
                by_thread[threading.get_ident()] = txn.xid
        return txn

    monkeypatch.setattr(primary.txns, "begin", tracked_begin)

    barrier = threading.Barrier(WRITERS)
    events: dict[int, tuple[int, int]] = {}

    def writer(w: int) -> None:
        session = Session(primary)
        barrier.wait(timeout=10)
        inv = time.time_ns()
        _run(server, session, f"INSERT INTO kv VALUES ({w}, {w * 10})")
        ret = time.time_ns()
        with lock:
            events[by_thread[threading.get_ident()]] = (inv, ret)

    with ThreadPoolExecutor(max_workers=WRITERS) as pool:
        list(pool.map(writer, range(1, WRITERS + 1)))
    max_first_ret = max(ret for _, ret in events.values())

    time.sleep(0.002)
    inv_late = time.time_ns()
    assert inv_late > max_first_ret
    _run(server, Session(primary), "INSERT INTO kv VALUES (99, 990)")
    ret_late = time.time_ns()
    events[by_thread[threading.get_ident()]] = (inv_late, ret_late)

    assert calls["n"] < WRITERS + 1, (
        f"组提交未发生：{WRITERS + 1} 个写者触发了 {calls['n']} 次 flush"
    )
    return events


def _sync(replica: Replica, primary: Database, mode: str) -> None:
    if mode == "whole":
        replica.apply_from_primary(primary)
    elif mode == "small_chunks":
        while True:
            records = list(primary.wal.iter_records(replica._fetch_cursor + 1))
            if not records:
                break
            replica.apply(records[:2], primary=primary)
    else:  # shuffled: 批内倒序 + 重传上一批尾记录，副本必须按 LSN 排序后应用
        records = list(primary.wal.iter_records(replica._fetch_cursor + 1))
        prev_tail = None
        for i in range(0, len(records), 3):
            chunk = list(reversed(records[i : i + 3]))
            if prev_tail is not None:
                chunk.append(prev_tail)  # 重传前一批最后一条，副本应幂等跳过
            replica.apply(chunk, primary=primary)
            prev_tail = records[min(i + 2, len(records) - 1)]
    assert replica.lag_lsn(primary) == 0


@pytest.mark.parametrize("sync_mode", ["whole", "small_chunks", "shuffled"])
def test_replica_causality_clock_timeline(tmp_path, monkeypatch, sync_mode):
    """三种 WAL 同步边界下，副本时间轴必须与主库提交因果时钟逐条一致。"""
    primary = Database(tmp_path / "primary", concurrent_dml=True)
    replica = None
    reopened = None
    try:
        primary.execute_one("CREATE TABLE kv (k INT PRIMARY KEY, v INT)")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        events = _produce_group_commits(primary, monkeypatch)
        primary_commits = primary.txns.commit_log_with_time(limit=len(events))
        _check_causality(events, primary_commits)

        _sync(replica, primary, sync_mode)
        replica_commits = replica.db.txns.commit_log_with_time(limit=len(events))
        assert replica_commits == primary_commits, (
            f"[{sync_mode}] 副本提交因果时钟与主库不一致\n"
            f"primary={primary_commits}\nreplica={replica_commits}"
        )
        _check_causality(events, replica_commits)
        assert replica.db.execute_one("SELECT k, v FROM kv ORDER BY k").rows == \
            primary.execute_one("SELECT k, v FROM kv ORDER BY k").rows

        # 副本重启后从持久账本恢复的提交时刻仍与主库一致
        path = replica.path
        replica.close()
        replica = None
        reopened = Replica(path)
        recovered = reopened.db.txns.commit_log_with_time(limit=len(events))
        assert recovered == primary_commits, (
            f"[{sync_mode}] 副本重启后提交时刻丢失\n"
            f"primary={primary_commits}\nrecovered={recovered}"
        )
        _check_causality(events, recovered)

        # 负向对照 1：交换副本两条因果时钟，检查器必须拒绝
        broken = list(replica_commits)
        a, b = broken[0], broken[1]
        broken[0] = (a[0], a[1], b[2])
        broken[1] = (b[0], b[1], a[2])
        with pytest.raises(AssertionError, match="因果时钟随 LSN 回退"):
            _check_causality(events, broken)

        # 负向对照 2：抹掉一条提交时刻，检查器必须拒绝
        missing = list(replica_commits)
        x, lsn, _ = missing[-1]
        missing[-1] = (x, lsn, 0)
        with pytest.raises(AssertionError, match="提交因果时钟缺失"):
            _check_causality(events, missing)
    finally:
        if replica is not None:
            replica.close()
        if reopened is not None:
            reopened.close()
        primary.close()
