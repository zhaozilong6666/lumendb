"""组提交因果时钟 oracle（并发多写者 + 真实时间偏序）。

文献依据：
- Nguyen et al., *Autonomous Commit and Commit Causality Clocks: Building Blocks
  for Logging and Recovery on Modern Hardware* (ACM TODS 2026,
  doi:10.1145/3859374) 与 SIGMOD 2025 (doi:10.1145/3725328)：用去中心化
  提交因果时钟替代集中式 group-commit，保证日志序与因果序一致。

本 oracle 用慢 flush + Barrier 强制把 10 个并发写者的隐式事务 COMMIT 合并
进同一组提交，并追加一个 Seq-Causal 写者（真实时间晚于第一批全部返回）：
1. 组提交确实发生（flush 次数显著少于写者数）；
2. WAL COMMIT 顺序与 commit_time_us 严格递增一致（因果时钟单调性）；
3. 真实时间先后（writer A 返回早于 writer B 发起）不在提交序/时钟序上反转；
4. 恢复后所有行齐全、提交时刻从 WAL 还原；
5. 负向对照：交换两个因果时钟 / 制造真实时间反转，检查器必须拒绝。
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from lumendb.engine.database import Database
from lumendb.server.pgwire import PGWireServer, Session
from lumendb.sql.parser import parse_sql

WRITERS = 10


def _run(server: PGWireServer, session: Session, sql: str):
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
            if a_ret < b_inv:  # a 在真实时间上先于 b 完成
                pairs += 1
                assert order[a] < order[b], (
                    f"真实时间反转：xid {a} 完成于 {b} 发起之前，"
                    f"但 COMMIT LSN 顺序为 {order[a]} > {order[b]}"
                )
                assert stamps[a] < stamps[b], (
                    f"因果时钟反转：xid {a} 早于 {b}，但时钟 {stamps[a]} >= {stamps[b]}"
                )
    assert pairs > 0, "没有真实时间先后可检，判据为空"


def test_group_commit_causality_clocks(tmp_path, monkeypatch):
    db = Database(tmp_path / "db", concurrent_dml=True)
    server = PGWireServer(db)
    try:
        db.execute_one("CREATE TABLE kv (k INT PRIMARY KEY, v INT)")
        real_flush = db.wal.flush
        calls = {"n": 0}

        def slow_flush():
            calls["n"] += 1
            if calls["n"] <= 3:
                time.sleep(0.04)  # 让 follower 的 COMMIT 有机会进入同一组
            return real_flush()

        monkeypatch.setattr(db.wal, "flush", slow_flush)
        real_begin = db.txns.begin
        lock = threading.Lock()
        by_thread: dict[int, int] = {}

        def tracked_begin(read_only: bool = False):
            txn = real_begin(read_only=read_only)
            if not read_only:
                with lock:
                    by_thread[threading.get_ident()] = txn.xid
            return txn

        monkeypatch.setattr(db.txns, "begin", tracked_begin)

        barrier = threading.Barrier(WRITERS)
        events: dict[int, tuple[int, int]] = {}

        def writer(w: int) -> None:
            session = Session(db)
            barrier.wait(timeout=10)
            inv = time.time_ns()
            _run(server, session, f"INSERT INTO kv VALUES ({w}, {w * 10})")
            ret = time.time_ns()
            with lock:
                events[by_thread[threading.get_ident()]] = (inv, ret)

        with ThreadPoolExecutor(max_workers=WRITERS) as pool:
            list(pool.map(writer, range(1, WRITERS + 1)))
        max_first_ret = max(ret for _, ret in events.values())

        # 真实时间严格在后的一批：必须排在全部第一批 COMMIT 之后
        time.sleep(0.002)
        inv_late = time.time_ns()
        assert inv_late > max_first_ret
        _run(server, Session(db), f"INSERT INTO kv VALUES (99, 990)")
        ret_late = time.time_ns()
        events[by_thread[threading.get_ident()]] = (inv_late, ret_late)

        assert calls["n"] < WRITERS + 1, (
            f"组提交未发生：{WRITERS + 1} 个写者触发了 {calls['n']} 次 flush"
        )
        commits = db.txns.commit_log_with_time(limit=len(events))
        _check_causality(events, commits)
        rows = db.execute_one("SELECT k, v FROM kv ORDER BY k").rows
        assert rows == [(w, w * 10) for w in range(1, WRITERS + 1)] + [(99, 990)]

        # 负向对照 1：交换相邻两个因果时钟，检查器必须拒绝
        broken = list(commits)
        a, b = broken[0], broken[1]
        broken[0] = (a[0], a[1], b[2])
        broken[1] = (b[0], b[1], a[2])
        with pytest.raises(AssertionError, match="因果时钟随 LSN 回退"):
            _check_causality(events, broken)

        # 负向对照 2：把并发批次的真实时间区间整体提前到晚批之后，
        # 触发真实时间反转判据
        late_xid = by_thread[threading.get_ident()]
        inverted = dict(events)
        early_xid = commits[0][0]
        inverted[early_xid] = (ret_late + 1_000_000, ret_late + 2_000_000)
        with pytest.raises(AssertionError, match="真实时间反转"):
            _check_causality(inverted, commits)
        assert late_xid in events

        # 恢复后提交时刻从 WAL 还原，数据齐全
        monkeypatch.undo()
        db.close()
        reopened = Database(tmp_path / "db", concurrent_dml=True)
        try:
            assert reopened.execute_one("SELECT k, v FROM kv ORDER BY k").rows == rows
            recovered = reopened.txns.commit_log_with_time(limit=len(events))
            assert [(x, stamp) for x, _, stamp in recovered] == [
                (x, stamp) for x, _, stamp in commits
            ]
        finally:
            reopened.close()
    finally:
        try:
            db.close()
        except Exception:
            pass
