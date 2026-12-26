"""异步组提交 × 掉电切点 × 提交因果时钟 oracle（B3 的崩溃点扩展）。

文献依据：
- B3 (Mohan et al., OSDI'18 / arXiv:1810.02904)：按语义等价类有界枚举崩溃点；
- Nguyen et al., *Autonomous Commit and Commit Causality Clocks* (ACM TODS 2026,
  doi:10.1145/3859374)：提交因果时钟必须沿日志与恢复保持单调；
- 本库现有 `test_bounded_crash_equivalence.py` 只切同步提交，
  `test_async_commit_recovery.py` 只验前缀不验时钟与组提交边界。

本 oracle 在异步提交（批量 fsync，一次刷盘含多个 COMMIT）下对每一次 fsync
按 0.0 / 0.5 两档撕裂穷举掉电，并核对：
1. 组提交确实发生（fsync 次数 < 写者数）；
2. 恢复后的行集合必须是 {0..m-1} 无洞前缀，且与该前缀的提交集合逐条对应；
3. 恢复后的 `commit_time_us` 严格递增、非零；LSN 与干净运行里同 key 的提交逐条相等；
4. 恢复幂等（重开一次结果不变）；
5. 负向对照：交换时钟 / 抹掉一行，判据必须拒绝。

同时把 `PowerCut` 改为继承 `BaseException`：真实掉电不会被引擎的
`except Exception`（如 `_flush_structure_pages`、abort/undo）吞掉后继续写盘，
让崩溃点模型与「进程立刻消失」一致。
"""

from __future__ import annotations

import threading

import pytest

from lumendb.engine.database import Database
from tests.crash.power_cut import PowerCut, PowerCutController, detach

WRITES = 24
# 后台刷盘窗口远大于负载时长：由测试显式调用 flush_now() 触发一次组提交刷盘，
# 让断点落在确定性的组提交 fsync 序列上，而不是后台线程的随机时刻。
ASYNC_INTERVAL_MS = 10_000


def _baseline(path):
    """同步建表，建立 durable 基线，避免把 DDL 算进异步组提交切点。"""
    db = Database(path, checkpoint_wal_bytes=0)
    try:
        db.execute_one("CREATE TABLE kv (k INT PRIMARY KEY, v TEXT)")
    finally:
        db.close()


def _disable_background_flusher(db):
    """让 24 个异步提交先攒在同一组，再由 flush_now() 确定性触发一次 fsync。"""
    db.txns._request_flush = lambda: None


def _dry_run(path):
    """干净运行：记录 fsync 次数、逐 key 的提交因果时钟与最终行集。"""
    _baseline(path)
    controller = PowerCutController(path, cut_at=None)
    db = None
    stamps = {}
    try:
        with controller:
            db = Database(
                path,
                async_commit_interval_ms=ASYNC_INTERVAL_MS,
                checkpoint_wal_bytes=0,
            )
            _disable_background_flusher(db)
            controller.fsyncs = 0
            real_begin = db.txns.begin
            lock = threading.Lock()
            last_xid: dict[int, int] = {}

            def tracked_begin(read_only: bool = False):
                txn = real_begin(read_only=read_only)
                if not read_only:
                    with lock:
                        last_xid[threading.get_ident()] = txn.xid
                return txn

            # 用 monkeypatch 风格的手动替换（不依赖 pytest fixture）
            original_begin = db.txns.begin
            db.txns.begin = tracked_begin
            try:
                for i in range(WRITES):
                    db.execute_one(f"INSERT INTO kv VALUES ({i}, 'v{i}')")
                    with lock:
                        stamps[i] = last_xid[threading.get_ident()]
                db.txns.flush_now()
            finally:
                db.txns.begin = original_begin
            db.close()
            db = None
        fsyncs = controller.fsyncs
        controller.uninstall()
    except BaseException:
        if db is not None:
            detach(db, controller)
        raise
    reopened = Database(path, checkpoint_wal_bytes=0)
    try:
        commits = reopened.txns.commit_log_with_time()
        rows = reopened.execute_one("SELECT k, v FROM kv ORDER BY k").rows
    finally:
        reopened.close()
    # 用 xid -> k 映射把提交时钟关联到具体 key
    xid_to_k = {xid: k for k, xid in stamps.items()}
    expected = {
        xid_to_k[x]: (lsn, stamp) for x, lsn, stamp in commits if x in xid_to_k
    }
    assert rows == [(k, f"v{k}") for k in range(WRITES)]
    assert len(expected) == WRITES
    assert fsyncs < WRITES, f"异步组提交未发生：{WRITES} 次写入触发 {fsyncs} 次 fsync"
    return fsyncs, expected


def _recovered_state(path):
    db = Database(path, checkpoint_wal_bytes=0)
    try:
        commits = db.txns.commit_log_with_time()
        rows = db.execute_one("SELECT k, v FROM kv ORDER BY k").rows
    finally:
        db.close()
    # xid == 1 是建表基线，不属于异步插入负载
    return [c for c in commits if c[0] > 1], rows


def _check_recovery(commits, rows, expected: dict[int, tuple[int, int]]) -> int:
    """校验恢复前缀与时钟；返回恢复的提交数。"""
    xids = [x for x, _, _ in commits]
    assert len(set(xids)) == len(xids), "同一事务出现多条 COMMIT 记录"
    lsns = [lsn for _, lsn, _ in commits]
    clocks = [stamp for _, _, stamp in commits]
    assert lsns == sorted(lsns) and len(set(lsns)) == len(lsns), "LSN 不严格递增"
    assert clocks == sorted(clocks) and len(set(clocks)) == len(clocks), "因果时钟不严格递增"
    assert all(stamp > 0 for stamp in clocks), "提交因果时钟缺失（0）"
    m = len(commits)
    assert rows == [(k, f"v{k}") for k in range(m)], (
        f"恢复行集不是无洞前缀或与实际提交不符：{rows[:8]}… / m={m}"
    )
    # 用行前缀顺序对应提交顺序（前缀插入按 k 递增，LSN 也递增）。
    # LSN 跨运行确定；commit_time_us 是真实挂钟时间，只能校验因果单调性。
    for idx, (_, lsn, _) in enumerate(commits):
        exp_lsn, _ = expected[idx]
        assert lsn == exp_lsn, (
            f"恢复的 LSN 与干净运行不一致：k={idx} got {lsn} want {exp_lsn}"
        )
    return m


def test_async_group_commit_crash_cuts(tmp_path):
    """对异步组提交的每次 fsync × 2 档撕裂穷举掉电并校验时钟前缀。"""
    dry = tmp_path / "dry"
    cuts, expected = _dry_run(dry)
    visited = set()
    for cut_at in range(1, cuts + 1):
        for fraction in (0.0, 0.5):
            root = tmp_path / f"cut_{cut_at}_{fraction}"
            _baseline(root)
            controller = PowerCutController(root, cut_at=cut_at, cut_fraction=fraction)
            db = Database(
                root,
                async_commit_interval_ms=ASYNC_INTERVAL_MS,
                checkpoint_wal_bytes=0,
            )
            _disable_background_flusher(db)
            try:
                with controller:
                    controller.fsyncs = 0
                    for i in range(WRITES):
                        db.execute_one(f"INSERT INTO kv VALUES ({i}, 'v{i}')")
                    db.txns.flush_now()
                    db.close()
                    db = None
            except PowerCut:
                detach(db, controller)
                db = None
            else:
                controller.uninstall()
            commits, rows = _recovered_state(root)
            m = _check_recovery(commits, rows, expected)
            visited.add((cut_at, fraction, m))
            # 恢复幂等：再开一次结果完全一致
            assert _recovered_state(root) == (commits, rows)
    assert len(visited) == cuts * 2, "切点枚举不完整"
    assert any(m == 0 for _, _, m in visited), "没有覆盖到全丢组提交的切点"
    assert any(0 < m < WRITES for _, _, m in visited), "没有覆盖到部分组提交的切点"
    assert any(m == WRITES for _, _, m in visited), "没有覆盖到全部组提交存活的切点"


def test_recovery_prefix_checker_negative_controls(tmp_path):
    """交换恢复时钟 / 抹掉一行，检查器必须拒绝，证明判据非空。"""
    _, expected = _dry_run(tmp_path / "dry")
    prefix = dict(list(expected.items())[:5])
    commits = [(i + 2, lsn, stamp) for i, (lsn, stamp) in enumerate(prefix.values())]
    rows = [(i, f"v{i}") for i in range(5)]
    assert _check_recovery(commits, rows, prefix) == 5
    swapped = commits[:]
    swapped[1] = (swapped[1][0], swapped[1][1], swapped[2][2])
    swapped[2] = (swapped[2][0], swapped[2][1], swapped[1][2])
    with pytest.raises(AssertionError, match="因果时钟不严格递增"):
        _check_recovery(swapped, rows, prefix)
    with pytest.raises(AssertionError, match="无洞前缀"):
        _check_recovery(commits, rows[:-1], prefix)
