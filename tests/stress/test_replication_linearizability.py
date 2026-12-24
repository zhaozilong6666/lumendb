"""复制操作历史的线性一致性检查（Wing & Gong 风格的实时偏序 DFS）。

历史由带单调时钟的 invoke/return 事件组成；写入是单键寄存器写，读取返回
观察到的值。checker 枚举所有与实时偏序兼容的线性化顺序，确认存在一种顺序
使每次读取都读到当前模型值。另在真实主库/副本/提升后的副本上生成历史并验证。
"""

from __future__ import annotations

from dataclasses import dataclass, field
import random
import time
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError, QuorumUnavailableError
from lumendb.replication import WALServer
from lumendb.replication.quorum import QuorumNode
from lumendb.replication.replica import Replica


@dataclass(frozen=True)
class Event:
    t: int
    kind: str  # "invoke" | "return"
    op_id: int
    op: str  # "write" | "read"
    key: int
    value: int | None = None


@dataclass
class History:
    events: list[Event] = field(default_factory=list)
    _clock: int = 0
    _next_id: int = 1
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def record(self, op: str, key: int, fn, *, value: int | None = None):
        """记录一次操作的调用/返回区间，返回 fn() 的结果；读的返回值取结果。

        锁只保护时钟与事件追加，fn() 在锁外执行，允许多线程产生重叠区间。
        """
        with self._lock:
            self._clock += 1
            op_id = self._next_id
            self._next_id += 1
            self.events.append(Event(self._clock, "invoke", op_id, op, key, value))
        result = fn()
        with self._lock:
            self._clock += 1
            self.events.append(
                Event(self._clock, "return", op_id, op, key, result if op == "read" else value)
            )
        return result


def linearizable(events: list[Event], initial: dict[int, int] | None = None) -> bool:
    """检查历史是否存在满足实时偏序的线性化。"""
    invoked: dict[int, Event] = {}
    returned: dict[int, Event] = {}
    ops: dict[int, Event] = {}
    for ev in events:
        if ev.kind == "invoke":
            assert ev.op_id not in invoked, f"重复调用 op={ev.op_id}"
            invoked[ev.op_id] = ev
            ops[ev.op_id] = ev
        else:
            assert ev.op_id in invoked and ev.op_id not in returned
            returned[ev.op_id] = ev
    assert set(invoked) == set(returned), "只允许完整历史（无悬挂操作）"

    ids = sorted(ops)
    # 实时偏序：A 的返回早于 B 的调用 ⇒ A 必须先于 B 线性化。
    preds: dict[int, frozenset[int]] = {
        b: frozenset(a for a in ids if a != b and returned[a].t < invoked[b].t)
        for b in ids
    }
    keys = sorted({ev.key for ev in ops.values()} | set(initial or {}))
    start = tuple((initial or {}).get(k, 0) for k in keys)
    idx = {k: i for i, k in enumerate(keys)}

    def dfs(done: frozenset[int], state: tuple[int, ...], memo: set) -> bool:
        key = (done, state)
        if key in memo:
            return False
        memo.add(key)
        if len(done) == len(ids):
            return True
        for op_id in ids:
            if op_id in done or not preds[op_id] <= done:
                continue
            ev = ops[op_id]
            ret = returned[op_id]
            i = idx[ev.key]
            if ev.op == "write":
                nxt = list(state)
                nxt[i] = ev.value
                if dfs(done | {op_id}, tuple(nxt), memo):
                    return True
            elif ev.op == "read":
                if state[i] == ret.value and dfs(done | {op_id}, state, memo):
                    return True
            else:
                raise ValueError(f"未知操作类型 {ev.op}")
        return False

    return dfs(frozenset(), start, set())


def test_checker_accepts_linearizable_history():
    h = History()
    h.record("write", 1, lambda: None, value=10)
    assert h.record("read", 1, lambda: 10) == 10
    h.record("write", 1, lambda: None, value=20)
    assert h.record("read", 1, lambda: 20) == 20
    assert linearizable(h.events)


def test_checker_rejects_stale_read_after_acknowledged_write():
    h = History()
    h.record("write", 1, lambda: None, value=10)
    # 写已返回之后才开始读，却读到旧值 ⇒ 不可能线性化
    h.events.append(Event(h._clock + 1, "invoke", 2, "read", 1))
    h.events.append(Event(h._clock + 2, "return", 2, "read", 1, 0))
    assert not linearizable(h.events)


def test_checker_rejects_read_of_future_concurrent_write():
    h = History()
    h.events.append(Event(1, "invoke", 1, "read", 1))
    h.events.append(Event(2, "invoke", 2, "write", 1, 99))
    h.events.append(Event(3, "return", 1, "read", 1, 42))
    h.events.append(Event(4, "return", 2, "write", 1, 99))
    # 读与写并发，但初值 0 且并发写只写 99 ⇒ 读到 42 不可能线性化
    assert not linearizable(h.events)


class _NoopQuorum:
    node_id = "r1"

    def campaign(self, last_lsn, *, fence_path=None, lease_path=None, lease_ttl=10.0):
        return 1


def _read(db: Database, key: int) -> int:
    rows = db.execute_one(f"SELECT v FROM kv WHERE k = {key}").rows
    return rows[0][0] if rows else 0


def test_primary_replica_failover_history_linearizable(tmp_path):
    """主库写 → 双副本读 → 换主后继续写/读，整段历史线性一致。"""
    primary = Database(tmp_path / "primary", checkpoint_wal_bytes=0)
    primary.execute_one("CREATE TABLE kv (k INT PRIMARY KEY, v INT)")
    r1 = Replica.bootstrap(primary, tmp_path / "r1")
    r2 = Replica.bootstrap(primary, tmp_path / "r2")
    h = History()
    try:
        for v in (1, 2, 3):
            h.record("write", 1, lambda value=v: primary.execute_one(
                f"INSERT INTO kv VALUES (1, {value}) ON CONFLICT(k) DO UPDATE SET v = excluded.v"
            ), value=v)
            for r in (r1, r2):
                assert r.apply_from_primary(primary) >= 0
                got = h.record("read", 1, lambda rep=r: _read(rep.db, 1))
                assert got == v

        # 模拟换主：旧主停止写入，r1 提升后继续接受写入
        r1.promote_with_quorum(
            _NoopQuorum(),
            lease_path=tmp_path / "lease.json",
            lease_ttl=30,
        )
        for v in (4, 5):
            h.record("write", 1, lambda value=v: r1.execute_one(
                f"INSERT INTO kv VALUES (1, {value}) ON CONFLICT(k) DO UPDATE SET v = excluded.v"
            ), value=v)
            got = h.record("read", 1, lambda: _read(r1.db, 1))
            assert got == v

        assert linearizable(h.events)
        # 负向对照：把最后一读篡改成换主前的旧值，checker 必须拒绝
        tampered = list(h.events)
        last_read = max(i for i, e in enumerate(tampered) if e.op == "read")
        tampered[last_read] = Event(tampered[last_read].t, "return", tampered[last_read].op_id, "read", 1, 1)
        assert not linearizable(tampered)
    finally:
        r1.close()
        r2.close()
        primary.close()


def test_concurrent_multi_writer_history_linearizable(tmp_path):
    """多写者并发写主库、多读者并发读主库与副本，整段历史线性一致。"""
    primary = Database(tmp_path / "primary", checkpoint_wal_bytes=0)
    primary.execute_one("CREATE TABLE kv (k INT PRIMARY KEY, v INT)")
    r1 = Replica.bootstrap(primary, tmp_path / "r1")
    h = History()
    try:
        def write(key, value):
            h.record("write", key, lambda: primary.execute_one(
                f"INSERT INTO kv VALUES ({key}, {value}) ON CONFLICT(k) DO UPDATE SET v = excluded.v"
            ), value=value)

        def read_primary(key):
            h.record("read", key, lambda: _read(primary, key))

        def read_replica(key):
            # apply 放在被测读区间内：保证调用前已确认的写都进入副本。
            h.record("read", key, lambda: (
                r1.apply_from_primary(primary), _read(r1.db, key)
            )[1])

        jobs = [
            *(lambda w=w: (write(1, w * 2 + 1), write(1, w * 2 + 2)) for w in range(3)),
            lambda: (write(2, 101), write(2, 102)),
            lambda: (read_primary(1), read_primary(2)),
            lambda: (read_primary(2), read_primary(1)),
            lambda: (read_replica(1), read_replica(2)),
        ]
        with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
            for fut in [pool.submit(job) for job in jobs]:
                fut.result()

        invokes = [e.t for e in h.events if e.kind == "invoke"]
        returns = [e.t for e in h.events if e.kind == "return"]
        assert max(invokes) > min(returns), "测试必须产生重叠的并发操作区间"
        by_id: dict[int, list[Event]] = {}
        for ev in h.events:
            by_id.setdefault(ev.op_id, []).append(ev)
        writes = [v for v in by_id.values() if v[0].op == "write"]
        assert any(
            a[0].t < b[0].t < a[1].t for a in writes for b in writes
        ), "测试必须产生至少一对重叠的并发写"
        assert linearizable(h.events)

        # 负向对照：全历史结束后读到从未写入的值，checker 必须拒绝
        t = max(h._clock, max(returns)) + 1
        op_id = max(e.op_id for e in h.events) + 1
        tampered = list(h.events) + [
            Event(t, "invoke", op_id, "read", 1),
            Event(t + 1, "return", op_id, "read", 1, 9999),
        ]
        assert not linearizable(tampered)
    finally:
        r1.close()
        primary.close()


def test_partition_concurrent_campaign_fenced_history_linearizable(tmp_path):
    """网络分区 + 两候选并发换主：多数派只选出一位新主，旧主写入被围栏拒绝。

    把旧主与仲裁节点 n0 一同隔离，剩下 n1/n2 构成两票多数派；r2 与 r3
    同时发起竞选。两个候选若同步重试会互相抬高任期、持续撞票（分票活锁），
    生产靠选举看门狗的随机超时（``base * uniform(1.0, 1.35)``）错开，这里
    用随机退避模拟；高任期最终覆盖低任期，共享 fence 让可写主库恰好剩一个。
    被接受的写/读历史送进实时偏序 checker，旧主和落选者的写入均不进历史。
    """
    primary = Database(tmp_path / "primary", checkpoint_wal_bytes=0)
    primary.execute_one("CREATE TABLE kv (k INT PRIMARY KEY, v INT)")
    server = None
    nodes = []
    replicas = []
    try:
        server = WALServer(primary).start()
        nodes = [
            QuorumNode(f"n{i}", state_path=tmp_path / f"n{i}.vote.json", timeout=0.2).start()
            for i in range(3)
        ]
        peers = {n.node_id: (n.host, n.port) for n in nodes}
        for node in nodes:
            node.peers = {p: a for p, a in peers.items() if p != node.node_id}

        r1, r2, r3 = [
            Replica.bootstrap_from_server(
                server.host, server.port, tmp_path / f"r{i}"
            )
            for i in (1, 2, 3)
        ]
        replicas = [r1, r2, r3]
        fence_path = tmp_path / "fence.json"
        h = History()

        # 初始主库 r1 由 n0 投票提升，并持有共享 fence。
        r1.promote_with_quorum(
            nodes[0],
            fence_path=fence_path,
            lease_keeper_auto=False,
            heartbeat_interval=0.05,
        )
        h.record("write", 1, lambda: r1.execute_one(
            "INSERT INTO kv VALUES (1, 10) ON CONFLICT(k) DO UPDATE SET v = excluded.v"
        ), value=10)
        assert h.record("read", 1, lambda: _read(r1.db, 1)) == 10
        for r, node in ((r2, nodes[1]), (r3, nodes[2])):
            r.apply_from_primary(r1.db)
            r.attach_quorum(node)
            assert _read(r.db, 1) == 10

        # 分区：旧主的心跳与 n0 一并失联，n1/n2 仍可形成多数派。
        assert r1._heartbeat is not None
        r1._heartbeat.stop()
        nodes[0].stop()

        def campaign(rep, node, jitter):
            # 并发竞选会撞票（两边各自升任期、互相拒票）；生产里由
            # 选举看门狗的随机超时错开，这里用不同量级的抖动模拟两位候选
            # 定时器不同步。胜者产生更高任期后，败者的预投票会被更高任期
            # 拒绝，因此允许落选，只要求多数派最终选出一位主库。
            rng = random.Random(int(jitter))
            time.sleep(rng.uniform(0.0, 0.1) * jitter)
            errors = []
            for attempt in range(20):
                try:
                    rep.promote_with_quorum(
                        node,
                        fence_path=fence_path,
                        lease_keeper_auto=False,
                    )
                    return True
                except (NotSupportedError, QuorumUnavailableError) as exc:
                    errors.append(str(exc))
                    time.sleep(rng.uniform(0.05, 0.20) * jitter * (attempt + 1))
            return errors[-1] if errors else "未发起竞选"

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(
                lambda pair: campaign(*pair),
                ((r2, nodes[1], 1.0), (r3, nodes[2], 2.0)),
            ))
        assert any(result is True for result in results), (
            f"并发候选在退避重试后均未选出任期：{results}"
        )

        # 更高任期覆盖较低任期：最终只有一位候选的写入能通过共享 fence。
        def try_write(rep, value):
            try:
                rep.execute_one(
                    f"INSERT INTO kv VALUES (1, {value}) ON CONFLICT(k) DO UPDATE SET v = excluded.v"
                )
                h.record("write", 1, lambda: None, value=value)
                return True
            except NotSupportedError:
                return False

        accepted = [r for r in (r2, r3) if try_write(r, 98 if r is r2 else 20)]
        assert len(accepted) == 1, "围栏必须让并发换主后的可写主库恰好剩一个"
        winner = accepted[0]
        # 旧主（分区侧）与任期被覆盖的候选都被围栏拒绝，不能污染历史。
        with pytest.raises(NotSupportedError, match="围栏|fence|只读"):
            r1.execute_one("INSERT INTO kv VALUES (1, 99) ON CONFLICT(k) DO UPDATE SET v = excluded.v")
        assert h.record("read", 1, lambda: _read(winner.db, 1)) == (
            98 if winner is r2 else 20
        )
        assert linearizable(h.events)

        # 负向对照：读到被围栏拒绝的旧主写入值，checker 必须拒绝。
        t = max(h._clock, max(e.t for e in h.events)) + 1
        op_id = max(e.op_id for e in h.events) + 1
        tampered = list(h.events) + [
            Event(t, "invoke", op_id, "read", 1),
            Event(t + 1, "return", op_id, "read", 1, 99),
        ]
        assert not linearizable(tampered)
    finally:
        for r in reversed(replicas):
            r.close()
        for node in reversed(nodes):
            node.stop()
        if server is not None:
            server.stop()
        primary.close()
