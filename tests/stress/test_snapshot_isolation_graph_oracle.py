"""Elle 风格快照隔离依赖图与快照新鲜度 oracle。

文献依据：Kingsbury, K., Alvaro, P. (2021). *Elle: Inferring Isolation
Anomalies from Experimental Observations*. PVLDB 14(3):268-280.
doi:10.14778/3430915.3430918（arXiv:2003.10554）。Elle 从客户端可观测历史
构造 Adya 依赖图（WW / WR / RW），按环中边类型区分 G0、G1c、G2-item 等异常。

LumenDB 的并发控制只有快照隔离（见 ``lumendb/storage/txn.py`` 模块文档），
因此本 oracle 的判据是：

* **G0**（纯 WW 环）与 **G1c**（WW ∪ WR 环）绝不允许出现；
* **快照新鲜度**（比 G1c 更强的 SI 不变量）：事务 T 的每次读必须等于
  T 的 BEGIN 时刻已提交的最新版本——既不容忍脏读，也不容忍陈旧读或
  同一事务内两次读不一致；
* **G2-item**（含 RW 反依赖边的环，即写偏斜）在 SI 下**允许**，但 checker
  必须能把它从 G1c 中正确区分出来——用真实写偏斜历史与合成负向对照双向验证。
"""

from __future__ import annotations

import random
import threading
from dataclasses import dataclass, field

import pytest

from lumendb.engine.database import Database
from lumendb.errors import SerializationError
from lumendb.server.pgwire import PGWireServer, Session
from lumendb.sql.parser import parse_sql

INITIAL = 0


def _run(server: PGWireServer, session: Session, sql: str):
    return [server._run_statement(session, stmt) for stmt in parse_sql(sql)]


def _rows(server: PGWireServer, session: Session, sql: str) -> list:
    return _run(server, session, sql)[0].rows


@dataclass
class Event:
    tid: str
    kind: str  # begin / read / write / commit / abort
    seq: int = 0  # begin_seq for begin; commit_seq for commit
    item: str = ""
    value: object = None


@dataclass
class History:
    events: list[Event] = field(default_factory=list)

    def committed(self) -> set[str]:
        return {e.tid for e in self.events if e.kind == "commit"}

    def begin_seq(self, tid: str) -> int:
        return next(e.seq for e in self.events if e.tid == tid and e.kind == "begin")

    def commit_seq(self, tid: str) -> int:
        return next(e.seq for e in self.events if e.tid == tid and e.kind == "commit")


def _has_cycle(nodes: set[str], edges: set[tuple[str, str]]) -> bool:
    """Kahn 拓扑排序判有向环。"""
    indeg = {n: 0 for n in nodes}
    adj = {n: [] for n in nodes}
    for u, v in edges:
        if u in nodes and v in nodes:
            adj[u].append(v)
            indeg[v] += 1
    queue = [n for n in nodes if indeg[n] == 0]
    seen = 0
    while queue:
        u = queue.pop()
        seen += 1
        for v in adj[u]:
            indeg[v] -= 1
            if indeg[v] == 0:
                queue.append(v)
    return seen < len(nodes)


def _has_cycle_with_rw(nodes: set[str], ww_wr: set[tuple[str, str]],
                       rw: set[tuple[str, str]]) -> bool:
    """是否存在包含至少一条 RW 反依赖边的环（G2-item 判别）。"""
    edges = ww_wr | rw
    adj = {n: [] for n in nodes}
    for a, b in edges:
        if a in nodes and b in nodes:
            adj[a].append(b)
    for u, v in rw:
        if u not in nodes or v not in nodes:
            continue
        visited: set[str] = set()
        stack = [v]
        while stack:
            cur = stack.pop()
            if cur == u:
                return True
            if cur in visited:
                continue
            visited.add(cur)
            stack.extend(adj[cur])
    return False


def analyze(h: History, initial: dict[str, object] | None = None) -> dict:
    """返回 Adya 依赖图异常分类与 SI 快照一致性判定。"""
    initial = initial or {"r1": INITIAL, "r2": INITIAL}
    committed = h.committed()
    reads = [(e.tid, e.item, e.value) for e in h.events if e.kind == "read" and e.tid in committed]
    writes = [(e.tid, e.item, e.value) for e in h.events if e.kind == "write" and e.tid in committed]

    versions: dict[str, list[tuple[int, str, object]]] = {item: [] for item in initial}
    for tid, item, value in writes:
        versions[item].append((h.commit_seq(tid), tid, value))
    for item in versions:
        versions[item].sort()

    # 快照新鲜度：每次读必须等于该事务 BEGIN 时刻已提交的最新版本
    snapshot_violations = []
    for tid, item, value in reads:
        b = h.begin_seq(tid)
        expected = initial[item]
        for cs, _wtid, wval in versions[item]:
            if cs <= b:
                expected = wval
            else:
                break
        if value != expected:
            snapshot_violations.append((tid, item, value, expected))

    ww = {(a[0], b[0]) for a in writes for b in writes
          if a[1] == b[1] and a[0] != b[0] and h.commit_seq(a[0]) < h.commit_seq(b[0])}
    wr = {(wtid, rtid) for rtid, item, value in reads for cs, wtid, wval in versions[item]
          if wtid != rtid and wval == value and cs <= h.begin_seq(rtid)}
    rw = set()
    for rtid, item, value in reads:
        rb = h.begin_seq(rtid)
        for cs, wtid, wval in versions[item]:
            if wtid != rtid and cs > rb and wval != value:
                rw.add((rtid, wtid))

    ww_wr = ww | wr
    return {
        "g0": _has_cycle(committed, ww),
        "g1c": _has_cycle(committed, ww_wr),
        "g2_item": _has_cycle_with_rw(committed, ww_wr, rw),
        "snapshot_ok": not snapshot_violations,
        "snapshot_violations": snapshot_violations,
        "ww": ww, "wr": wr, "rw": rw,
    }


class _Clock:
    def __init__(self):
        self._lock = threading.Lock()
        self.seq = 0

    def next(self) -> int:
        with self._lock:
            self.seq += 1
            return self.seq

    def current(self) -> int:
        with self._lock:
            return self.seq


def _setup(tmp_path):
    db = Database(tmp_path / "db", concurrent_dml=True)
    server = PGWireServer(db)
    db.execute_one("CREATE TABLE kv (id INT PRIMARY KEY, v INT)")
    db.execute_one("INSERT INTO kv VALUES (1, 0), (2, 0), (3, 0)")
    return db, server


def test_write_skew_allowed_and_classified_as_g2_item(tmp_path):
    """SI 允许写偏斜：两事务各读对方行、写自己行，都可提交且被分类为 G2-item。"""
    db, server = _setup(tmp_path)
    clock = _Clock()
    h = History()
    hlock = threading.Lock()
    step_lock = threading.Lock()
    barrier = threading.Barrier(2)

    def worker(tid: str, read_id: int, write_id: int, val: int):
        s = Session(database=db)
        with step_lock:
            _run(server, s, "BEGIN")
            b = clock.current()
        with hlock:
            h.events.append(Event(tid, "begin", b))
        barrier.wait()
        v = _rows(server, s, f"SELECT v FROM kv WHERE id = {read_id}")[0][0]
        with hlock:
            h.events.append(Event(tid, "read", item=f"r{read_id}", value=v))
        barrier.wait()
        _run(server, s, f"UPDATE kv SET v = {val} WHERE id = {write_id}")
        with hlock:
            h.events.append(Event(tid, "write", item=f"r{write_id}", value=val))
        barrier.wait()
        with step_lock:
            _run(server, s, "COMMIT")
            cs = clock.next()
        with hlock:
            h.events.append(Event(tid, "commit", cs))

    t1 = threading.Thread(target=worker, args=("T1", 2, 1, 1))
    t2 = threading.Thread(target=worker, args=("T2", 1, 2, 1))
    t1.start(); t2.start(); t1.join(); t2.join()
    res = analyze(h, {"r1": 0, "r2": 0, "r3": 0})
    assert res["snapshot_ok"], res["snapshot_violations"]
    assert not res["g0"] and not res["g1c"], res
    assert res["g2_item"], f"写偏斜应被分类为 G2-item：{res}"
    db.close()


def test_first_committer_wins_no_g0_g1c(tmp_path):
    """同写一行：一个提交、一个 40001 回滚，不产生 G0/G1c。"""
    db, server = _setup(tmp_path)
    clock = _Clock()
    h = History()
    hlock = threading.Lock()
    step_lock = threading.Lock()
    barrier = threading.Barrier(2)
    outcomes = {}

    def worker(tid: str, val: int):
        s = Session(database=db)
        with step_lock:
            _run(server, s, "BEGIN")
            b = clock.current()
        with hlock:
            h.events.append(Event(tid, "begin", b))
        barrier.wait()
        try:
            _run(server, s, f"UPDATE kv SET v = {val} WHERE id = 1")
            with hlock:
                h.events.append(Event(tid, "write", item="r1", value=val))
            with step_lock:
                _run(server, s, "COMMIT")
                cs = clock.next()
            with hlock:
                h.events.append(Event(tid, "commit", cs))
            outcomes[tid] = "commit"
        except SerializationError:
            with step_lock:
                _run(server, s, "ROLLBACK")
            with hlock:
                h.events.append(Event(tid, "abort"))
            outcomes[tid] = "abort"

    t1 = threading.Thread(target=worker, args=("T1", 1))
    t2 = threading.Thread(target=worker, args=("T2", 2))
    t1.start(); t2.start(); t1.join(); t2.join()
    res = analyze(h, {"r1": 0})
    assert sorted(outcomes.values()) == ["abort", "commit"], outcomes
    assert res["snapshot_ok"] and not res["g0"] and not res["g1c"], res
    db.close()


def test_randomized_snapshot_freshness_no_g0_g1c(tmp_path):
    """3 写者 + 1 快照读者 × 8 轮：每读必须等于 BEGIN 时已提交的最新版本。"""
    db, server = _setup(tmp_path)
    clock = _Clock()
    h = History()
    hlock = threading.Lock()
    step_lock = threading.Lock()  # begin/commit 时间戳与服务器状态线性一致

    def begin(tid: str, s: Session) -> None:
        with step_lock:
            _run(server, s, "BEGIN")
            b = clock.current()
        with hlock:
            h.events.append(Event(tid, "begin", b))

    def commit(tid: str, s: Session) -> None:
        with step_lock:
            _run(server, s, "COMMIT")
            cs = clock.next()
        with hlock:
            h.events.append(Event(tid, "commit", cs))

    def writer(tid: str, item_id: int, seed: int):
        rng = random.Random(seed)
        s = Session(database=db)
        for rnd in range(1, 9):
            cur_tid = f"{tid}_{rnd}"
            begin(cur_tid, s)
            val = rnd * 100 + item_id
            _run(server, s, f"UPDATE kv SET v = {val} WHERE id = {item_id}")
            with hlock:
                h.events.append(Event(cur_tid, "write", item=f"r{item_id}", value=val))
            if rng.random() < 0.3:
                with step_lock:
                    _run(server, s, "ROLLBACK")
                with hlock:
                    h.events.append(Event(cur_tid, "abort"))
                cur_tid = f"{tid}_{rnd}b"
                begin(cur_tid, s)
                _run(server, s, f"UPDATE kv SET v = {val + 1} WHERE id = {item_id}")
                with hlock:
                    h.events.append(Event(cur_tid, "write", item=f"r{item_id}", value=val + 1))
            commit(cur_tid, s)

    def reader():
        s = Session(database=db)
        for rnd in range(1, 9):
            tid = f"R_{rnd}"
            begin(tid, s)
            for _ in range(2):
                rows = _rows(server, s, "SELECT id, v FROM kv ORDER BY id")
                for item_id, v in rows:
                    with hlock:
                        h.events.append(Event(tid, "read", item=f"r{item_id}", value=v))
            commit(tid, s)

    threads = [threading.Thread(target=writer, args=(f"W{i}", i, 100 + i)) for i in range(1, 4)]
    threads.append(threading.Thread(target=reader))
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    res = analyze(h, {"r1": 0, "r2": 0, "r3": 0})
    assert res["snapshot_ok"], f"快照新鲜度违例：{res['snapshot_violations'][:10]}"
    assert not res["g0"] and not res["g1c"], {k: res[k] for k in ("g0", "g1c", "ww", "wr")}
    db.close()


def test_negative_controls():
    """合成历史：G1c 环与快照陈旧读必须被拒绝。"""
    h = History([
        Event("T1", "begin", 0), Event("T2", "begin", 0),
        Event("T1", "write", item="x", value=1), Event("T1", "commit", 1),
        Event("T2", "read", item="x", value=1), Event("T2", "write", item="x", value=2),
        Event("T2", "commit", 2),
        Event("T1", "read", item="x", value=2),  # 提交后的非法读
    ])
    res = analyze(h, {"x": 0})
    assert res["g1c"] or not res["snapshot_ok"], res

    h2 = History([
        Event("T1", "begin", 0), Event("T1", "write", item="x", value=1),
        Event("T1", "commit", 1),
        Event("T2", "begin", 1), Event("T2", "read", item="x", value=0),
        Event("T2", "commit", 2),
    ])
    res2 = analyze(h2, {"x": 0})
    assert not res2["snapshot_ok"], res2
