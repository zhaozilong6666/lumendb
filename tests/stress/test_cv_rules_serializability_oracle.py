"""CV-Rules 显式事务序与 MVSG 无环性差分 oracle（arXiv:2606.25409）。"""

import random

import pytest

from lumendb.storage.cvrules import (
    MVHistory,
    check_cv_rules,
    cv_forced_edges,
    find_cv_order,
)
from tests.stress.test_snapshot_isolation_graph_oracle import (
    INITIAL,
    Event,
    History,
    analyze,
)

ITEMS = ("r1", "r2")


def _mvh(h: History, initial: dict[str, object]) -> MVHistory:
    """从带唯一写值的历史推导版本函数 vf 与写者集合。"""
    committed = h.committed()
    writers = {item: {"t0"} for item in initial}
    versions = {item: [(0, "t0", initial[item])] for item in initial}
    version_order = {item: ["t0"] for item in initial}
    for e in h.events:
        if e.kind == "write" and e.tid in committed:
            writers[e.item].add(e.tid)
            versions[e.item].append((h.commit_seq(e.tid), e.tid, e.value))
    for item in versions:
        versions[item].sort()
        version_order[item] = [wtid for _cs, wtid, _val in versions[item]]

    vf: dict[tuple[str, str], str] = {}
    for e in h.events:
        if e.kind != "read" or e.tid not in committed:
            continue
        b = h.begin_seq(e.tid)
        # 先找快照可见版本；再找本事务自身写入（读己之写）
        writer = None
        for cs, wtid, wval in versions[e.item]:
            if cs <= b and wval == e.value:
                writer = wtid
        if writer is None:
            for cs, wtid, wval in versions[e.item]:
                if wtid == e.tid and wval == e.value:
                    writer = wtid
        assert writer is not None, ("读值没有可追溯写者", e)
        vf[(e.item, e.tid)] = writer
    return MVHistory(
        initial_writer="t0", vf=vf, writers=writers, version_order=version_order
    )


def _serializable_under_mvsg(h: History, initial: dict[str, object]) -> bool:
    graph = analyze(h, initial)
    edges = graph["ww"] | graph["wr"] | graph["rw"]
    # analyze 的环检测只过滤端点在 committed 中；t0 无环边，可直接使用
    return not _has_cycle(h.committed(), edges)


def _has_cycle(nodes, edges):
    adj = {n: [] for n in nodes}
    indeg = {n: 0 for n in nodes}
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


def _random_history(rng: random.Random, n_tx: int) -> tuple[History, dict[str, object]]:
    """随机多版本 SI 历史：每笔写赋予唯一值，保证 vf 无歧义。"""
    initial = {item: INITIAL for item in ITEMS}
    h = History()
    seq = 0
    counter = [100]
    # 构造合法的 begin/commit 交错序列（每笔 begin 必早于自身 commit）
    tids = [f"t{i + 1}" for i in range(n_tx)]
    not_begun = set(tids)
    active: list[str] = []
    done: set[str] = set()
    while not_begun or active:
        if not_begun and (not active or rng.random() < 0.55):
            tid = rng.choice(sorted(not_begun))
            not_begun.remove(tid)
            active.append(tid)
            seq += 1
            h.events.append(Event(tid=tid, kind="begin", seq=seq))
        else:
            tid = rng.choice(sorted(active))
            active.remove(tid)
            done.add(tid)
            seq += 1
            h.events.append(Event(tid=tid, kind="commit", seq=seq))
    # 为每个事务生成读写：读值按 SI 快照决定（可能故意注入陈旧读以测试拒绝路径）
    begin_seq = {e.tid: e.seq for e in h.events if e.kind == "begin"}
    commit_seq = {e.tid: e.seq for e in h.events if e.kind == "commit"}
    writes = []
    for tid in sorted(begin_seq):
        for item in ITEMS:
            if rng.random() < 0.55:
                counter[0] += 1
                val = counter[0]
                writes.append((commit_seq[tid], tid, item, val))
                h.events.append(Event(tid=tid, kind="write", item=item, value=val))
    writes.sort()
    for tid in sorted(begin_seq):
        b = begin_seq[tid]
        for item in ITEMS:
            if rng.random() < 0.65:
                expected = initial[item]
                for cs, _wtid, witem, wval in writes:
                    if witem == item and cs <= b:
                        expected = wval
                h.events.append(Event(tid=tid, kind="read", item=item, value=expected))
    # 事件按发生顺序重排（begin -> 读/写 -> commit）
    ordered = []
    for tid in [e.tid for e in h.events if e.kind == "begin"]:
        ordered.append(Event(tid=tid, kind="begin", seq=begin_seq[tid]))
    body = [e for e in h.events if e.kind in ("read", "write")]
    ordered.extend(body)
    for tid in [e.tid for e in h.events if e.kind == "commit"]:
        ordered.append(Event(tid=tid, kind="commit", seq=commit_seq[tid]))
    h.events = ordered
    return h, initial


def test_cv_rules_matches_mvsg_on_random_histories():
    """100 组随机历史：存在 CV 序 ⟺ MVSG 无环，且序满足 C/V 判据。"""
    rng = random.Random(20270103)
    serializable = 0
    for case in range(100):
        h, initial = _random_history(rng, 3 + case % 3)
        mvh = _mvh(h, initial)
        order = find_cv_order(mvh)
        mvsg_ok = _serializable_under_mvsg(h, initial)
        assert (order is not None) == mvsg_ok, case
        if order is not None:
            serializable += 1
            assert check_cv_rules(mvh, order)
            assert order["t0"] == min(order.values())
            for (item, reader), writer in mvh.vf.items():
                assert order[writer] <= order[reader]
    assert 10 < serializable < 90


def test_cv_rules_negative_controls():
    """合成 C-rule 与 V-rule 违例，必须判为不可串行化。"""
    # C-rule 环：t2 读 t3 的版本、t3 读 t2 的版本，因果前驱互锁
    c_bad = MVHistory(
        vf={("x", "t2"): "t3", ("x", "t3"): "t2"},
        writers={"x": {"t0", "t2", "t3"}},
    )
    assert find_cv_order(c_bad) is None
    assert cv_forced_edges(c_bad) == {("t3", "t2"), ("t2", "t3")}

    # V-rule：t2 读 t0 的版本，但 t3 的写插在 t0 与 t2 之间
    v_bad = MVHistory(
        vf={("x", "t1"): "t0", ("x", "t2"): "t0"},
        writers={"x": {"t0", "t1", "t2", "t3"}},
    )
    # t1 与 t3 谁先谁后均需检查；此处所有写者都在，存在插入冲突
    assert find_cv_order(v_bad) is None

    # 正例：t3 在 t2 之后写，不插在 t0 与 t2 之间
    v_ok = MVHistory(
        vf={("x", "t1"): "t0", ("x", "t2"): "t0"},
        writers={"x": {"t0", "t3"}},
        version_order={"x": ["t0", "t3"]},
    )
    assert find_cv_order(v_ok) is not None


def test_cv_rules_rejects_g1c_and_writeskew_cycles():
    """G1c / 写偏斜环必须无 CV 序；无环 SI 历史必须给出见证。"""
    # 写偏斜：t1 读 t0 的 r2 写 r1，t2 读 t0 的 r1 写 r2
    skew = MVHistory(
        vf={("r2", "t1"): "t0", ("r1", "t2"): "t0"},
        writers={"r1": {"t0", "t1"}, "r2": {"t0", "t2"}},
        version_order={"r1": ["t0", "t1"], "r2": ["t0", "t2"]},
    )
    assert find_cv_order(skew) is None
    # 可串行化：t2 读到了 t1 写入的 r1
    serial = MVHistory(
        vf={("r2", "t1"): "t0", ("r1", "t2"): "t1"},
        writers={"r1": {"t0", "t1"}, "r2": {"t0", "t2"}},
        version_order={"r1": ["t0", "t1"], "r2": ["t0", "t2"]},
    )
    order = find_cv_order(serial)
    assert order is not None and order["t1"] < order["t2"]
