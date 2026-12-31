"""ESSN 提交时排除判据与 MVSG 无环性 oracle（arXiv:2511.22956）。"""

import random

from lumendb.storage.cvrules import MVHistory, find_cv_order
from lumendb.storage.essn import (
    aligned_with_kto,
    build_mvsg,
    essn_evaluate,
    ssn_evaluate,
)
from tests.stress.test_cv_rules_serializability_oracle import _mvh, _random_history
from tests.stress.test_snapshot_isolation_graph_oracle import analyze


def _kto_from_commits(h):
    commits = sorted(
        (e.seq, e.tid) for e in h.events if e.kind == "commit"
    )
    return {"t0": 0, **{tid: i + 1 for i, (_seq, tid) in enumerate(commits)}}


def _acyclic(nodes, edges) -> bool:
    adj = {n: [] for n in nodes}
    indeg = {n: 0 for n in nodes}
    for e in edges:
        if e.src in nodes and e.dst in nodes:
            adj[e.src].append(e.dst)
            indeg[e.dst] += 1
    queue = [n for n in nodes if indeg[n] == 0]
    seen = 0
    while queue:
        u = queue.pop()
        seen += 1
        for v in adj[u]:
            indeg[v] -= 1
            if indeg[v] == 0:
                queue.append(v)
    return seen == len(nodes)


def test_essn_soundness_and_lemma5_on_random_histories():
    """200 组随机历史：ESSN 全放行 ⟹ MVSG 无环；且 ξ ≤ η 恒成立。"""
    rng = random.Random(20270105)
    accepted = 0
    for case in range(200):
        h, initial = _random_history(rng, 2 + case % 5)
        mvh = _mvh(h, initial)
        kto = _kto_from_commits(h)
        assert aligned_with_kto(mvh, kto)
        tids = h.committed()
        # 无读写事务在 MVSG 中无边，不触发排除判据
        active = tids & mvh.transactions()
        verdicts = {t: essn_evaluate(mvh, kto, t) for t in active}
        for t, (_safe, _pi, xi, eta) in verdicts.items():
            assert xi <= eta, (case, t, xi, eta)
        if all(safe for safe, _pi, _xi, _eta in verdicts.values()):
            accepted += 1
            edges = build_mvsg(mvh, kto)
            assert _acyclic(tids, edges), (case, edges)
            assert find_cv_order(mvh) is not None, case
            graph = analyze(h, initial)
            assert not graph["g1c"] and not graph["g2_item"]
    assert 20 < accepted < 180


def test_essn_strictly_subsumes_ssn_anti_pivot():
    """论文 Example 1 反枢轴：SSN 误杀 t4，ESSN 放行且 MVSG 无环。"""
    # M1 = w1(x1) w2(y2) r3(x0) c1 r4(y0) c2 r3(z0) c3 w4(z4) c4
    h = MVHistory(
        initial_writer="t0",
        vf={("x", "t3"): "t0", ("y", "t4"): "t0", ("z", "t3"): "t0"},
        writers={
            "x": {"t0", "t1"},
            "y": {"t0", "t2"},
            "z": {"t0", "t4"},
        },
        version_order={
            "x": ["t0", "t1"],
            "y": ["t0", "t2"],
            "z": ["t0", "t4"],
        },
    )
    kto = {"t0": 0, "t1": 1, "t2": 2, "t3": 3, "t4": 4}
    assert aligned_with_kto(h, kto)
    ssn_safe, pi_ssn, eta = ssn_evaluate(h, kto, "t4")
    safe, pi, xi, _eta = essn_evaluate(h, kto, "t4")
    assert (pi_ssn, eta) == (2, 3)
    assert not ssn_safe
    assert (pi, xi) == (2, 1)
    assert safe
    assert _acyclic({"t1", "t2", "t3", "t4"}, build_mvsg(h, kto))


def test_essn_negative_controls():
    """负向对照：写偏斜环必须被 ESSN 拒绝；misaligned VO 必须被前置条件拒绝。"""
    # 经典写偏斜：t1 读 r2 写 r1，t2 读 r1 写 r2，KTO=提交序
    skew = MVHistory(
        vf={("r2", "t1"): "t0", ("r1", "t2"): "t0"},
        writers={"r1": {"t0", "t1"}, "r2": {"t0", "t2"}},
        version_order={"r1": ["t0", "t1"], "r2": ["t0", "t2"]},
    )
    kto = {"t0": 0, "t1": 1, "t2": 2}
    assert aligned_with_kto(skew, kto)
    # t2 读 t0 的 r1，但 t1 写 r1 在后 → back edge t2→b t1，π(t2)=1
    # η(t2)=σ(t1)=1，π≤η ⇒ SSN 中止；ESSN 亦必须中止
    assert not ssn_evaluate(skew, kto, "t2")[0]
    assert not essn_evaluate(skew, kto, "t2")[0]

    # 反转 VO 使版本序与 KTO 不对齐 → ESSN 必须拒绝运行
    bad_vo = MVHistory(
        vf={("x", "t2"): "t1"},
        writers={"x": {"t0", "t1", "t2"}},
        version_order={"x": ["t2", "t0", "t1"]},
    )
    assert not aligned_with_kto(bad_vo, kto)
    try:
        essn_evaluate(bad_vo, kto, "t2")
        raise AssertionError("未对齐时必须抛错")
    except ValueError:
        pass
