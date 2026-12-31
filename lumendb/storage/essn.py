"""ESSN 扩展串行安全网提交时判据（arXiv:2511.22956）。

文献依据：Kitazawa, A., Ito, C., Yoshida, Y., & Shioi, T. (2025).
*Extended Serial Safety Net: A Refined Serializability Criterion for
Multiversion Concurrency Control*. arXiv:2511.22956。

在已知全序 KTO ``σ`` 与 VF/VO 对齐的前提下，MVSG 中只有 rw 反依赖可产生
后向边。ESSN 为每笔事务计算：

    π(t) = min({π(u) | t →_b u} ∪ {σ(t)})          (Eq.7)
    ξ(t) = max({π(u) | u →_f t} ∪ {−∞})            (Eq.8)

提交时若 ``π(t) ≤ ξ(t)`` 则中止（Eq.9）。相比 SSN 的 ``η(t)=max σ(u)``，
因 ``ξ(t) ≤ η(t)``（Lemma 5）而严格放宽误杀，同时仍保证 MVSR。
"""

from __future__ import annotations

from dataclasses import dataclass

from .cvrules import MVHistory

NEG_INF = float("-inf")


@dataclass(frozen=True)
class Edge:
    src: str
    dst: str
    kind: str  # wr / ww / rw
    forward: bool


def build_mvsg(h: MVHistory, kto: dict[str, int]) -> list[Edge]:
    """按 MVSG 三条构造规则生成依赖边，并用 KTO 标注前/后向。"""
    edges: list[Edge] = []

    def add(src: str, dst: str, kind: str):
        if src != dst:
            edges.append(Edge(src, dst, kind, kto[src] < kto[dst]))

    for (item, reader), writer in h.vf.items():
        add(writer, reader, "wr")
        chain = h.version_order.get(item, [h.initial_writer])
        try:
            pos = chain.index(writer)
        except ValueError:
            continue
        # rw：读到 x_j 后，所有更晚版本的写者与读者构成反依赖
        for later in chain[pos + 1:]:
            add(reader, later, "rw")
    # ww：逐项版本链上每对相邻版本写者（独立于读事件）
    for chain in h.version_order.values():
        for before, after in zip(chain, chain[1:]):
            add(before, after, "ww")
    return edges


def aligned_with_kto(h: MVHistory, kto: dict[str, int]) -> bool:
    """检查 VF 与 VO 是否都与 KTO 对齐。"""
    for (item, reader), writer in h.vf.items():
        if kto[writer] > kto[reader]:
            return False
        chain = h.version_order.get(item, [h.initial_writer])
        if writer not in chain:
            return False
    for chain in h.version_order.values():
        for before, after in zip(chain, chain[1:]):
            if kto[before] >= kto[after]:
                return False
    return True


def _compute_pi(
    edges: list[Edge], kto: dict[str, int], tids: set[str]
) -> dict[str, int]:
    """按 Eq.(7) 求每个事务的 π 值（沿后向边闭包取最小 σ）。"""
    back: dict[str, list[str]] = {t: [] for t in tids}
    for e in edges:
        if not e.forward:
            back[e.src].append(e.dst)
    memo: dict[str, int] = {}

    def pi(t: str, stack: frozenset[str]) -> int:
        if t in memo:
            return memo[t]
        best = kto[t]
        for u in back.get(t, ()):
            if u in stack:
                continue  # 已有环时不再递归，仍由 ESSN 排除条件拦下
            best = min(best, pi(u, stack | {t}))
        memo[t] = best
        return best

    for t in tids:
        pi(t, frozenset())
    return memo


def essn_evaluate(
    h: MVHistory, kto: dict[str, int], tid: str
) -> tuple[bool, int, float, float]:
    """返回 ``(safe, pi, xi, eta)``；safe=True 表示允许提交。"""
    if not aligned_with_kto(h, kto):
        raise ValueError("VF/VO 与 KTO 未对齐，不能应用 ESSN")
    tids = h.transactions()
    edges = build_mvsg(h, kto)
    pi = _compute_pi(edges, kto, tids)
    fwd_in = [e.src for e in edges if e.forward and e.dst == tid]
    xi = max((pi[u] for u in fwd_in), default=NEG_INF)
    eta = max((kto[u] for u in fwd_in), default=NEG_INF)
    return pi[tid] > xi, pi[tid], xi, eta


def ssn_evaluate(
    h: MVHistory, kto: dict[str, int], tid: str
) -> tuple[bool, int, float]:
    """SSN 对照判据：``π(t) > η(t)`` 才允许提交。"""
    if not aligned_with_kto(h, kto):
        raise ValueError("VF/VO 与 KTO 未对齐，不能应用 SSN")
    tids = h.transactions()
    edges = build_mvsg(h, kto)
    pi = _compute_pi(edges, kto, tids)
    fwd_in = [e.src for e in edges if e.forward and e.dst == tid]
    eta = max((kto[u] for u in fwd_in), default=NEG_INF)
    return pi[tid] > eta, pi[tid], eta
