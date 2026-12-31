"""CV-Rules：显式事务序下的多版本可串行化判据（arXiv:2606.25409）。

文献依据：Hoshino, T., Mitsunari, S., Kambayashi, T., Kurosawa, T., &
Nakazono, S. (2026). *CV-Rules: Serializability Verification of Concurrency
Control Protocols via Explicit Transaction Ordering*. arXiv:2606.25409。

以版本函数 ``vf(x, t_i) = t_j`` 表示事务 t_i 读取项 x 时所用的版本由 t_j
写入，并令初始化事务 t0 为最小元素。可串行化当且仅当存在显式事务全序 ≺
同时满足：

* C-rule（因果）：``vf(x, t_i) = t_j ⇒ t_j ≺ t_i``（读到的版本必须先于读者）；
* V-rule（视图一致）：若 ``t_k`` 也是 x 的写者且 ``t_k ∉ {t_i, t_j}``，
  则 ``t_k ≺ t_j ∨ t_i ≺ t_k``（不能有写者插在数据源与读者之间）。

与 Adya MVSG 无环性等价，但给出可审计的显式序见证 ``≺``。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from itertools import permutations


@dataclass
class MVHistory:
    """多版本历史的版本函数表示（与具体并发控制协议解耦）。"""

    initial_writer: str = "t0"
    #: (item, reader_tid) -> writer_tid，即 vf(x, t_i)
    vf: dict[tuple[str, str], str] = field(default_factory=dict)
    #: item -> 所有写者（含 initial_writer）
    writers: dict[str, set[str]] = field(default_factory=dict)
    #: item -> 版本顺序（按写入/提交先后排列，含 initial_writer）
    version_order: dict[str, list[str]] = field(default_factory=dict)

    def transactions(self) -> set[str]:
        tids = {self.initial_writer}
        for writer in self.vf.values():
            tids.add(writer)
        for reader in (r for _x, r in self.vf):
            tids.add(reader)
        for ws in self.writers.values():
            tids.update(ws)
        return tids


def check_cv_rules(h: MVHistory, order: dict[str, int]) -> bool:
    """检查给定显式事务序是否满足 C-rule 与 V-rule。"""
    tids = h.transactions()
    if set(order) != tids or len(set(order.values())) != len(tids):
        return False
    if order[h.initial_writer] != min(order.values()):
        return False
    # C-rule 的写写部分：版本顺序必须与显式事务序一致
    for chain in h.version_order.values():
        for before, after in zip(chain, chain[1:]):
            if order[before] >= order[after]:
                return False
    for (item, reader), writer in h.vf.items():
        # C-rule：数据源不得晚于读者；相等只允许读自身写入
        if order[writer] > order[reader]:
            return False
        # V-rule：任何竞争写者不得插在 writer 与 reader 之间
        for other in h.writers.get(item, ()):
            if other in (reader, writer):
                continue
            if not (order[other] < order[writer] or order[reader] < order[other]):
                return False
    return True


def find_cv_order(
    h: MVHistory, *, max_transactions: int = 8
) -> dict[str, int] | None:
    """求满足 CV-Rules 的显式事务序；不存在则返回 None。"""
    tids = h.transactions()
    if len(tids) > max_transactions:
        return None
    others = sorted(tids - {h.initial_writer})
    for perm in permutations(others):
        order = {h.initial_writer: 0}
        for i, tid in enumerate(perm, start=1):
            order[tid] = i
        if check_cv_rules(h, order):
            return order
    return None


def cv_forced_edges(h: MVHistory) -> set[tuple[str, str]]:
    """C-rule 强制的前驱边集合 ``(writer, reader)``（不含自环）。"""
    return {
        (writer, reader)
        for (item, reader), writer in h.vf.items()
        if writer != reader
    }
