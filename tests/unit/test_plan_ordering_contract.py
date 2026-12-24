"""计划节点顺序能力的形式化契约测试。

依据 Ba & Rigger (PACMMOD 2024, doi:10.1145/3654991) 与 Kossmann 等
(VLDB J 2021, doi:10.1007/s00778-021-00676-3)：优化器改写必须建立在
可验证的物理属性之上。LumenDB 的 ``delivered_ordering`` /
``request_ordering`` 是"能否省掉 Sort"的唯一判据，契约见
``lumendb/plan/nodes.py:93-108``：

1. 返回值必须是 0..len(wanted) 的前缀长度；
2. 只有返回值等于 len(wanted) 时节点才允许切换输出顺序，否则必须保持原状
   （绑定器看到前缀不足会补 Sort，半途改序会直接产出错误结果）；
3. 接受请求后 ``delivered_ordering()`` 必须覆盖该 wanted 前缀。

本测试直接对节点契约做穷举属性检查，不依赖具体 SQL 形状。
"""

from __future__ import annotations

import itertools

import pytest

from lumendb.plan import nodes as N
from lumendb.plan.nodes import match_ordering


COLS = ("a", "b", "c")


def _wanted_prefixes():
    """1–3 列、升降序组合的请求序列。"""
    for length in (1, 2, 3):
        for cols in itertools.permutations(COLS, length):
            for desc in itertools.product((False, True), repeat=length):
                yield tuple(zip(cols, desc))


def _concrete_nodes():
    """覆盖所有可提顺序请求的节点形态。"""
    indexed = N.IndexRange(index_columns=("a", "b"), index_name="ix_ab")
    return [
        N.Scan(),
        N.Values(),
        N.Join(),
        N.Sort(),
        N.Limit(),
        N.IndexLookup(index_columns=("a", "b")),
        indexed,
        N.IndexInLookup(index_columns=("a", "b"), keys=((1, 2), (3, 4))),
        N.Filter(child=indexed),
        N.Project(child=indexed),
        N.Distinct(child=indexed),
        N.Window(child=indexed),
        N.Aggregate(child=indexed, group_columns=("a", "b")),
        N.Aggregate(child=indexed, group_columns=()),
    ]


def _snapshot_tree(node: N.PlanNode):
    """记录整棵计划树的可变字段，便于逐次 wanted 之间复位。"""
    return [(n, vars(n).copy()) for n in [node, *node.children()]]


@pytest.mark.parametrize("node", _concrete_nodes(), ids=lambda n: type(n).__name__)
def test_request_ordering_contract(node: N.PlanNode):
    """对每种节点穷举 wanted：返回值合法、拒绝时零副作用、接受后声明一致。"""
    for wanted in _wanted_prefixes():
        before = _snapshot_tree(node)
        matched = node.request_ordering(wanted)
        assert 0 <= matched <= len(wanted)
        if matched < len(wanted):
            assert all(vars(n) == snap for n, snap in before), (
                f"{type(node).__name__} 拒绝 {wanted} 时仍改动了状态"
            )
        else:
            assert match_ordering(node.delivered_ordering(), wanted) == len(wanted), (
                f"{type(node).__name__} 接受 {wanted} 后 delivered_ordering 不一致"
            )
        for n, snap in before:
            n.__dict__.update(snap)


@pytest.mark.parametrize("cls", [N.Scan, N.Values, N.Join, N.Sort, N.Limit])
def test_conservative_nodes_claim_no_order(cls):
    node = cls()
    assert node.delivered_ordering() == ()
    for wanted in _wanted_prefixes():
        assert node.request_ordering(wanted) == 0


@pytest.mark.parametrize(
    "wrapper",
    [N.Filter, N.Project, N.Distinct, N.Window],
    ids=lambda c: c.__name__,
)
def test_passthrough_nodes_preserve_child_order(wrapper):
    child = N.IndexRange(index_columns=("a", "b"), index_name="ix_ab")
    node = wrapper(child=child)
    assert node.delivered_ordering() == (("a", False), ("b", False))
    wanted = (("a", False), ("b", False))
    assert node.request_ordering(wanted) == 2
    assert child.order_by_prefix == 2
    assert node.delivered_ordering() == wanted


def test_index_nodes_accept_only_supported_directions():
    for cls in (N.IndexLookup, N.IndexRange):
        ascending = cls(index_columns=("a", "b"))
        assert ascending.request_ordering((("a", False), ("b", False))) == 2
        assert ascending.order_by_prefix == 2
        assert ascending.request_ordering((("a", True),)) == 0
        assert ascending.order_by_prefix == 2  # 拒绝请求不撤销既有成功改写

        partial = cls(index_columns=("a", "b"))
        assert partial.request_ordering((("a", False), ("b", False), ("c", False))) == 0
        assert partial.order_by_prefix == 0

    in_lookup = N.IndexInLookup(index_columns=("a", "b"), keys=((1, 2), (3, 4)))
    assert in_lookup.delivered_ordering() == ()  # 未接受请求前不声明顺序
    assert in_lookup.request_ordering((("a", True), ("b", True))) == 2
    assert in_lookup.order_by_reverse is True
    assert in_lookup.delivered_ordering() == (("a", True), ("b", True))
    assert in_lookup.request_ordering((("a", False), ("b", False))) == 2
    assert in_lookup.order_by_reverse is False


def test_aggregate_forwards_only_column_aligned_group_order():
    child = N.IndexRange(index_columns=("a", "b"), index_name="ix_ab")
    agg = N.Aggregate(child=child, group_columns=("a", "b"))
    assert agg.request_ordering((("a", False), ("b", False))) == 2
    assert child.order_by_prefix == 2
    assert agg.delivered_ordering() == (("a", False), ("b", False))

    child2 = N.IndexRange(index_columns=("a", "b"), index_name="ix_ab")
    agg2 = N.Aggregate(child=child2, group_columns=("a",))
    assert agg2.request_ordering((("a", False),)) == 1
    assert child2.order_by_prefix == 1
    assert match_ordering(agg2.delivered_ordering(), (("a", False),)) == 1

    child3 = N.IndexRange(index_columns=("a", "b"), index_name="ix_ab")
    agg3 = N.Aggregate(child=child3, group_columns=("a", "b"))
    assert agg3.request_ordering((("a", False),)) == 0
    assert child3.order_by_prefix == 0
    assert child3.order_by_prefix == 0  # 未接下请求，仅子节点声明本身有升序
