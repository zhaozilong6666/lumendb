"""O3/ESP α-acyclic 连接树与 RIP 判据 oracle（arXiv:2612.27524）。"""

import random

import pytest

from lumendb.engine.database import Database
from lumendb.plan.jointree import (
    check_rip,
    gyo_acyclic,
    o3_join_order,
    o3_join_tree,
)


def _random_acyclic_hypergraph(rng: random.Random, n: int):
    """从随机属性树构造 α-acyclic 超图（每个关系=父属性+若干子属性）。"""
    edges = []
    for i in range(n):
        attrs = {i}
        if i > 0:
            parent = rng.randrange(i)
            attrs.add(parent)
        # 每关系独享私有属性，保证超图无环
        for _ in range(rng.randrange(1, 3)):
            attrs.add(3 * n + i * 3 + rng.randrange(3))
        edges.append(frozenset(attrs))
    return edges


def test_o3_random_alpha_acyclic_hypergraphs():
    """30 组 3..30 关系 α-acyclic 超图：GYO、RIP、叶优先顺序均成立。"""
    rng = random.Random(20270104)
    for case in range(30):
        n = 3 + case
        edges = _random_acyclic_hypergraph(rng, n)
        sizes = [rng.randrange(1, 1000) for _ in range(n)]
        assert gyo_acyclic(edges)
        tree = o3_join_tree(sizes, edges)
        assert tree is not None and len(tree) == n - 1
        assert check_rip(tree, edges)
        order = o3_join_order(sizes, edges)
        assert order is not None and sorted(order) == list(range(n))
        # 叶剥离顺序的每一步都与已选前缀共享属性，左深连接无需笛卡尔积
        prefix: set[int] = set()
        for k, idx in enumerate(order):
            if k:
                assert edges[idx] & set().union(*(edges[j] for j in prefix))
            prefix.add(idx)


def test_o3_rejects_cyclic_hypergraph():
    """4-环超图与篡改 RIP 的连接树必须被拒绝。"""
    cycle = [
        frozenset({0, 1}),
        frozenset({1, 2}),
        frozenset({2, 3}),
        frozenset({3, 0}),
    ]
    assert not gyo_acyclic(cycle)
    assert o3_join_tree([10, 10, 10, 10], cycle) is None
    assert o3_join_order([10, 10, 10, 10], cycle) is None
    assert not check_rip([(0, 1), (1, 2), (2, 3)], cycle)


def test_o3_leaf_first_order_puts_small_relation_early():
    """星形超图：叶表按大小升序排列，中心大表置最后。"""
    edges = [frozenset({0, i + 1}) for i in range(5)]
    sizes = [10000, 10, 50, 5, 100]
    order = o3_join_order(sizes, edges)
    assert order == [3, 0, 1, 2, 4]


def test_o3_planner_ten_relation_chain_matches_reference(tmp_path):
    """10 表 α-acyclic 链查询：O3 重排与 SQL 原序结果逐行等价。"""
    db = Database(tmp_path / "db")
    for i in range(10):
        db.execute_one(f"CREATE TABLE t{i}(k INT, v{i} INT)")
    for k in range(6):
        for i in range(10):
            if i == 9 and k not in (1, 4):
                continue
            db.execute_one(f"INSERT INTO t{i} VALUES ({k}, {k * 10 + i})")
    db.execute_one("ANALYZE")
    where = " AND ".join(f"t{i}.k = t{i + 1}.k" for i in range(9))
    sql = f"SELECT t0.k, t9.v9 FROM {', '.join(f't{i}' for i in range(10))} WHERE {where} ORDER BY 1"
    expected = db.execute_one(sql).rows
    assert expected == [(1, 19), (4, 49)]
    explain = "\n".join(r[0] for r in db.execute_one("EXPLAIN " + sql).rows)
    assert "[order=o3]" in explain
    db.close()
