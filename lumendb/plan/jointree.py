"""α-acyclic 超图连接树与 O3 线性时间排序（arXiv:2612.27524）。

文献依据：Luo, Z., Van den Broeck, W., Hoffmeister, S., & Wang, Y. R.
(2026). *Optimal Optimization of Optimal Joins*. arXiv:2612.27524。

α-acyclic 自然连接存在满足运行交性质（RIP）的连接树，使 Yannakakis
实例最优执行时间为线性。O3 / ESP 表明按估算表大小升序构造连接树即可在
线性时间内得到与二次时间 LargestRoot 等价的树：小表置叶尽早过滤，大表
靠根。本模块提供纯算法层：GYO α-acyclicity 判定、RIP 校验、最大共享
属性生成树与叶优先连接顺序；执行器仍沿用既有左深哈希连接。
"""

from __future__ import annotations

from collections import deque
from typing import Sequence


def gyo_acyclic(edges: Sequence[frozenset[int]]) -> bool:
    """Graham–Yu–Ozsoyoglu (GYO) 归约判定 α-acyclicity。"""
    remaining = [frozenset(e) for e in edges if e]
    while remaining:
        # 1) 删除被其它超边包含的边
        reduced = []
        for i, e in enumerate(remaining):
            if any(i != j and e <= other for j, other in enumerate(remaining)):
                continue
            reduced.append(e)
        remaining = reduced
        if not remaining:
            break
        # 2) 删除只出现在至多一条边中的顶点
        counts: dict[int, int] = {}
        for e in remaining:
            for v in e:
                counts[v] = counts.get(v, 0) + 1
        singles = {v for v, c in counts.items() if c <= 1}
        if not singles:
            return False
        remaining = [e - singles for e in remaining if e - singles]
    return True


def check_rip(
    tree: Sequence[tuple[int, int]], edges: Sequence[frozenset[int]]
) -> bool:
    """校验运行交性质：每个属性所在的关系在树中构成连通子树。"""
    n = len(edges)
    if len(tree) != max(0, n - 1):
        return False
    adj: list[list[int]] = [[] for _ in range(n)]
    for u, v in tree:
        if u == v or not (0 <= u < n and 0 <= v < n):
            return False
        adj[u].append(v)
        adj[v].append(u)
    # 树必须连通
    if n > 1:
        seen = {0}
        queue = deque([0])
        while queue:
            u = queue.popleft()
            for v in adj[u]:
                if v not in seen:
                    seen.add(v)
                    queue.append(v)
        if len(seen) != n:
            return False
    vars_by_node: dict[int, list[int]] = {}
    for i, e in enumerate(edges):
        for v in e:
            vars_by_node.setdefault(v, []).append(i)
    for nodes in vars_by_node.values():
        if len(nodes) <= 1:
            continue
        target = set(nodes)
        seen = {nodes[0]}
        queue = deque([nodes[0]])
        while queue:
            u = queue.popleft()
            for v in adj[u]:
                if v in target and v not in seen:
                    seen.add(v)
                    queue.append(v)
        if seen != target:
            return False
    return True


def o3_join_tree(
    sizes: Sequence[int], edges: Sequence[frozenset[int]]
) -> list[tuple[int, int]] | None:
    """按 O3 小表优先原则构造 α-acyclic 连接树；cyclic 时返回 None。"""
    n = len(edges)
    if n == 0:
        return []
    if n == 1:
        return []
    if not gyo_acyclic(edges):
        return None
    # 最大共享属性生成树：共享属性越多越优先，同权时小表优先做叶；
    # 对 α-acyclic 超图，该生成树满足 RIP。
    candidates = []
    for i in range(n):
        for j in range(i + 1, n):
            shared = len(edges[i] & edges[j])
            if shared:
                # 同共享属性数时优先连接大表，使大表靠根、小表留作叶
                candidates.append((-shared, -max(sizes[i], sizes[j]), min(sizes[i], sizes[j]), i, j))
    candidates.sort()
    parent = list(range(n))

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    tree: list[tuple[int, int]] = []
    for _neg_shared, _hi, _lo, i, j in candidates:
        ri, rj = find(i), find(j)
        if ri != rj:
            parent[ri] = rj
            tree.append((i, j))
    if not check_rip(tree, edges):
        return None
    return tree


def o3_join_order(sizes: Sequence[int], edges: Sequence[frozenset[int]]) -> list[int] | None:
    """把 O3 连接树转成叶优先的左深连接顺序；cyclic 时返回 None。"""
    tree = o3_join_tree(sizes, edges)
    if tree is None:
        return None
    n = len(edges)
    if n <= 1:
        return list(range(n))
    adj: list[list[int]] = [[] for _ in range(n)]
    for u, v in tree:
        adj[u].append(v)
        adj[v].append(u)
    # 以最小表为遍历起点做 BFS：每一步都与已选前缀共享属性（无笛卡尔积），
    # 且优先访问小表，让小表尽早进入左深连接作为 build side。
    root = min(range(n), key=lambda i: (sizes[i], i))
    visited = {root}
    bfs = [root]
    queue = deque([root])
    while queue:
        u = queue.popleft()
        for v in sorted(adj[u], key=lambda i: (sizes[i], i)):
            if v not in visited:
                visited.add(v)
                bfs.append(v)
                queue.append(v)
    if len(bfs) != n:
        return None
    return bfs
