"""基数估算与代价模型。

这一层刻意不碰执行器，只回答三个问题：

* 一个节点大概输出多少行；
* 一次连接大概花多少 CPU；
* 哈希连接应该把哪一侧作为 build side。

估算值用于后续的连接顺序枚举和 EXPLAIN。当前执行器仍按 SQL 书写顺序构造
连接，因此这里的结果不会改变查询语义。所有函数都对输入做下限保护，避免
出现 0 行估算导致代价比较失真。
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Optional, Sequence

#: 没有任何统计时的默认基数。派生表、未分析的 CTE 先用这个值。
DEFAULT_ROWS = 100.0
MIN_ROWS = 1.0

#: 单列等值谓词的选择率。多个等值键会相乘，并限制在 [MIN_SELECTIVITY, 1]。
EQ_SELECTIVITY = 0.1
#: 连接等值键联合选择率的保守下限（无列统计时的兜底）。
MIN_SELECTIVITY = 0.01
#: 单表谓词过滤/索引访问的估计下限。ANALYZE 得到的高 NDV 等值选择率
#: （如 20000 行唯一列 = 1/20000）不应被连接兜底的 0.01 截断，否则
#: 冷启动点查会被高估 200× 并触发假计划质量告警；行数另有 ≥1 的下限保护。
MIN_PREDICATE_SELECTIVITY = 1e-6
RANGE_SELECTIVITY = 0.33
OTHER_SELECTIVITY = 0.5

#: 索引回堆在大表上的随机 IO 惩罚上限（相对顺序读的倍数）；小表按表规模
#: 缩放。命中行数占大比例时索引会输给全表扫描，这时优化器应当选顺序扫描。
INDEX_FETCH_FACTOR = 4.0
#: 等值连接选择率下限（ANALYZE 得到的高 NDV 连接键不该被 0.01 兜底截断）。
MIN_JOIN_SELECTIVITY = 1e-6
#: 索引维护写放大的单列单位代价（与 ``scan_estimate`` 的索引扫描 CPU 系数
#: 一致）：给定 ``churn`` 行修改与 ``k`` 列索引键，what-if 索引收益估算按
#: ``churn × k × INDEX_WRITE_UNIT_COST`` 扣减写放大，与 plan.total 同量纲。
INDEX_WRITE_UNIT_COST = 0.2


@dataclass(frozen=True)
class CostEstimate:
    """一个计划节点的估算结果。"""

    rows: float
    cpu: float
    #: ``stats`` / ``default`` / ``derived``，用于 EXPLAIN 标注置信度。
    confidence: str = "default"
    #: ``nested_loop`` / ``hash`` / ``scan`` / ``filter``，用于可读输出。
    algorithm: str = "scan"
    #: EXPLAIN 里展示“为什么选这个访问路径/放弃别的路径”的一句话。
    reason: str = ""

    @property
    def total(self) -> float:
        """行数 + CPU 的简单加权，供连接顺序枚举比较。"""
        return self.rows + self.cpu


def _positive(value: float) -> float:
    return max(float(value), MIN_ROWS)


def scan_estimate(
    row_count_hint: int, *, indexed: bool = False, reason: str = ""
) -> CostEstimate:
    """基表扫描估算。

    ``row_count_hint`` 由堆表在插入/删除时维护，0 是合法的空表，因此统一
    下限为 1 行；索引扫描的 CPU 系数更低。
    """
    rows = _positive(row_count_hint)
    cpu = rows * (0.2 if indexed else 1.0)
    return CostEstimate(
        rows=rows,
        cpu=cpu,
        confidence="stats",
        algorithm="scan",
        reason=reason,
    )


def unknown_estimate(*, confidence: str = "default") -> CostEstimate:
    """派生表/未统计数据源的保守估算。"""
    return CostEstimate(rows=DEFAULT_ROWS, cpu=DEFAULT_ROWS, confidence=confidence)


def filter_estimate(
    child: CostEstimate,
    selectivity: float = OTHER_SELECTIVITY,
    *,
    reason: str = "",
) -> CostEstimate:
    """过滤估算；选择率限制在 ``[MIN_PREDICATE_SELECTIVITY, 1]``。"""
    selectivity = min(max(float(selectivity), MIN_PREDICATE_SELECTIVITY), 1.0)
    rows = _positive(child.rows * selectivity)
    return CostEstimate(
        rows=rows,
        cpu=child.cpu + rows,
        confidence=child.confidence,
        algorithm="filter",
        reason=reason,
    )


def index_access_estimate(
    base: CostEstimate,
    selectivity: float,
    *,
    algorithm: str,
    reason: str = "",
    probes: int = 1,
) -> CostEstimate:
    """索引访问路径的代价：``probes`` 次 B+ 树下降 + 命中行逐行回堆。

    树高按 B+ 树扇出 100 估（``log_100(rows)``），回堆按 ``INDEX_FETCH_FACTOR``
    加权。``probes`` 用于 ``IN (v1, v2, ...)`` 这类一次查询做多次点查的场景：
    每个值付一次树下降，命中行合起来才按回堆代价算。调用方拿它与同选择率
    下的 ``filter_estimate(base, ...)``（顺序扫描 + 过滤）比 ``total``。
    """
    selectivity = min(max(float(selectivity), MIN_PREDICATE_SELECTIVITY), 1.0)
    rows = _positive(base.rows * selectivity)
    # B+ 树典型扇出在 100 量级，树高因此是 log_N / log_100，而非 log2。
    probe = math.log(max(base.rows, 10.0), 100.0) * max(1, int(probes))
    # 回表成本随表规模增长：小表几乎都落在同一个缓冲页里，大表才会真正
    # 跨页随机 IO。上限 INDEX_FETCH_FACTOR 封住超大表的惩罚。
    fetch = min(INDEX_FETCH_FACTOR, max(0.5, math.log10(max(base.rows, 1.0))))
    cpu = probe + rows * fetch
    return CostEstimate(
        rows=rows,
        cpu=cpu,
        confidence=base.confidence,
        algorithm=algorithm,
        reason=reason,
    )


def equality_selectivity(keys: int) -> float:
    """多个等值键的联合选择率，下限 ``MIN_SELECTIVITY``。"""
    if keys <= 0:
        return 1.0
    return max(MIN_SELECTIVITY, EQ_SELECTIVITY**keys)


def join_equality_selectivity(
    keys: int, ndv_pairs: Optional[Sequence[tuple[int, int]]] = None
) -> float:
    """等值连接选择率：有 ANALYZE 列统计时按 ``1/max(ndv_l, ndv_r)`` 估。

    固定 0.1/键 + 0.01 下限对唯一连接键高估 10×（假告警/错选连接顺序），
    对低 NDV 连接键又低估 20×。有列统计时按标准包含假设用两侧较大 NDV
    取倒数，多键连乘并夹在 ``[MIN_JOIN_SELECTIVITY, 1]``；无统计时退回旧式。
    """
    if keys <= 0:
        return 1.0
    if not ndv_pairs:
        return equality_selectivity(keys)
    sel = 1.0
    for left_ndv, right_ndv in ndv_pairs:
        sel /= max(1.0, float(max(left_ndv, right_ndv)))
    return max(MIN_JOIN_SELECTIVITY, min(1.0, sel))


def project_estimate(child: CostEstimate, *, width: int = 1) -> CostEstimate:
    """投影/表达式求值估算；行数不变，CPU 按输出宽度增加。"""
    return CostEstimate(
        rows=child.rows,
        cpu=child.cpu + child.rows * max(1, width) * 0.1,
        confidence=child.confidence,
        algorithm="project",
    )


def sort_estimate(child: CostEstimate, *, keys: int = 1) -> CostEstimate:
    """排序估算；CPU 按 ``n log n`` 增长，行数不变。"""
    rows = child.rows
    # rows 为 0 时 log 无意义；用 2 作为下限只影响空输入的 CPU 估算。
    comparisons = rows * math.log2(max(rows, 2.0)) * max(1, keys)
    return CostEstimate(
        rows=rows,
        cpu=child.cpu + comparisons,
        confidence=child.confidence,
        algorithm="sort",
    )


def limit_estimate(
    child: CostEstimate, *, limit: Optional[int], offset: int = 0
) -> CostEstimate:
    """LIMIT/OFFSET 估算；输出行数允许为 0，但不会为负。"""
    available = max(0.0, child.rows - max(0, offset))
    rows = available if limit is None else min(available, max(0, limit))
    return CostEstimate(
        rows=max(0.0, rows),
        cpu=child.cpu + rows,
        confidence=child.confidence,
        algorithm="limit",
    )


def aggregate_estimate(child: CostEstimate, *, groups: int = 1) -> CostEstimate:
    """聚合估算。

    无分组时固定输出 1 行；有分组时没有列统计，使用 ``sqrt(输入行数)``
    作为分组数的保守估计。CPU 至少覆盖扫描输入的代价。
    """
    rows = 1.0 if groups <= 1 else max(1.0, math.sqrt(child.rows))
    return CostEstimate(
        rows=rows,
        cpu=child.cpu + child.rows,
        confidence=child.confidence if groups <= 1 else "derived",
        algorithm="aggregate",
    )


def distinct_estimate(child: CostEstimate) -> CostEstimate:
    """去重估算；没有列统计时按 90% 输入行数保守估计。"""
    return CostEstimate(
        rows=max(1.0, child.rows * 0.9),
        cpu=child.cpu + child.rows,
        confidence=child.confidence,
        algorithm="distinct",
    )


def setop_estimate(
    left: CostEstimate, right: CostEstimate, *, distinct: bool = False
) -> CostEstimate:
    """集合运算估算；``UNION ALL`` 直接相加，去重形态再乘 0.9。"""
    rows = left.rows + right.rows
    if distinct:
        rows *= 0.9
    return CostEstimate(
        rows=max(1.0, rows),
        cpu=left.cpu + right.cpu + rows,
        confidence=(
            left.confidence if left.confidence == right.confidence else "derived"
        ),
        algorithm="setop",
    )


def join_estimate(
    left: CostEstimate,
    right: CostEstimate,
    *,
    equi_keys: int = 0,
    build_side: str = "right",
    ndv_pairs: Optional[Sequence[tuple[int, int]]] = None,
    selectivity_scale: float = 1.0,
) -> CostEstimate:
    """连接估算。

    有等值键时优先哈希连接：代价是两侧行数之和；没有等值键时只能嵌套循环，
    代价是两侧行数之积。输出行数按等值键选择率计算，并下限为 1。
    ``reason`` 把这条选择写进 EXPLAIN，避免只看到 HashJoin 却不知道
    为什么没有走嵌套循环、build 又是哪一侧。
    """
    if equi_keys > 0:
        sel = join_equality_selectivity(equi_keys, ndv_pairs)
        if selectivity_scale != 1.0:
            sel = max(MIN_JOIN_SELECTIVITY, min(1.0, sel * selectivity_scale))
        rows = _positive(left.rows * right.rows * sel)
        cpu = left.cpu + right.cpu + left.rows + right.rows
        algorithm = "hash"
        reason = f"哈希连接：{equi_keys} 个等值键；build={build_side}"
        if ndv_pairs:
            reason += "；NDV 感知选择率"
        if selectivity_scale != 1.0:
            reason += f"；连接反馈×{selectivity_scale:.2f}"
    else:
        rows = _positive(left.rows * right.rows)
        cpu = left.cpu + right.cpu + left.rows * right.rows
        algorithm = "nested_loop"
        reason = "嵌套循环：没有等值连接键"
    confidence = (
        left.confidence
        if left.confidence == right.confidence
        else "derived"
    )
    return CostEstimate(
        rows=rows,
        cpu=cpu,
        confidence=confidence,
        algorithm=algorithm,
        reason=reason,
    )


def choose_build_side(left: CostEstimate, right: CostEstimate) -> str:
    """哈希连接选择较小的 build side；相等时保持右侧，保持现有习惯。"""
    return "left" if left.rows < right.rows else "right"


def join_size_lower_bound(
    column_stats: Sequence[object], *, integer_keys: bool = True
) -> int:
    """可证明的同键连接基数下界（xBound 硬 ℓ₀ + 重排 + 最小度界）。

    文献依据：Stoian et al., *The Case for Cardinality Lower Bounds*
    (arXiv:2601.13117) 的 Eq.(5)/(6) 与 Ineq.(2)。输入是同一连接键上
    各表**全量 ANALYZE** 的列统计（需提供 ``n_distinct``、``min_value``、
    ``max_value``、``min_freq``；抽样统计或浮点键直接返回 0，保守不放宽）。

    证明要点：

    1. 令 ``U`` 为所有表键域并集的上界，即整数 zonemap 跨度
       ``max(max_i) - min(min_i) + 1``。由并集界，公共键数
        ``m = |∩ K_i| >= Σ|K_i| - (n-1)|U| >= Σ n_distinct_i - (n-1) span``。
       每个公共键在每张表至少出现 1 行，所以连接行数 ``>= m``。
    2. 任取其中 m 个公共键；第 i 张表在每个键上的频次都 ``>= min_freq_i``，
       故这些键贡献的连接行数 ``>= m · Π min_freq_i``。
    3. 对其中两张表取各自 m 个最小度，按重排不等式（升序 × 降序）得到
       ``Σ a_asc[i] · b_desc[i]``，再乘以其余各表的 ``min_freq``；这就是
       任意键对齐下连接行数的严格下界（xBound Fig.3 / Ineq.1）。

    两者同时成立，取最大值即为严格下界。它只被用作估算的**下裁剪**，
    不改变实际执行语义。
    """
    n = len(column_stats)
    if n < 2 or not integer_keys:
        return 0
    mins = []
    maxs = []
    distinct_sum = 0
    min_deg_product = 1
    prefixes = []
    for stats in column_stats:
        nd = getattr(stats, "n_distinct", 0)
        lo = getattr(stats, "min_value", None)
        hi = getattr(stats, "max_value", None)
        mf = getattr(stats, "min_freq", 0)
        # ANALYZE 把数值型 min/max 存成 float；只接受可精确转整数的边界，
        # 非整数浮点键无法用整数跨度界定域大小，保守返回 0。
        try:
            if isinstance(lo, bool) or isinstance(hi, bool):
                return 0
            lo_i, hi_i = int(lo), int(hi)
            if float(lo) != lo_i or float(hi) != hi_i:
                return 0
        except (TypeError, ValueError, OverflowError):
            return 0
        if (
            not isinstance(nd, int) or nd <= 0
            or not isinstance(mf, int) or mf <= 0
            or lo_i > hi_i
        ):
            return 0
        mins.append(lo_i)
        maxs.append(hi_i)
        distinct_sum += nd
        min_deg_product *= mf
        prefixes.append(getattr(stats, "degree_prefix", []))
    span = max(maxs) - min(mins) + 1
    overlap = max(0, distinct_sum - (n - 1) * span)
    if overlap <= 0:
        return 0
    bound = max(overlap, overlap * min_deg_product)
    # 重排下界：挑两条覆盖 overlap 的最短度前缀（升序）；其余表用 min_freq。
    valid = [
        (idx, p) for idx, p in enumerate(prefixes)
        if len(p) >= overlap
        and all(isinstance(v, int) and not isinstance(v, bool) and v > 0 for v in p[:overlap])
        and all(p[i] <= p[i + 1] for i in range(overlap - 1))
    ]
    if len(valid) >= 2:
        valid.sort(key=lambda item: len(item[1]))
        (i1, p1), (i2, p2) = valid[0], valid[1]
        asc, desc_prefix = p1[:overlap], p2[:overlap]
        others = 1
        for idx, stats in enumerate(column_stats):
            if idx not in (i1, i2):
                others *= getattr(stats, "min_freq", 1)
        rearranged = sum(asc[i] * desc_prefix[overlap - 1 - i] for i in range(overlap))
        bound = max(bound, rearranged * others)
    return bound


def _ceil_sqrt_int(value: int) -> int:
    """精确整数 ceil(sqrt(value))，避免浮点舍入破坏上界保证。"""
    root = math.isqrt(value)
    return root if root * root == value else root + 1


def partbound_join_upper_bound(
    column_stats: Sequence[object], *, integer_keys: bool = True
) -> int | None:
    """共享哈希分区上的可证明同键连接基数上界（PartBound Eq.2 特例）。

    文献依据：He et al., *PartBound: Optimizing Shared Partitions for
    Cardinality Bounds* (arXiv:2612.45119) 的 Eq.(2)/(3) 与 §3.2。

    所有列按同一个确定性键哈希 ``h(x) = (x % K)`` 划分到 K 个共享组，
    每组保存 ``(rows, l2_sq, max_freq)``；组边界只依赖键本身，因此跨表
    一致。对任意同键内连接，在每组上先对前两列用 Cauchy–Schwarz，
    其余列用组最大频次 ℓ∞，求和得到严格上界：

        N <= Σ_G ceil_sqrt(l2_1(G) · l2_2(G)) · Π_{k>=3} max_freq_k(G)

    抽样统计、缺统计或非整数键返回 None（保守不裁剪）。
    """
    n = len(column_stats)
    if n < 2 or not integer_keys:
        return None
    groups_list: list[list[list[int]]] = []
    for stats in column_stats:
        groups = getattr(stats, "part_groups", [])
        if not isinstance(groups, list) or len(groups) != 8:
            return None
        if any(
            not isinstance(g, (list, tuple))
            or len(g) != 3
            or any(
                isinstance(v, bool) or not isinstance(v, int) or v < 0
                for v in g
            )
            for g in groups
        ):
            return None
        groups_list.append([list(g) for g in groups])
    total = 0
    for i in range(8):
        g0, g1 = groups_list[0][i], groups_list[1][i]
        term = _ceil_sqrt_int(g0[1] * g1[1])
        for stats in groups_list[2:]:
            term *= stats[i][2]
        total += term
    return total
