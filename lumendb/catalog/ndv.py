"""零成本 NDV 估计：仅用写入路径的虚拟分段元数据（arXiv:2603.24606）。

文献依据：Brisson, C. (2026). *Zero-Cost NDV Estimation from Columnar File
Metadata*. arXiv:2603.24606v1。

论文的两个信号与数学（本模块严格按其实现并由 oracle 验证）：
- 字典规模反演（Sec 4）：S = ndv·len + (N−nulls)·⌈log₂(ndv)⌉/8（Eq 1/2），
  Newton–Raphson 用 f′ ≈ len + (N−nulls)/(8·ndv·ln2)（Eq 3）求解；
  逐段求逆后取最大段估计（每段的字典只含段内不同值——well-spread 时
  段 ndv ≈ 全局 ndv，排序数据时低估，与论文 Table 1 一致）。
- min/max 多样性（Sec 5）：n 段的 distinct min/max 计数 m_min/m_max 作为
  隐式基数样本，反演 coupon collector 模型 E[m] = NDV·(1−e^{−n/NDV})
  （Eq 7/8/9），两方向取大；m ≥ n 时无有限解 → 记为 inf（由 Eq 13 的
  N−nulls 上界封顶——整列唯一且排序时恰好精确命中行数）。
- 分布检测器（Sec 6）：overlap_ratio（Eq 10/11）与 monotonicity（Eq 12）
  分类 sorted / pseudo-sorted / well-spread / mixed。
- 混合（Sec 7）：ndv_final = min(max(dict, minmax), N−nulls)（Eq 13），
  整数列再受 max−min+1 约束（Eq 14）。字典超阈值段按 plain 编码记账
  （Sec 4.4），其大小不携带字典信息，只作下界。

LumenDB 类比：没有 Parquet row group，用写入路径上的固定行数虚拟分段；
每段封段时记录 (rows, nulls, size, min, max)——size 按论文 Eq 1 用段内
真实不同值集合与字节长度合成，相当于 Parquet 列块的字典页+索引页未压
缩大小。所有估计只读这些元数据，零数据访问。
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Optional

__all__ = [
    "ColumnSegments",
    "Estimate",
    "classify_distribution",
    "coupon_ndv",
    "dictionary_ndv",
    "estimate_column",
    "value_len",
]

#: 虚拟分段行数（Parquet row group 的缩小类比）。
SEGMENT_ROWS = 1024
#: 字典页字节数阈值：超过即按 plain 编码记账（Sec 4.4 的 ~1MB）。
DICT_BYTES_LIMIT = 1_000_000


def value_len(value: Any) -> int:
    """值的字节长度；固定宽度类型精确，字符串按 UTF-8。未知类型返回 -1。"""
    if isinstance(value, bool):
        return 1
    if isinstance(value, int):
        return 8
    if isinstance(value, float):
        return 8
    if isinstance(value, str):
        return len(value.encode("utf-8"))
    if isinstance(value, bytes):
        return len(value)
    return -1


@dataclass
class SegmentInfo:
    """一段的元数据——估计器只见这些，不见段内数据。"""

    rows: int            # 非空行数
    nulls: int
    size: int            # S_i：字典（或 plain）未压缩字节数
    plain: bool          # 字典超阈值，按 plain 记账
    min: Any
    max: Any


@dataclass
class Estimate:
    ndv: int                       # 混合估计（Eq 13，含上界裁剪）
    distribution: str              # sorted / pseudo-sorted / well-spread / mixed
    dict_ndv: Optional[float]      # 字典反演（无可用段时 None）
    minmax_ndv: Optional[float]    # coupon 反演；m>=n 时 math.inf
    lower_bound_only: bool         # 有 plain 段时字典信号只是下界
    total_rows: int
    total_nulls: int


class ColumnSegments:
    """一列的虚拟分段收集器：写入路径 O(1) 摊销登记，封段成元数据。"""

    def __init__(self, segment_rows: int = SEGMENT_ROWS):
        self.segment_rows = max(1, int(segment_rows))
        self.segments: list[SegmentInfo] = []
        self.total_rows = 0        # 观察到的总行数（含 NULL）
        self.total_nulls = 0
        self.usable = True         # 出现不可估类型（datetime 等）即 False
        self._buffer: list = []
        self._nulls = 0

    def observe(self, value: Any) -> None:
        self.total_rows += 1
        if value is None:
            self.total_nulls += 1
            self._nulls += 1
            return
        if value_len(value) < 0:
            self.usable = False
            return
        self._buffer.append(value)
        if len(self._buffer) >= self.segment_rows:
            self._seal()

    def _seal(self) -> None:
        values = self._buffer
        self._buffer = []
        nulls = self._nulls
        self._nulls = 0
        if not values:
            return  # 纯 NULL 段没有字典信号，只保留计数
        try:
            distinct = set(values)
            lengths = [value_len(v) for v in values]
            dict_size = sum(value_len(v) for v in distinct) + len(values) * (
                math.ceil(math.log2(len(distinct))) / 8.0
            )
            plain = sum(value_len(v) for v in distinct) > DICT_BYTES_LIMIT
            size = sum(lengths) if plain else dict_size
            self.segments.append(
                SegmentInfo(
                    rows=len(values),
                    nulls=nulls,
                    size=max(1, int(round(size))),
                    plain=plain,
                    min=min(values),
                    max=max(values),
                )
            )
        except TypeError:
            self.usable = False  # 段内类型混序（如 str 与 int）不可估

    def seal_open(self) -> None:
        """把未满的当前段封段（刷新统计前调用，让尾段进入元数据）。"""
        if self._buffer:
            self._seal()


def _nr_solve(f, fprime, x0, *, lo: float, iters: int = 50) -> Optional[float]:
    """论文的 Newton–Raphson（Eq 3 / Eq 9）；发散则返回 None。"""
    x = x0
    for _ in range(iters):
        if not (x > lo):  # NaN / 越下界
            return None
        fx = f(x)
        if abs(fx) < 1e-6:
            return x
        fp = fprime(x)
        if fp <= 0:
            return None
        x = x - fx / fp
    return x if abs(f(x)) < 1e-3 else None


def _bisect_solve(f, lo: float, hi_cap: float, start: float) -> Optional[float]:
    """单调递增 f 的兜底二分；找不到正号上界返回 None。"""
    hi = start
    for _ in range(200):
        if f(hi) > 0:
            break
        hi = max(hi * 2.0, hi + 1.0)
        if hi > hi_cap:
            return None
    else:
        return None
    for _ in range(100):
        mid = (lo + hi) / 2.0
        if f(mid) > 0:
            hi = mid
        else:
            lo = mid
    return (lo + hi) / 2.0


def dictionary_ndv(segment: SegmentInfo, len_value: float) -> Optional[float]:
    """Eq 2/3：S = ndv·len + rows·⌈log₂(ndv)⌉/8 的反演（单段）。"""
    if len_value <= 0 or segment.rows <= 0:
        return None
    s = float(segment.size)

    def f(ndv: float) -> float:
        return ndv * len_value + segment.rows * math.ceil(math.log2(max(ndv, 1.0))) / 8.0 - s

    def fprime(ndv: float) -> float:
        return len_value + segment.rows / (8.0 * max(ndv, 1.0) * math.log(2))

    x0 = s / len_value  # 论文初值：假设索引开销很小
    result = _nr_solve(f, fprime, max(x0, 1.0), lo=1.0)
    if result is None:
        result = _bisect_solve(f, 1.0, 1e18, max(s / max(len_value, 1e-9), 2.0))
    return result


def coupon_ndv(n_segments: int, m: int) -> Optional[float]:
    """Eq 7/8/9：m = NDV·(1−e^{−n/NDV}) 的反演；m ≥ n 时无有限解 → None。

    None 由调用方按 Eq 13 用 N−nulls 封顶（整列唯一且分段的排序列上，
    封顶值恰好就是真值）。
    """
    if m <= 0 or n_segments <= 0:
        return None
    if m >= n_segments:
        return math.inf

    def g(ndv: float) -> float:
        return ndv * (1.0 - math.exp(-n_segments / ndv)) - m

    def gprime(ndv: float) -> float:
        return 1.0 - math.exp(-n_segments / ndv) * (1.0 + n_segments / ndv)

    x0 = max(float(m), 1.0) + n_segments  # g(x0) > 0 侧的安全起点
    result = _nr_solve(g, gprime, x0, lo=float(m))
    if result is None or result <= m:
        result = _bisect_solve(g, float(m), 1e18, x0)
    return result


def classify_distribution(segments: list[SegmentInfo]) -> str:
    """Eq 10–12：overlap_ratio + monotonicity → 布局分类。

    数值范围用论文的连续 overlap；字符串等不可减类型用「相邻区间是否
    相交」的 0/1 比值近似，monotonicity 用 min 序列的方向一致性近似
    （LumenDB 适配，数值路径与论文一致）。
    """
    n = len(segments)
    if n < 2:
        return "well-spread"
    mins = [s.min for s in segments]
    maxs = [s.max for s in segments]
    numeric = all(
        isinstance(v, (int, float)) and not isinstance(v, bool) for v in mins + maxs
    )
    if numeric:
        global_min, global_max = min(mins), max(maxs)
        total_span = global_max - global_min
        if total_span <= 0:
            return "well-spread"
        overlaps = 0.0
        for i in range(n - 1):
            overlaps += max(0.0, min(maxs[i], maxs[i + 1]) - max(mins[i], mins[i + 1]))
        overlap_ratio = overlaps / total_span
        mids = [(mins[i] + maxs[i]) / 2.0 for i in range(n)]
    else:
        touching = sum(
            1 for i in range(n - 1) if not (maxs[i] < mins[i + 1] or maxs[i + 1] < mins[i])
        )
        overlap_ratio = touching / (n - 1)
        mids = mins  # 字符串近似：用 min 序列的方向性
    if numeric:
        deltas = [mids[i + 1] - mids[i] for i in range(n - 1)]
        changes = sum(1 for i in range(len(deltas) - 1) if deltas[i] * deltas[i + 1] < 0)
    else:
        changes = sum(
            1
            for i in range(n - 2)
            if (mids[i + 1] > mids[i]) != (mids[i + 2] > mids[i + 1])
        )
    monotonicity = 1.0 - changes / max(n - 2, 1)
    if overlap_ratio < 0.1 and monotonicity > 0.9:
        return "sorted"
    if overlap_ratio < 0.3 and monotonicity > 0.7:
        return "pseudo-sorted"
    if overlap_ratio > 0.7:
        return "well-spread"
    return "mixed"


def estimate_column(
    segments: list[SegmentInfo],
    total_rows: int,
    total_nulls: int,
    *,
    is_integer: bool = False,
    is_text: bool = False,
) -> Optional[Estimate]:
    """论文完整流水线：逐段字典反演 + min/max 多样性 + 检测器 + 混合。"""
    usable = [s for s in segments if s.rows > 0]
    if not usable:
        return None
    n = len(usable)
    # len（Sec 4.3）：定宽类型精确；变长用 distinct min/max 长度均值（Eq 4），
    # 单段回退 (|min|+|max|)/2。数值列 len 固定 8 字节。
    if is_text:
        extrema = {s.min for s in usable} | {s.max for s in usable}
        if len(usable) == 1:
            mean_len = (value_len(usable[0].min) + value_len(usable[0].max)) / 2.0
        else:
            mean_len = sum(value_len(v) for v in extrema) / max(len(extrema), 1)
    else:
        mean_len = 1.0 if all(isinstance(s.min, bool) for s in usable) else 8.0

    dict_ndv: Optional[float] = None
    lower_bound_only = any(s.plain for s in usable)
    for segment in usable:
        if segment.plain:
            continue  # plain 段的 size 不携带字典信息（Sec 4.4）
        est = dictionary_ndv(segment, mean_len)
        if est is not None and (dict_ndv is None or est > dict_ndv):
            dict_ndv = est

    m_min = len({s.min for s in usable})
    m_max = len({s.max for s in usable})
    minmax_ndv: Optional[float] = None
    for m in (m_min, m_max):
        est = coupon_ndv(n, m)
        if est is not None and (minmax_ndv is None or est > minmax_ndv):
            minmax_ndv = est

    candidates = [v for v in (dict_ndv, minmax_ndv) if v is not None and not math.isinf(v)]
    ndv = max(candidates) if candidates else float(total_rows - total_nulls)
    if minmax_ndv is not None and math.isinf(minmax_ndv):
        ndv = max(ndv, float(total_rows - total_nulls))  # inf 由 N−nulls 封顶
    ndv = min(ndv, float(total_rows - total_nulls))  # Eq 13 上界
    if is_integer:
        gmin, gmax = usable[0].min, usable[0].max
        for s in usable:
            gmin, gmax = min(gmin, s.min), max(gmax, s.max)
        ndv = min(ndv, float(gmax - gmin + 1))  # Eq 14
    ndv = max(int(round(ndv)), 1)
    return Estimate(
        ndv=ndv,
        distribution=classify_distribution(usable),
        dict_ndv=dict_ndv,
        minmax_ndv=minmax_ndv,
        lower_bound_only=lower_bound_only,
        total_rows=total_rows,
        total_nulls=total_nulls,
    )
