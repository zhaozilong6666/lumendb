"""查询反馈选择率模型（Bespoke-Card 式轻量版）。

EXPLAIN ANALYZE 执行时对 Filter 节点记录「谓词实际选择率」（实际通过
行数 / 实际读入行数），按 (表, 列, 操作符, 值桶) 存 EMA。优化器估计
谓词选择率时优先查反馈模型——真实 workload 的观测比 ANALYZE 的均匀假设
更贴近实际（Bespoke-Card：workload 已知时不该用通用统计）。

值桶：数值列按全值域分 64 桶（避免每个值一条记录，稀疏谓词也能命中
邻近桶）；字符串列按值精确记录（字符串值域天然离散）。
"""

from __future__ import annotations

import threading
from typing import Optional


class FeedbackModel:
    """反馈选择率存储：table -> column -> op -> value_key -> EMA selectivity。"""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._store: dict[str, dict[str, dict[str, dict[str, float]]]] = {}
        #: 每列已见过的值域边界（数值桶化用）
        self._bounds: dict[tuple[str, str], tuple[float, float]] = {}
        #: AdaNDV 式 NDV 校正因子：table -> column -> EMA(实际 NDV / 估计 NDV)
        self._ndv_factor: dict[tuple[str, str], float] = {}
        #: 每列 NDV 观测次数
        self._ndv_observations: dict[tuple[str, str], int] = {}
        #: 等值连接键集合级校准：canonical ((table, col), ...) -> EMA(实际/估计)
        self._join_factor: dict[tuple[tuple[str, str], ...], float] = {}
        #: 每个连接键集合的观测次数
        self._join_observations: dict[tuple[tuple[str, str], ...], int] = {}
        #: Hybrid Cost Modeling 式算子延迟校准：算子类名 -> EMA(实际 ms / 估计 cost)
        self._op_cost: dict[str, float] = {}
        self._op_cost_observations: dict[str, int] = {}

    def record(
        self,
        table: str,
        column: str,
        op: str,
        value,
        selectivity: float,
        *,
        numeric_bounds: Optional[tuple[float, float]] = None,
    ) -> None:
        if not 0.0 < selectivity < 1.0:
            return  # 0/1 的选择率是边界观测，不进模型
        with self._lock:
            cell = self._store.setdefault(table.lower(), {}).setdefault(
                column.lower(), {}
            ).setdefault(op, {})
            key_name = (table.lower(), column.lower())
            if numeric_bounds is not None:
                if key_name in self._bounds:
                    old_lo, old_hi = self._bounds[key_name]
                    lo, hi = min(old_lo, numeric_bounds[0]), max(old_hi, numeric_bounds[1])
                else:
                    lo, hi = numeric_bounds
                self._bounds[key_name] = (lo, hi)
                bucket = int((value - lo) / (hi - lo) * 63) if hi > lo else 0
                bucket = max(0, min(63, bucket))
                key = f"b{bucket}"
            else:
                key = str(value)
            prev = cell.get(key)
            # EMA：α=0.4，新观测快速贴合
            cell[key] = selectivity if prev is None else 0.4 * selectivity + 0.6 * prev

    def lookup(
        self, table: str, column: str, op: str, value
    ) -> Optional[float]:
        with self._lock:
            cell = (
                self._store.get(table.lower(), {})
                .get(column.lower(), {})
                .get(op, {})
            )
            if not cell:
                return None
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                bounds = self._bounds.get((table.lower(), column.lower()))
                if bounds is not None:
                    lo, hi = bounds
                    bucket = int((value - lo) / (hi - lo) * 63) if hi > lo else 0
                    bucket = max(0, min(63, bucket))
                    hit = cell.get(f"b{bucket}")
                    if hit is not None:
                        return hit
            return cell.get(str(value))

    def invalidate_table(self, table: str) -> None:
        """表数据大改（TRUNCATE/VACUUM FULL/CLUSTER）后清空该表反馈。"""
        with self._lock:
            self._store.pop(table.lower(), None)
            for key in [k for k in self._bounds if k[0] == table.lower()]:
                self._bounds.pop(key, None)
            for key in [k for k in self._ndv_factor if k[0] == table.lower()]:
                self._ndv_factor.pop(key, None)
            for key in [k for k in self._ndv_observations if k[0] == table.lower()]:
                self._ndv_observations.pop(key, None)
            for key in [
                k for k in self._join_factor
                if any(any(t == table.lower() for t, _ in pair) for pair in k)
            ]:
                self._join_factor.pop(key, None)
                self._join_observations.pop(key, None)

    def record_ndv(
        self,
        table: str,
        column: str,
        *,
        actual: float,
        estimated: Optional[float] = None,
    ) -> None:
        """用精确 GROUP BY 观测校准列的 NDV 估计（AdaNDV 式反馈）。"""
        if actual <= 0:
            return
        key = (table.lower(), column.lower())
        with self._lock:
            self._ndv_observations[key] = self._ndv_observations.get(key, 0) + 1
            if estimated is None or estimated <= 0:
                return
            ratio = min(max(actual / estimated, 0.05), 20.0)
            prev = self._ndv_factor.get(key)
            self._ndv_factor[key] = ratio if prev is None else 0.4 * ratio + 0.6 * prev

    def ndv_factor(self, table: str, column: str) -> float:
        """返回列的 NDV 乘性校正因子；无观测时为 1.0。"""
        with self._lock:
            return self._ndv_factor.get((table.lower(), column.lower()), 1.0)

    def ndv_entries(
        self, table: Optional[str] = None
    ) -> list[tuple[str, str, float, int]]:
        """只读导出 NDV 校正视图 ``(table, column, factor, observations)``。"""
        with self._lock:
            out: list[tuple[str, str, float, int]] = []
            for tname, col in sorted(self._ndv_factor):
                if table is not None and tname != table.lower():
                    continue
                out.append(
                    (
                        tname,
                        col,
                        float(self._ndv_factor[(tname, col)]),
                        self._ndv_observations.get((tname, col), 0),
                    )
                )
            return out

    @staticmethod
    def canonical_join_keys(
        keys,
    ) -> tuple[tuple[str, str], ...]:
        """把等值连接键对规范化为与左右顺序无关的唯一键。"""
        return tuple(
            sorted(
                {
                    tuple(sorted(((ta.lower(), ca.lower()), (tb.lower(), cb.lower()))))
                    for ((ta, ca), (tb, cb)) in keys
                }
            )
        )

    def record_join(
        self, keys, *, actual: float, estimated: float
    ) -> None:
        """用 EXPLAIN ANALYZE 的真实连接输出行数校准连接基数（ISOMER 式反馈）。"""
        canonical = self.canonical_join_keys(keys)
        if not canonical or actual <= 0 or estimated <= 0:
            return
        ratio = min(max(actual / estimated, 0.05), 20.0)
        with self._lock:
            self._join_observations[canonical] = (
                self._join_observations.get(canonical, 0) + 1
            )
            prev = self._join_factor.get(canonical)
            self._join_factor[canonical] = (
                ratio if prev is None else 0.4 * ratio + 0.6 * prev
            )

    def join_factor(self, keys) -> float:
        """返回等值连接键集合的乘性校正因子；无观测时为 1.0。"""
        canonical = self.canonical_join_keys(keys)
        with self._lock:
            return self._join_factor.get(canonical, 1.0)

    def join_entries(
        self, table: Optional[str] = None
    ) -> list[tuple[str, float, int]]:
        """只读导出连接反馈视图 ``(join_keys, factor, observations)``。"""
        with self._lock:
            out: list[tuple[str, float, int]] = []
            for keys, factor in sorted(self._join_factor.items()):
                if table is not None and not any(
                    any(t == table.lower() for t, _ in pair) for pair in keys
                ):
                    continue
                label = ", ".join(
                    f"{a}.{b} = {c}.{d}" for (a, b), (c, d) in keys
                )
                out.append((label, float(factor), self._join_observations.get(keys, 0)))
            return out

    def entries(
        self, table: Optional[str] = None
    ) -> list[tuple[str, str, str, str, float]]:
        """只读导出 EMA 反馈条目 ``(table, column, op, value_key, selectivity)``。"""
        with self._lock:
            out: list[tuple[str, str, str, str, float]] = []
            for tname, cols in sorted(self._store.items()):
                if table is not None and tname != table.lower():
                    continue
                for col, ops in sorted(cols.items()):
                    for op, cells in sorted(ops.items()):
                        for key, value in sorted(cells.items()):
                            out.append((tname, col, op, key, float(value)))
            return out

    def record_op_cost(
        self, op: str, *, actual_ms: float, estimated_cost: float
    ) -> None:
        """用 EXPLAIN ANALYZE 的算子耗时校准代价模型系数（Hybrid Cost Modeling）。"""
        if actual_ms < 0 or estimated_cost <= 0:
            return
        ratio = min(max(actual_ms / max(1.0, estimated_cost), 0.001), 1000.0)
        name = op.lower()
        with self._lock:
            self._op_cost_observations[name] = (
                self._op_cost_observations.get(name, 0) + 1
            )
            prev = self._op_cost.get(name)
            self._op_cost[name] = ratio if prev is None else 0.3 * ratio + 0.7 * prev

    def op_cost_factor(self, op: str) -> float:
        """算子相对延迟因子（相对全体算子均值）；无观测时为 1.0。"""
        name = op.lower()
        with self._lock:
            if name not in self._op_cost or not self._op_cost:
                return 1.0
            mean = sum(self._op_cost.values()) / len(self._op_cost)
            return min(max(self._op_cost[name] / mean, 0.05), 20.0) if mean > 0 else 1.0

    def op_cost_entries(self, op: Optional[str] = None) -> list[tuple[str, float, int, float]]:
        """只读导出 ``(算子, ms/cost, 观测次数, 相对因子)``。"""
        with self._lock:
            mean = (
                sum(self._op_cost.values()) / len(self._op_cost)
                if self._op_cost
                else 0.0
            )
            out: list[tuple[str, float, int, float]] = []
            for name, ratio in sorted(self._op_cost.items()):
                if op is not None and name != op.lower():
                    continue
                rel = min(max(ratio / mean, 0.05), 20.0) if mean > 0 else 1.0
                out.append((name, float(ratio), self._op_cost_observations.get(name, 0), rel))
            return out

    def empty(self) -> bool:
        """无学习观测时为真，目录序列化可省略该字段保持旧目录字节不变。"""
        with self._lock:
            return not (
                self._store
                or self._bounds
                or self._ndv_factor
                or self._join_factor
                or self._op_cost
            )

    def to_json(self) -> dict:
        """导出有界反馈快照（目录持久化用；空模型不写入目录）。"""
        with self._lock:
            return {
                "store": {
                    t: {
                        c: {op: dict(cells) for op, cells in ops.items()}
                        for c, ops in cols.items()
                    }
                    for t, cols in self._store.items()
                },
                "bounds": [[t, c, lo, hi] for (t, c), (lo, hi) in self._bounds.items()],
                "ndv": [
                    [t, c, f, self._ndv_observations.get((t, c), 0)]
                    for (t, c), f in self._ndv_factor.items()
                ],
                "join": [
                    [[[a, b] for a, b in pair] for pair in keys]
                    + [float(f), self._join_observations.get(keys, 0)]
                    for keys, f in sorted(self._join_factor.items())
                ],
                "op_cost": {
                    op: [f, self._op_cost_observations.get(op, 0)]
                    for op, f in self._op_cost.items()
                },
            }

    @classmethod
    def from_json(cls, data: Optional[dict]) -> "FeedbackModel":
        """从目录快照恢复反馈模型；缺失/损坏字段按空模型兼容。"""
        fb = cls()
        if not isinstance(data, dict):
            return fb
        try:
            for t, cols in list(data.get("store", {}).items())[:4000]:
                for c, ops in list(cols.items())[:64]:
                    for op, cells in list(ops.items())[:32]:
                        for key, val in list(cells.items())[:64]:
                            if isinstance(val, (int, float)) and 0.0 < val < 1.0:
                                fb._store.setdefault(str(t), {}).setdefault(
                                    str(c), {}
                                ).setdefault(str(op), {})[str(key)] = float(val)
            for row in list(data.get("bounds", []))[:1000]:
                if len(row) == 4:
                    fb._bounds[(str(row[0]), str(row[1]))] = (float(row[2]), float(row[3]))
            for row in list(data.get("ndv", []))[:1000]:
                if len(row) >= 3:
                    k = (str(row[0]), str(row[1]))
                    fb._ndv_factor[k] = float(row[2])
                    fb._ndv_observations[k] = int(row[3]) if len(row) > 3 else 1
            for row in list(data.get("join", []))[:500]:
                if len(row) >= 2:
                    keys = (tuple(tuple(str(x) for x in side) for side in row[0]),)
                    fb._join_factor[keys] = float(row[1])
                    fb._join_observations[keys] = int(row[2]) if len(row) > 2 else 1
            for op, pair in list(data.get("op_cost", {}).items())[:200]:
                if isinstance(pair, (list, tuple)) and len(pair) >= 1:
                    fb._op_cost[str(op)] = float(pair[0])
                    fb._op_cost_observations[str(op)] = int(pair[1]) if len(pair) > 1 else 1
        except (TypeError, ValueError, KeyError, IndexError, AttributeError):
            return cls()
        return fb
