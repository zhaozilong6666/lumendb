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
