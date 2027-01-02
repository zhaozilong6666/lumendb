"""名字绑定、类型检查与表达式编译。

这里做的事情是数据库教科书上 "semantic analysis + binding" 的部分：

1. 把列名（可能带表前缀）解析成"这一行里的第几列"；
2. 推导每个表达式的类型，提前发现不可能成立的运算；
3. 把 AST 编译成闭包，执行时不需要再走一遍语法树。

编译而不是"边遍历边求值"是有理由的：树遍历每行都要做类型判断和字典查找，
而闭包把名字解析的结果固化成下标访问。
"""

from __future__ import annotations

import calendar
import dataclasses
import datetime
import base64
import hashlib
import math
import re
import urllib.parse
from functools import cmp_to_key
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import Any, Callable, Iterable, Iterator, Optional

from ..catalog.catalog import Catalog
from ..catalog.schema import Column, TableDef
from ..datatypes import DataType, TypeSpec, common_type
from ..errors import (
    AmbiguousColumnError,
    BinderError,
    ColumnNotFoundError,
    NotSupportedError,
    TableNotFoundError,
    TypeMismatchError,
    UndefinedParameterError,
)
from .datefuncs import DATE_FUNCTIONS
from ..storage.history import HistoryWindow
from ..sql.ast import (
    Between,
    BinaryOp,
    Cast,
    CaseWhen,
    ColumnRef,
    CompoundSelect,
    Cte,
    Exists,
    Expr,
    FunctionCall,
    GroupingElement,
    GroupingIndicator,
    ListLiteral,
    StructLiteral,
    TypedLiteral,
    IntervalLiteral,
    Subscript,
    Slice,
    Unnest,
    InList,
    InSubquery,
    QuantifiedComparison,
    RowValue,
    IsDistinct,
    IsNull,
    IsTruth,
    Like,
    Lambda,
    Literal,
    ParamRef,
    Query,
    ScalarSubquery,
    Star,
    Select,
    SelectItem,
    TableRef,
    ValuesQuery,
    render_expr,
    UnaryOp,
)
from ..sql.lexer import Token
from ..sql.parser import Parser
from ..sql.timeutil import parse_time_literal, parse_valid_time_bound
from .cost import (
    EQ_SELECTIVITY,
    OTHER_SELECTIVITY,
    RANGE_SELECTIVITY,
    CostEstimate,
    aggregate_estimate,
    choose_build_side,
    distinct_estimate,
    filter_estimate,
    index_access_estimate,
    join_estimate,
    join_size_lower_bound,
    partbound_join_upper_bound,
    limit_estimate,
    project_estimate,
    scan_estimate,
    setop_estimate,
    sort_estimate,
    unknown_estimate,
)
from .jointree import o3_join_order


def _clip_join_estimate(
    est: CostEstimate, lower_bound: int, upper_bound: int | None = None
) -> CostEstimate:
    """用 xBound 下界 / PartBound 上界夹逼连接行数估算，不改变 CPU 项。"""
    rows = est.rows
    notes = []
    if lower_bound > rows:
        rows = float(lower_bound)
        notes.append(f"xBound 下界裁剪 {lower_bound}")
    if upper_bound is not None and lower_bound <= upper_bound < rows:
        rows = float(max(upper_bound, 1))
        notes.append(f"PartBound 上界裁剪 {upper_bound}")
    if not notes:
        return est
    return CostEstimate(
        rows=rows,
        cpu=est.cpu,
        confidence="derived",
        algorithm=est.algorithm,
        reason=f"{'; '.join(notes)}; {est.reason}".rstrip("; "),
    )
from .nodes import (
    Aggregate,
    CteScan,
    Distinct,
    EvalContext,
    Filter,
    GenerateSeries,
    IndexInLookup,
    IndexLookup,
    IndexRange,
    IncrementalSort,
    Join,
    Limit,
    LateralJoin,
    AsofJoin,
    OutputColumn,
    PlanNode,
    Project,
    RecursiveCte,
    Scan,
    SetOp,
    Sort,
    Window,
    WindowCall,
    WindowPass,
    UnnestSource,
)
from .nodes import match_ordering
from .nodes import Values
from .csvsource import load_csv

#: 统计聚合：对齐 Stratum ``src/stratum/sql.clj`` 的 ``agg-functions``。
#: ``PERCENTILE_CONT`` / ``PERCENTILE_DISC`` 取 (fraction, column) 两个参数。
STAT_AGGREGATES = frozenset({
    "STDDEV", "STDDEV_SAMP", "STDDEV_POP",
    "VARIANCE", "VAR_SAMP", "VAR_POP",
    "MEDIAN", "PERCENTILE_CONT", "PERCENTILE_DISC",
    "CORR", "APPROX_QUANTILE",
})

AGGREGATE_FUNCTIONS = frozenset(
    {
        "COUNT", "SUM", "AVG", "MIN", "MAX", "STRING_AGG", "GROUP_CONCAT",
        "LIST", "ARRAY_AGG", "MODE", "ARG_MAX", "ARG_MIN",
        "APPROX_COUNT_DISTINCT",
    }
) | STAT_AGGREGATES

#: 不看参数的窗口函数：行号与排名（含分布排名）。
WINDOW_RANKING = frozenset({"ROW_NUMBER", "RANK", "DENSE_RANK", "PERCENT_RANK", "CUME_DIST"})

#: 取"帧内某一行"的窗口函数。
WINDOW_POSITIONAL = frozenset({"LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE"})

#: 全部支持的窗口函数。
WINDOW_FUNCTIONS = (
    WINDOW_RANKING
    | WINDOW_POSITIONAL
    | frozenset({"NTILE", "COUNT", "SUM", "AVG", "MIN", "MAX"})
)


# ---------------------------------------------------------------------------
# schema
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SchemaColumn:
    qualifier: str
    name: str
    type: TypeSpec
    #: 列实际来自哪张基表；CTE/派生列/``excluded`` 为 None。
    #: 视图列级依赖只记录基表列，避免把别名误当成表名。
    source_table: Optional[str] = None


def _expr_column_refs(expr) -> Optional[list[ColumnRef]]:
    """收集表达式里的列引用；包含子查询时返回 None（不做下推）。"""
    refs: list[ColumnRef] = []
    stack = [expr]
    while stack:
        node = stack.pop()
        if isinstance(node, ColumnRef):
            refs.append(node)
        elif isinstance(node, (Query, CompoundSelect, ScalarSubquery, Exists, InSubquery, QuantifiedComparison)):
            return None
        elif dataclasses.is_dataclass(node):
            for item in dataclasses.fields(node):
                value = getattr(node, item.name, None)
                if isinstance(value, list):
                    stack.extend(value)
                elif isinstance(value, tuple):
                    stack.extend(value)
                elif dataclasses.is_dataclass(value):
                    stack.append(value)
    return refs


def _column_literal_pair(expr: BinaryOp):
    """返回 ``(ColumnRef, Literal)``，不是列/常量对就返回 ``(None, None)``。"""
    left, right = expr.left, expr.right
    if isinstance(right, ColumnRef) and isinstance(left, Literal):
        left, right = right, left
    if isinstance(left, ColumnRef) and isinstance(right, Literal):
        return left, right
    return None, None


def _literal_type_matches_column(column_type: TypeSpec, value) -> bool:
    """字面量与列类型是否可比较（复刻 ``_literal`` 的类型推断）。

    lookup 分支不调用 ``self.compile``，绕过了 ``_binary`` 里的
    ``_comparable_types`` 检查。若不在索引入口补这一道，``WHERE bool_col = 1``
    会走索引成功返回行，而同一谓词走全表扫描却抛 ``TypeMismatchError``——
    索引路径不该改变谓词语义。检测到不兼容就退回 Filter，让 compile 正常报错。
    """
    if value is None:
        return True  # SQL NULL = unknown，与任何类型兼容
    if isinstance(value, bool):
        lit_type = TypeSpec(DataType.BOOLEAN)
    elif isinstance(value, int):
        lit_type = TypeSpec(DataType.INT)
    elif isinstance(value, float):
        lit_type = TypeSpec(DataType.FLOAT)
    else:
        lit_type = TypeSpec(DataType.TEXT)
    return _comparable_types(column_type, lit_type)


def _coerce_range_bound(schema, ref, value):
    """把范围边界按列类型归一化。

    TEXT 列不能把 ``'090'`` 转成 ``90.0``：字符串序是 ``'090' < '1'``，数值化会
    得到完全错误的选择率。数值列仍转成 float；日期等其它可比较类型保留原值。
    """
    if schema is not None:
        try:
            index = schema.resolve(ref.table, ref.name)
            column_type = schema.columns[index].type
        except Exception:
            column_type = None
        if column_type is not None and column_type.is_string:
            return str(value)
    try:
        return float(value)
    except (TypeError, ValueError):
        return value


def _column_range_pair(expr, schema=None):
    """把 ``col > 常量`` / ``col BETWEEN a AND b`` 还原成 ``(ref, low, high)``。"""
    if isinstance(expr, BinaryOp) and expr.op in (">", ">=", "<", "<="):
        left, right = expr.left, expr.right
        op = expr.op
        if isinstance(left, Literal) and isinstance(right, ColumnRef):
            left, right = right, left
            op = {"<": ">", ">": "<", "<=": ">=", ">=": "<="}[op]
        if not isinstance(left, ColumnRef) or not isinstance(right, Literal):
            return None
        value = _coerce_range_bound(schema, left, right.value)
        if op in (">", ">="):
            return left, value, None
        return left, None, value
    if isinstance(expr, Between) and not expr.negated:
        if not isinstance(expr.operand, ColumnRef):
            return None
        if not isinstance(expr.low, Literal) or not isinstance(expr.high, Literal):
            return None
        low = _coerce_range_bound(schema, expr.operand, expr.low.value)
        high = _coerce_range_bound(schema, expr.operand, expr.high.value)
        return expr.operand, low, high
    return None


def _predicate_column(expr) -> Optional[tuple]:
    """返回单列谓词作用的 ``(table, name)``，无法识别时返回 None。"""
    if isinstance(expr, BinaryOp) and expr.op in ("=", ">", ">=", "<", "<="):
        pair = _column_literal_pair(expr)
        if pair[0] is None:
            pair = _column_range_pair(expr)
        if pair is not None:
            return pair[0].table, pair[0].name
    if isinstance(expr, Between) and not expr.negated and isinstance(expr.operand, ColumnRef):
        return expr.operand.table, expr.operand.name
    return None


def _stats_range_selectivity(catalog, ref: ColumnRef, schema: Schema, low, high) -> Optional[float]:
    def _scale(value: Optional[float]) -> Optional[float]:
        scale = getattr(catalog, "_selectivity_scale", 1.0)
        if value is None or scale == 1.0:
            return value
        return min(max(value * scale, 1e-6), 1.0)

    try:
        index = schema.resolve(ref.table, ref.name)
    except BinderError:
        return None
    source = schema.columns[index].source_table
    if source is None:
        return None
    # 查询反馈模型优先：EXPLAIN ANALYZE 观测过的谓词选择率比 ANALYZE 的
    # 均匀假设更贴近真实 workload（Bespoke-Card 式）
    feedback = catalog.feedback.lookup(source, ref.name.lower(), "range", low)
    if feedback is not None:
        return _scale(feedback)
    try:
        stats = catalog.get_table(source).column_stats.get(ref.name.lower())
    except Exception:
        return None
    if stats is None:
        return None
    return _scale(stats.range_selectivity(low, high))


def _stats_equality_selectivity(
    catalog, ref: ColumnRef, schema: Schema, literal_value=None
) -> Optional[float]:
    """查某列等值选择率：查询反馈模型优先，其次 ANALYZE 统计。"""
    def _scale(value: Optional[float]) -> Optional[float]:
        scale = getattr(catalog, "_selectivity_scale", 1.0)
        if value is None or scale == 1.0:
            return value
        return min(max(value * scale, 1e-6), 1.0)

    try:
        index = schema.resolve(ref.table, ref.name)
    except BinderError:
        return None
    source = schema.columns[index].source_table
    if source is None:
        return None
    if literal_value is not None:
        feedback = catalog.feedback.lookup(source, ref.name.lower(), "=", literal_value)
        if feedback is not None:
            return _scale(feedback)
    try:
        table = catalog.get_table(source)
    except Exception:
        return None
    stats = table.column_stats.get(ref.name.lower())
    if stats is None or stats.n_distinct <= 0:
        return None
    base = stats.equality_selectivity
    # 页级 zone map 只收紧不放大（覆盖不足/重开库时钩子返回 None）
    hint = getattr(catalog, "zone_equality_selectivity", None)
    if hint is not None and literal_value is not None:
        refined = hint(source, ref.name.lower(), literal_value, base)
        if refined is not None:
            return _scale(refined)
    return _scale(base)


def _join_ndv_pairs(
    catalog,
    left_schema: Schema,
    right_schema: Schema,
    keys: tuple[tuple[int, int], ...],
) -> Optional[list[tuple[int, int]]]:
    """按 ANALYZE 统计与 AdaNDV 校准系数取等值连接键两侧的 NDV。

    只有键两侧都有列统计时才返回（否则 ``join_estimate`` 沿用旧式估计），
    并以 ``ndv_factor`` 纠正采样偏差；NDV 不超过表的实际行数。
    """
    if not keys:
        return None

    def _ndv(schema: Schema, index: int) -> Optional[int]:
        if index < 0 or index >= len(schema.columns):
            return None
        col = schema.columns[index]
        source = col.source_table
        if source is None:
            return None
        try:
            table = catalog.get_table(source)
        except Exception:
            return None
        stats = table.column_stats.get(col.name.lower())
        if stats is None or stats.n_distinct <= 0:
            return None
        feedback = getattr(catalog, "feedback", None)
        factor = 1.0
        if feedback is not None and hasattr(feedback, "ndv_factor"):
            try:
                factor = feedback.ndv_factor(source, col.name.lower())
            except Exception:
                factor = 1.0
        ndv = max(1.0, stats.n_distinct * max(0.05, min(20.0, factor)))
        rows = getattr(table, "stats_rows", None)
        if rows is not None and rows > 0:
            ndv = min(ndv, float(rows))
        return int(round(ndv))

    pairs: list[tuple[int, int]] = []
    for li, ri in keys:
        ln = _ndv(left_schema, li)
        rn = _ndv(right_schema, ri)
        if ln is None or rn is None:
            return None
        pairs.append((ln, rn))
    return pairs or None


def _ndv_join_estimate(
    catalog,
    left: CostEstimate,
    right: CostEstimate,
    *,
    left_schema: Schema,
    right_schema: Schema,
    keys: tuple[tuple[int, int], ...],
    build_side: str = "right",
) -> CostEstimate:
    """带 ANALYZE/NDV 校准的等值连接估算；无统计时退回默认估计。"""
    if getattr(catalog, "_ndv_join_estimation", True) is False:
        return join_estimate(
            left, right, equi_keys=len(keys), build_side=build_side
        )
    canonical: Optional[tuple[tuple[tuple[str, str], tuple[str, str]], ...]] = None
    if keys:
        pairs = []
        for li, ri in keys:
            if li >= len(left_schema.columns) or ri >= len(right_schema.columns):
                pairs = []
                break
            lcol, rcol = left_schema.columns[li], right_schema.columns[ri]
            if not lcol.source_table or not rcol.source_table:
                pairs = []
                break
            pairs.append(
                (
                    (lcol.source_table.lower(), lcol.name.lower()),
                    (rcol.source_table.lower(), rcol.name.lower()),
                )
            )
        if pairs:
            canonical = tuple(sorted({tuple(sorted(p)) for p in pairs}))
    feedback = getattr(catalog, "feedback", None)
    scale = 1.0
    if canonical is not None and feedback is not None and hasattr(feedback, "join_factor"):
        try:
            scale = feedback.join_factor(canonical)
        except Exception:
            scale = 1.0
    return join_estimate(
        left,
        right,
        equi_keys=len(keys),
        build_side=build_side,
        ndv_pairs=_join_ndv_pairs(catalog, left_schema, right_schema, keys),
        selectivity_scale=scale,
    )


def _pair_equality_correction(
    catalog, schema: Schema, left_expr, right_expr, left_sel: float, right_sel: float
) -> Optional[float]:
    """列对联合 NDV 修正两个不同列上的等值合取（Metis 式多维统计）。

    独立假设给出 ``s_a · s_b = 1/(ndv_a · ndv_b)``；用全量 ANALYZE 采到的
    联合 NDV ``ndv(a,b)`` 得相关因子 ``corr = ndv_a·ndv_b / ndv(a,b)``
    （夹在 ``[1, min(ndv_a, ndv_b)]``），修正后 ``s_a·s_b·corr``：
    - 独立列 ``ndv(a,b) ≈ ndv_a·ndv_b`` → corr≈1，退回独立假设；
    - 函数依赖 ``a = b`` → ``ndv(a,b) = ndv_a = ndv_b`` → corr=ndv_a，
      估算回到 ``1/ndv_a``，不再把 1000 行估成 1 行。
    只用于同表两列等值合取；OR/范围/跨表保持原语义。
    """
    if schema is None:
        return None
    if not (
        isinstance(left_expr, BinaryOp)
        and left_expr.op == "="
        and isinstance(right_expr, BinaryOp)
        and right_expr.op == "="
    ):
        return None
    lref, _ = _column_literal_pair(left_expr)
    rref, _ = _column_literal_pair(right_expr)
    if lref is None or rref is None or lref.name.lower() == rref.name.lower():
        return None
    try:
        li = schema.resolve(lref.table, lref.name)
        ri = schema.resolve(rref.table, rref.name)
    except BinderError:
        return None
    lsource = schema.columns[li].source_table
    rsource = schema.columns[ri].source_table
    if lsource is None or lsource != rsource:
        return None
    try:
        table = catalog.get_table(lsource)
    except Exception:
        return None
    la = table.column_stats.get(lref.name.lower())
    rb = table.column_stats.get(rref.name.lower())
    if la is None or rb is None or la.n_distinct <= 0 or rb.n_distinct <= 0:
        return None
    key = "|".join(sorted((lref.name.lower(), rref.name.lower())))
    pair_ndv = table.pair_ndv.get(key)
    if not pair_ndv or pair_ndv <= 0:
        return None
    corr = min(
        max((la.n_distinct * rb.n_distinct) / pair_ndv, 1.0),
        float(min(la.n_distinct, rb.n_distinct)),
    )
    return min(1.0, left_sel * right_sel * corr)


class Schema:
    """一行数据的列布局，用于把名字解析成下标。"""

    def __init__(
        self,
        columns: Iterable[SchemaColumn],
        *,
        default_qualifier: Optional[str] = None,
        hidden_unqualified: frozenset[int] = frozenset(),
        star_order: Optional[tuple[int, ...]] = None,
    ) -> None:
        self.columns = list(columns)
        # 冲突更新时 schema 同时含旧行和 excluded 行；未限定的列名
        # 必须优先落到目标表，而不是因为两个 qualifier 同名而报歧义。
        self.default_qualifier = (
            default_qualifier.lower() if default_qualifier else None
        )
        #: USING / NATURAL JOIN 合并列的原始左右列下标；未限定列名应落到
        #: 追加的 COALESCE 列，但仍允许用 l.id / r.id 读取原始值。
        self.hidden_unqualified = hidden_unqualified
        #: 未限定 ``*`` 的输出列下标顺序（合并列替换左列、跳过右列）。
        self.star_order = star_order

    def __len__(self) -> int:
        return len(self.columns)

    def resolve(self, table: Optional[str], name: str) -> int:
        lowered = name.lower()
        qualifier = table.lower() if table else self.default_qualifier
        hidden = self.hidden_unqualified if qualifier is None else frozenset()
        matches = [
            i
            for i, col in enumerate(self.columns)
            if col.name == lowered
            and (qualifier is None or col.qualifier == qualifier)
            and i not in hidden
        ]
        if not matches:
            hint = ""
            if qualifier:
                tables = {c.qualifier for c in self.columns if c.qualifier}
                if qualifier not in tables:
                    hint = f"可用表：{', '.join(sorted(tables))}"
                else:
                    cols = [c.name for c in self.columns if c.qualifier == qualifier]
                    hint = f"表 {qualifier} 有列：{', '.join(cols)}"
            else:
                hint = f"可用列：{', '.join(c.name for c in self.columns)}"
            raise ColumnNotFoundError(
                f"列 {name!r} 不存在" + (f"（表 {table}）" if table else ""),
                hint=hint,
            )
        if len(matches) > 1:
            owners = ", ".join(
                self.columns[i].qualifier or "<anonymous>" for i in matches
            )
            raise AmbiguousColumnError(
                f"列名 {name!r} 有歧义",
                detail=f"多张表都有该列：{owners}",
                hint="用表名限定，例如 t.name",
            )
        return matches[0]

    def type_of(self, index: int) -> TypeSpec:
        return self.columns[index].type

    def concat(self, other: "Schema") -> "Schema":
        offset = len(self.columns)
        left_star = self.star_order or tuple(range(offset))
        right_star = other.star_order or tuple(range(len(other.columns)))
        return Schema(
            self.columns + other.columns,
            hidden_unqualified=self.hidden_unqualified
            | frozenset(offset + i for i in other.hidden_unqualified),
            star_order=left_star + tuple(offset + i for i in right_star),
        )


# ---------------------------------------------------------------------------
# 聚合
# ---------------------------------------------------------------------------


@dataclass
class AggSpec:
    kind: str
    arg: Optional[Callable[[EvalContext], Any]]
    distinct: bool
    result_type: TypeSpec
    extra: Optional[Callable[[EvalContext], Any]] = None
    filter: Optional[Callable[[EvalContext], Any]] = None
    #: 聚合内部 ORDER BY：(求值函数, 是否降序, 是否 NULLS FIRST)。
    order_fns: tuple[tuple[Callable[[EvalContext], Any], bool, Optional[bool]], ...] = ()


class _Accumulator:
    __slots__ = (
        "spec", "count", "total", "best", "seen",
        "mean", "m2", "values", "fraction",
        "mean_y", "m2y", "cxy",
        "ordered",
    )

    def __init__(self, spec: AggSpec) -> None:
        self.spec = spec
        self.count = 0
        self.total: Any = None
        self.best: Any = None
        self.seen: set[Any] = set()
        self.mean = 0.0
        self.m2 = 0.0
        self.values: list[float] = []
        self.fraction: Any = None
        self.mean_y = 0.0
        self.m2y = 0.0
        self.cxy = 0.0
        self.ordered: list[tuple[tuple, tuple]] = []

    def update(self, ctx: EvalContext) -> None:
        if self.spec.filter is not None and not self.spec.filter(ctx):
            return
        if self.spec.order_fns:
            # 有序聚合：先攒 (排序键, 原始行)，结果时排序后回放累加逻辑。
            key = tuple(
                _agg_sort_key(fn(ctx), descending, nulls_first)
                for fn, descending, nulls_first in self.spec.order_fns
            )
            self.ordered.append((key, ctx.row))
            return
        self._update_value(ctx)

    def _update_value(self, ctx: EvalContext) -> None:
        kind = self.spec.kind
        if kind == "COUNT" and self.spec.arg is None:
            self.count += 1
            return
        if kind in ("ARG_MAX", "ARG_MIN"):
            value = self.spec.arg(ctx)
            key = self.spec.extra(ctx)
            if key is None:
                return
            # 首次或严格优于当前极值才替换；平手保留先出现者（对齐 DuckDB）。
            if self.best is None or (
                (key > self.best) if kind == "ARG_MAX" else (key < self.best)
            ):
                self.best = key
                self.total = value
            return
        if kind in ("LIST", "ARRAY_AGG"):
            raw = self.spec.arg(ctx)
            if self.spec.distinct:
                if raw in self.seen:
                    return
                self.seen.add(raw)
            self.values.append(raw)
            return
        value = self.spec.arg(ctx)
        if value is None:
            return
        if kind == "APPROX_COUNT_DISTINCT":
            # 精确去重计数是近似计数的严格更强实现（误差 0）；小数据集与
            # DuckDB 的 HyperLogLog 结果一致。
            self.seen.add(value)
            return
        if kind == "MODE":
            self.values.append(value)
            return
        if kind in ("STRING_AGG", "GROUP_CONCAT"):
            if self.spec.distinct:
                if value in self.seen:
                    return
                self.seen.add(value)
            delim = self.spec.extra(ctx) if self.spec.extra is not None else ","
            if delim is None:
                self.fraction = None  # NULL 分隔符使整个聚合返回 NULL
                self.count = -1
                return
            if self.count < 0:
                return
            text = ("true" if value else "false") if isinstance(value, bool) else str(value)
            self.total = text if self.total is None else f"{self.total}{delim}{text}"
            self.count += 1
            return
        if self.spec.distinct:
            # MIN/MAX 对重复值不敏感，但仍然去重一次也无害；主要收益在
            # COUNT(DISTINCT x) / SUM(DISTINCT x) / AVG(DISTINCT x)。
            if value in self.seen:
                return
            self.seen.add(value)
        if kind in STAT_AGGREGATES:
            v = float(value)
            if kind == "CORR":
                # Welford 在线协方差：Pearson 相关系数 = cxy / sqrt(m2 * m2y)。
                x = v
                y_raw = self.spec.extra(ctx)
                if y_raw is None:
                    return
                y = float(y_raw)
                self.count += 1
                dx = x - self.mean
                dy = y - self.mean_y
                self.mean += dx / self.count
                self.mean_y += dy / self.count
                self.m2 += dx * (x - self.mean)
                self.m2y += dy * (y - self.mean_y)
                self.cxy += dx * (y - self.mean_y)
            elif kind in ("MEDIAN", "PERCENTILE_CONT", "PERCENTILE_DISC", "APPROX_QUANTILE"):
                self.values.append(v)
                if self.spec.extra is not None:
                    self.fraction = self.spec.extra(ctx)
            else:
                # Welford 在线算法：避免 E[X²] - E[X]² 的灾难性抵消。
                self.count += 1
                delta = v - self.mean
                self.mean += delta / self.count
                self.m2 += delta * (v - self.mean)
            return
        if kind == "COUNT":
            self.count += 1
        elif kind == "SUM":
            self.total = value if self.total is None else self.total + value
            self.count += 1
        elif kind == "AVG":
            self.total = value if self.total is None else self.total + value
            self.count += 1
        elif kind == "MIN":
            self.best = value if self.best is None else min(self.best, value)
        elif kind == "MAX":
            self.best = value if self.best is None else max(self.best, value)

    def result(self) -> Any:
        kind = self.spec.kind
        if self.spec.order_fns:
            order_fns = self.spec.order_fns

            def _cmp(a, b, order_fns=order_fns):
                for i, (_, descending, _) in enumerate(order_fns):
                    ka, kb = a[0][i], b[0][i]
                    if ka < kb:
                        return 1 if descending else -1
                    if ka > kb:
                        return -1 if descending else 1
                return 0

            for _, row in sorted(self.ordered, key=cmp_to_key(_cmp)):
                self._update_value(EvalContext(row))
        if kind in ("LIST", "ARRAY_AGG"):
            return list(self.values) if self.values else None
        if kind in ("STRING_AGG", "GROUP_CONCAT"):
            return None if self.count <= 0 else self.total
        if kind == "COUNT":
            return self.count
        if kind == "SUM":
            return self.total
        if kind == "AVG":
            return (self.total / self.count) if self.count else None
        if kind in ("MIN", "MAX"):
            return self.best
        if kind in ("ARG_MAX", "ARG_MIN"):
            return self.total
        if kind == "APPROX_COUNT_DISTINCT":
            return len(self.seen)
        if kind == "MODE":
            if not self.values:
                return None
            freq: dict = {}
            for v in self.values:
                freq[v] = freq.get(v, 0) + 1
            try:
                # 频次最高者胜；平手取最小值（对齐 DuckDB MODE）。
                return min(freq.items(), key=lambda kv: (-kv[1], kv[0]))[0]
            except TypeError as exc:
                raise TypeMismatchError("MODE 的参数必须是可比较类型") from exc
        if kind in ("VARIANCE", "VAR_SAMP", "STDDEV", "STDDEV_SAMP", "VAR_POP", "STDDEV_POP"):
            sample = kind not in ("VAR_POP", "STDDEV_POP")
            if self.count < (2 if sample else 1):
                return None
            var = self.m2 / (self.count - 1 if sample else self.count)
            return math.sqrt(var) if kind.startswith("STDDEV") else var
        if kind == "CORR":
            if self.count < 2:
                return None
            denom = math.sqrt(self.m2 * self.m2y)
            return None if denom == 0 else self.cxy / denom
        if kind in ("MEDIAN", "PERCENTILE_CONT", "PERCENTILE_DISC", "APPROX_QUANTILE"):
            if not self.values:
                return None
            p = 0.5 if kind == "MEDIAN" else self.fraction
            if p is None:
                return None
            if not isinstance(p, (int, float)) or isinstance(p, bool) or not (0.0 <= float(p) <= 1.0):
                raise TypeMismatchError(
                    f"{kind} 的分位参数必须是 0 到 1 之间的数值",
                    detail=f"实际值 {p!r}",
                )
            p = float(p)
            ordered = sorted(self.values)
            n = len(ordered)
            if kind == "PERCENTILE_DISC":
                # SQL 标准离散分位：累积分布首次 >= p 的那个值。
                return ordered[max(0, math.ceil(p * n) - 1)]
            # 连续线性插值（R-7），与 Stratum ColumnOps/percentile 一致。
            pos = p * (n - 1)
            lo = math.floor(pos)
            hi = math.ceil(pos)
            if lo == hi:
                return ordered[lo]
            return ordered[lo] + (pos - lo) * (ordered[hi] - ordered[lo])
        raise NotSupportedError(f"未知聚合函数 {kind}")


def _agg_sort_key(value: Any, descending: bool, nulls_first: Optional[bool]):
    """聚合内部 ORDER BY 的排序键：DuckDB 默认两向均 NULLS LAST。"""
    if nulls_first is None:
        nulls_first = False
    null_rank = 1 if nulls_first == descending else 0
    if value is None:
        return (null_rank, None)
    return (1 - null_rank, value)


class AggregateAccumulatorGroup:
    """一组聚合累积器，用一次遍历完成所有聚合。"""

    def __init__(self, specs: list[AggSpec]) -> None:
        self.specs = specs
        self.accumulators = [_Accumulator(s) for s in specs]

    def update(self, ctx: EvalContext) -> None:
        for acc in self.accumulators:
            acc.update(ctx)

    def results(self) -> tuple:
        return tuple(acc.result() for acc in self.accumulators)


# ---------------------------------------------------------------------------
# 表达式编译
# ---------------------------------------------------------------------------


class Binder:
    def __init__(
        self,
        catalog: Catalog,
        params: Optional[list[Any]] = None,
        *,
        outer_schemas: Optional[list[Schema]] = None,
        history: Optional[HistoryWindow] = None,
        as_of_targets: Optional[set[int]] = None,
        clock: Optional[Callable[[str], int]] = None,
    ) -> None:
        self.catalog = catalog
        #: 把 ``AS OF SYSTEM TIME '<时间>'`` 解析成提交 LSN 的钩子。None 表示
        #: 当前调用方没有提交账本，此时按时间回溯必须明确报错。
        self.clock = clock
        #: 历史读下界；只有 ``AS OF SYSTEM TIME LSN`` 需要。
        self.history = history
        #: 同一条查询（含 CTE / 派生表 / 子查询）出现过的 AS OF 目标点。
        #: 多表 JOIN 必须停在同一时刻，否则会把不同 LSN 的行拼在一起。
        self.as_of_targets: set[int] = (
            as_of_targets if as_of_targets is not None else set()
        )
        #: 外层查询的 schema 链（由内向外）。相关子查询里的列引用会按
        #: 当前查询优先、外层由近到远的顺序解析。
        self.outer_schemas: list[Schema] = list(outer_schemas or ())
        #: LATERAL 派生表绑定期间，同 FROM 中先前数据源的 schema；由
        #: _bind_lateral/_bind_table_ref 暂设置并在绑定结束后恢复。
        self._lateral_outer_schema: Optional[Schema] = None
        self._lambda_params: set[str] = set()
        #: 用户自定义标量宏（CREATE MACRO），跨语句在同一个 Executor 内共享。
        self.macros: dict = {}
        #: 正在展开的视图名，用于检测 A -> B -> A 这类循环定义。
        self.view_stack: frozenset[str] = frozenset()
        #: 绑定过程中实际引用到的基础表/视图名，用于视图依赖检查。
        self.source_dependencies: set[str] = set()
        #: ``$n`` 的绑定值。绑定阶段直接折成字面量，执行计划里不存在参数数组。
        self.params: list[Any] = list(params) if params else []
        #: 聚合节点 id -> 在聚合输出行里的下标
        self._agg_slots: dict[int, int] = {}
        self._agg_specs: list[AggSpec] = []
        self._agg_base: int = 0
        #: 窗口调用（按渲染文本去重）-> 单元素列表，建 Window 节点时填行下标。
        #: 用列表而不是整数，是因为"第几趟 + 趟内偏移"要等所有趟登记完才能
        #: 换算成行下标（每趟宽度 = 该趟的调用数）。
        self._window_cells: dict[str, list[int]] = {}
        #: OVER 子句渲染文本 -> 趟下标，用于把相同窗口的调用合并成一趟
        self._window_pass_keys: dict[str, int] = {}
        #: 按 OVER 子句分组的一趟窗口计算；顺序即结果追加顺序
        self._window_passes: list[WindowPass] = []
        #: 子节点输出的列数；窗口结果从这一列之后开始追加
        self._window_base: int = 0
        #: 当前是否允许出现窗口调用。WHERE / GROUP BY / HAVING 以及窗口自己
        #: 的参数、PARTITION BY、ORDER BY 里都不允许（SQL 标准如此）。
        self._window_allowed: bool = True
        #: 聚合第一遍只为登记聚合槽位而 compile；此时不能按基表 schema 注册
        #: 窗口趟，否则 OVER 的列下标会在聚合输出行上错位。
        self._suppress_window_passes: bool = False
        #: 当前 SELECT 的 WINDOW 子句：name -> 原始 WindowSpec（可能带 ref）。
        #: 由 bind_select 的作用域包装设置/恢复；命名引用在窗口调用处展开。
        self._named_windows: dict[str, Any] = {}
        #: 视图绑定时收集的基表列依赖：(表名, 列名)
        self.column_dependencies: set[tuple[str, str]] = set()
        #: 需要执行子查询时由执行器注入的钩子：
        #: (子查询 AST, 外层求值上下文, 外层 schema 链) -> 行列表
        self.subquery_runner: Optional[
            Callable[[Any, EvalContext, list[Schema]], Any]
        ] = None
        #: 当前查询可见的 CTE：name -> (已绑定计划, 输出列)
        self.ctes: dict[str, tuple[PlanNode, list[OutputColumn]]] = {}

    # -- 表达式 ---------------------------------------------------------

    def compile(
        self,
        expr: Expr,
        schema: Schema,
        *,
        allow_agg: bool = True,
    ) -> tuple[Callable[[EvalContext], Any], TypeSpec]:
        method = _DISPATCH.get(type(expr))
        if method is None:
            raise NotSupportedError(
                f"表达式 {type(expr).__name__} 尚不支持",
                hint="检查 SELECT / WHERE 里是否用了未实现的语法",
            )
        return method(self, expr, schema, allow_agg)

    def _compile_children(
        self, expr: Expr, schema: Schema, allow_agg: bool
    ) -> list[tuple[Callable, TypeSpec]]:
        return [self.compile(c, schema, allow_agg=allow_agg) for c in _children(expr)]

    # -- 各节点 ---------------------------------------------------------

    def _literal(self, expr: Literal, schema, allow_agg):
        value = expr.value
        if value is None:
            # SQL NULL 在 PostgreSQL 里是 unknown 类型，而不是 TEXT；
            # 让它在 UNION / CASE / 比较里被另一侧的真实类型吸收。
            return (lambda ctx: None), TypeSpec(DataType.TEXT, unknown=True)
        if isinstance(value, bool):
            return (lambda ctx: value), TypeSpec(DataType.BOOLEAN)
        if isinstance(value, int):
            return (lambda ctx: value), TypeSpec(DataType.INT)
        if isinstance(value, float):
            return (lambda ctx: value), TypeSpec(DataType.FLOAT)
        return (lambda ctx: value), TypeSpec(DataType.TEXT)

    def _param(self, expr: ParamRef, schema, allow_agg):
        index = expr.index - 1
        if index < 0 or index >= len(self.params):
            raise UndefinedParameterError(
                f"参数 ${expr.index} 没有绑定值",
                detail=f"本次调用提供了 {len(self.params)} 个参数",
                hint="扩展协议要在 Bind 里给参数赋值；简单查询里不支持 $n",
            )
        return self._literal(Literal(self.params[index]), schema, allow_agg)

    def _lambda(self, expr: Lambda, schema, allow_agg):
        prev = self._lambda_params
        self._lambda_params = prev | {p.lower() for p in expr.params}
        try:
            body_fn, body_type = self.compile(
                expr.body, schema, allow_agg=allow_agg
            )
        finally:
            self._lambda_params = prev
        return _LambdaValue(expr.params, body_fn, body_type), TypeSpec(DataType.ANY)

    def _column(self, expr: ColumnRef, schema, allow_agg):
        if expr.table is None and expr.name.lower() in self._lambda_params:
            return (
                lambda ctx, key=expr.name.lower(): ctx.locals.get(key),
                TypeSpec(DataType.ANY),
            )
        try:
            index = schema.resolve(expr.table, expr.name)
        except ColumnNotFoundError as outer_error:
            # 相关子查询：当前查询找不到时，再沿外层 schema 链由近到远
            # 查找。限定名（如 users.id）同样可以在外层命中。
            for depth, outer in enumerate(self.outer_schemas):
                try:
                    outer_index = outer.resolve(expr.table, expr.name)
                except ColumnNotFoundError:
                    continue
                self._record_column_dependency(outer.columns[outer_index])

                def _outer_value(ctx, d=depth, i=outer_index):
                    scope = ctx
                    for _ in range(d + 1):
                        scope = scope.parent
                    if scope is None:
                        raise BinderError("相关子查询缺少外层行")
                    return scope.row[i]

                return _outer_value, outer.type_of(outer_index)
            raise outer_error
        self._record_column_dependency(schema.columns[index])
        return (lambda ctx, i=index: ctx.row[i]), schema.type_of(index)

    def _record_column_dependency(self, col: SchemaColumn) -> None:
        if col.source_table:
            self.column_dependencies.add((col.source_table, col.name))

    def _star(self, expr: Star, schema, allow_agg):
        raise TypeMismatchError(
            "* 不能出现在这里",
            hint="* 只能用在 SELECT 列表或 COUNT(*) 中",
        )

    def _unary(self, expr: UnaryOp, schema, allow_agg):
        operand, t = self.compile(expr.operand, schema, allow_agg=allow_agg)
        if expr.op == "-":
            if not t.is_numeric and t.kind is not DataType.ANY:
                raise TypeMismatchError(
                    "一元负号只能作用于数值",
                    detail=f"实际类型 {t.sql}",
                )
            return (lambda ctx: None if operand(ctx) is None else -operand(ctx)), t
        if expr.op == "NOT":
            fn = operand

            def _not(ctx):
                v = fn(ctx)
                return None if v is None else (not v)

            return _not, TypeSpec(DataType.BOOLEAN)
        raise NotSupportedError(f"未知一元运算符 {expr.op}")

    def _binary(self, expr: BinaryOp, schema, allow_agg):
        left_fn, lt = self.compile(expr.left, schema, allow_agg=allow_agg)
        right_fn, rt = self.compile(expr.right, schema, allow_agg=allow_agg)
        op = expr.op

        if op in ("AND", "OR"):
            if op == "AND":

                def _and(ctx):
                    l = left_fn(ctx)
                    if l is False:
                        return False
                    r = right_fn(ctx)
                    if r is False:
                        return False
                    if l is None or r is None:
                        return None
                    return bool(l) and bool(r)

                return _and, TypeSpec(DataType.BOOLEAN)

            def _or(ctx):
                l = left_fn(ctx)
                if l is True:
                    return True
                r = right_fn(ctx)
                if r is True:
                    return True
                if l is None or r is None:
                    return None
                return bool(l) or bool(r)

            return _or, TypeSpec(DataType.BOOLEAN)

        if op in ("=", "<>", "<", "<=", ">", ">="):
            if not _comparable_types(lt, rt):
                raise TypeMismatchError(
                    f"无法比较 {lt.sql} 与 {rt.sql}",
                    detail=f"运算符 {op} 两侧的类型不兼容",
                    hint="用 CAST 显式转换后再比较",
                )
            return _make_comparison(op, left_fn, right_fn, lt, rt), TypeSpec(DataType.BOOLEAN)

        if op == "||":
            # 字符串拼接：SQL 的 || 对 NULL 是"传染"的——任一侧为 NULL 结果就是 NULL
            def _concat(ctx):
                a, b = left_fn(ctx), right_fn(ctx)
                if a is None or b is None:
                    return None
                if isinstance(a, (list, tuple)) or isinstance(b, (list, tuple)):
                    return (
                        (list(a) if isinstance(a, (list, tuple)) else [a])
                        + (list(b) if isinstance(b, (list, tuple)) else [b])
                    )
                return str(a) + str(b)

            return _concat, TypeSpec(DataType.TEXT)

        if op in ("+", "-", "*", "/", "%"):
            if op in ("+", "-", "*") and (
                _contains_interval(expr.left) or _contains_interval(expr.right)
            ):
                return _interval_arith(op, left_fn, right_fn), TypeSpec(DataType.ANY)
            if op in ("+", "-") and (
                lt.kind in (DataType.DATE, DataType.TIMESTAMP)
                or rt.kind in (DataType.DATE, DataType.TIMESTAMP)
            ):
                both_dates = (
                    op == "-"
                    and lt.kind in (DataType.DATE, DataType.TIMESTAMP)
                    and rt.kind in (DataType.DATE, DataType.TIMESTAMP)
                )

                def _date_arith(ctx):
                    a, b = left_fn(ctx), right_fn(ctx)
                    if a is None or b is None:
                        return None
                    if op == "+":
                        if isinstance(a, (datetime.date, datetime.datetime)) and isinstance(b, int) and not isinstance(b, bool):
                            return a + datetime.timedelta(days=b)
                        if isinstance(b, (datetime.date, datetime.datetime)) and isinstance(a, int) and not isinstance(a, bool):
                            return b + datetime.timedelta(days=a)
                    else:
                        if isinstance(a, (datetime.date, datetime.datetime)) and isinstance(b, int) and not isinstance(b, bool):
                            return a - datetime.timedelta(days=b)
                        if isinstance(a, (datetime.date, datetime.datetime)) and isinstance(b, (datetime.date, datetime.datetime)):
                            return (a - b).days
                    raise TypeMismatchError(
                        f"运算符 {op} 不支持 {lt.sql} 与 {rt.sql}",
                    )

                return _date_arith, (
                    _INT_TYPE if both_dates else TypeSpec(DataType.DATE)
                )
            if lt.kind is DataType.ANY or rt.kind is DataType.ANY:
                pass
            elif lt.unknown or rt.unknown:
                other = rt if lt.unknown else lt
                if other.unknown:
                    return (lambda ctx: None), TypeSpec(DataType.TEXT, unknown=True)
                if not other.is_numeric:
                    raise TypeMismatchError(
                        f"运算符 {op} 需要数值操作数",
                        detail=f"未知类型 NULL 与 {other.sql}",
                    )
                # NULL + 1 的结果类型由另一侧决定，运行时直接传播 NULL。
                return (lambda ctx: None), other
            elif not lt.is_numeric or not rt.is_numeric:
                raise TypeMismatchError(
                    f"运算符 {op} 需要数值操作数",
                    detail=f"左边 {lt.sql}，右边 {rt.sql}",
                )
            result_type = (
                TypeSpec(DataType.FLOAT)
                if lt.kind is DataType.FLOAT or rt.kind is DataType.FLOAT or op == "/"
                else TypeSpec(DataType.INT)
            )

            def _arith(ctx):
                a, b = left_fn(ctx), right_fn(ctx)
                if a is None or b is None:
                    return None
                if op == "+":
                    return a + b
                if op == "-":
                    return a - b
                if op == "*":
                    return a * b
                if op == "/":
                    if b == 0:
                        raise TypeMismatchError(
                            "除数为 0",
                            hint="SQL 语义里除以 0 是错误，不是返回 NULL",
                        )
                    return a / b
                if b == 0:
                    raise TypeMismatchError("取模的除数为 0")
                # SQL 取模符号跟随被除数（向零截断），不是 Python 的向下取整余数。
                if isinstance(a, int) and isinstance(b, int):
                    r = abs(a) % abs(b)
                    return -r if a < 0 else r
                return math.fmod(a, b)

            return _arith, result_type

        raise NotSupportedError(f"未知二元运算符 {op}")

    def _is_null(self, expr: IsNull, schema, allow_agg):
        fn, _ = self.compile(expr.operand, schema, allow_agg=allow_agg)
        negated = expr.negated
        return (lambda ctx: (fn(ctx) is not None) if negated else (fn(ctx) is None)), TypeSpec(
            DataType.BOOLEAN
        )

    def _is_distinct(self, expr: IsDistinct, schema, allow_agg):
        left_fn, _ = self.compile(expr.left, schema, allow_agg=allow_agg)
        right_fn, _ = self.compile(expr.right, schema, allow_agg=allow_agg)
        negated = expr.negated

        def _distinct(ctx):
            left = left_fn(ctx)
            right = right_fn(ctx)
            # IS NOT DISTINCT FROM 把两个 NULL 视为相等；IS DISTINCT FROM 反之。
            equal = left == right
            return equal if negated else not equal

        return _distinct, TypeSpec(DataType.BOOLEAN)

    def _is_truth(self, expr: IsTruth, schema, allow_agg):
        """``x IS [NOT] TRUE / FALSE / UNKNOWN``：把三值状态压成确定的两值。

        与 ``x = TRUE`` 的关键差别是**永不返回 NULL**：

        - ``NULL IS TRUE`` → FALSE（``NULL = TRUE`` 是 NULL）
        - ``NULL IS FALSE`` → FALSE（``NULL = FALSE`` 是 NULL）
        - ``NULL IS UNKNOWN`` → TRUE

        正因为它把谓词塌成一个确定的 0/1，NoREC 才能拿它做参照形式：
        ``SUM(count)`` 与 ``COUNT(*)`` 必须相等，任何 NULL 语义漂移都会露出来。
        """
        fn, operand_type = self.compile(expr.operand, schema, allow_agg=allow_agg)
        # 操作数必须是布尔：``5 IS TRUE`` 在 PostgreSQL 里是类型错误，不是
        # "非零为真"。unknown（NULL 字面量）按布尔吸收，与 ``NULL IS TRUE``
        # 返回 FALSE 的语义一致。
        if not operand_type.unknown and operand_type.kind is not DataType.BOOLEAN:
            raise TypeMismatchError(
                "IS TRUE/FALSE/UNKNOWN 的操作数必须是布尔表达式",
                detail=f"实际类型 {operand_type.sql}",
            )
        target = expr.value
        negated = expr.negated

        def _truth(ctx):
            value = fn(ctx)
            state = None if value is None else bool(value)
            hit = state is target
            return (not hit) if negated else hit

        return _truth, TypeSpec(DataType.BOOLEAN)

    def _in_list(self, expr: InList, schema, allow_agg):
        fn, _ = self.compile(expr.operand, schema, allow_agg=allow_agg)
        items = [self.compile(i, schema, allow_agg=allow_agg)[0] for i in expr.items]
        negated = expr.negated

        def _in(ctx):
            value = fn(ctx)
            state = _in_three_valued(value, [item(ctx) for item in items])
            if state is None:
                return None
            return (not state) if negated else state

        return _in, TypeSpec(DataType.BOOLEAN)

    def _grouping_indicator(self, expr: GroupingIndicator, schema, allow_agg):
        try:
            index = schema.resolve(None, "$grouping")
        except ColumnNotFoundError:
            # 首遍编译只为登记聚合槽位，此时还在基表 schema 上。
            if allow_agg:
                return lambda ctx: 0, TypeSpec(DataType.INT)
            raise
        if expr.all_groups:
            return lambda ctx, i=index: ctx.row[i], TypeSpec(DataType.INT)
        n = len(expr.indices)
        indices = expr.indices

        def _mask(ctx):
            raw = ctx.row[index]
            return sum(
                (1 << (n - 1 - k)) for k, g in enumerate(indices) if raw & (1 << (group_count - 1 - g))
            )

        group_count = getattr(self, "_grouping_count", 0)
        return _mask, TypeSpec(DataType.INT)

    def _row_value(self, expr: RowValue, schema, allow_agg):
        compiled = [self.compile(item, schema, allow_agg=allow_agg) for item in expr.items]
        fns = [fn for fn, _ in compiled]
        row_type = _RowType(tuple(t for _, t in compiled))
        return (lambda ctx: tuple(fn(ctx) for fn in fns)), row_type

    def _list_literal(self, expr: ListLiteral, schema, allow_agg):
        compiled = [self.compile(item, schema, allow_agg=allow_agg) for item in expr.items]
        fns = [fn for fn, _ in compiled]
        return (lambda ctx: [fn(ctx) for fn in fns]), TypeSpec(
            DataType.TEXT, element=_combine_types([t for _, t in compiled])
        )

    def _struct_literal(self, expr: StructLiteral, schema, allow_agg):
        compiled = [
            (
                self.compile(k, schema, allow_agg=allow_agg)[0],
                self.compile(v, schema, allow_agg=allow_agg)[0],
            )
            for k, v in expr.fields
        ]
        return (
            lambda ctx: {k(ctx): v(ctx) for k, v in compiled},
            TypeSpec(DataType.ANY),
        )

    def _typed_literal(self, expr: TypedLiteral, schema, allow_agg):
        try:
            if expr.kind == "DATE":
                return (lambda _ctx: datetime.date.fromisoformat(expr.value)), TypeSpec(
                    DataType.DATE
                )
            if expr.kind == "TIMESTAMP":
                return (
                    lambda _ctx: datetime.datetime.fromisoformat(expr.value)
                ), TypeSpec(DataType.TIMESTAMP)
            return (lambda _ctx: datetime.time.fromisoformat(expr.value)), TypeSpec(
                DataType.TIME
            )
        except ValueError as exc:
            raise BinderError(f"非法的 {expr.kind} 字面量 {expr.value!r}") from exc

    def _interval_literal(self, expr: IntervalLiteral, schema, allow_agg):
        value = _interval_value(expr)
        return (lambda _ctx: value), TypeSpec(DataType.ANY)

    def _subscript(self, expr: Subscript, schema, allow_agg):
        value_fn, value_type = self.compile(expr.value, schema, allow_agg=allow_agg)
        index_fn, _ = self.compile(expr.index, schema, allow_agg=allow_agg)

        def _get(ctx):
            seq = value_fn(ctx)
            idx = index_fn(ctx)
            if seq is None or idx is None:
                return None
            if isinstance(seq, dict):
                if idx in seq:
                    return seq[idx]
                if isinstance(idx, str):
                    raise BinderError(f'STRUCT 中不存在键 "{idx}"')
                return None
            if isinstance(idx, bool) or not isinstance(idx, (int, float)):
                raise TypeMismatchError("列表下标必须是整数")
            i = int(idx)
            if i == 0:
                return None
            if isinstance(seq, (list, tuple, str)):
                pos = i - 1 if i > 0 else i
                return seq[pos] if -len(seq) <= pos < len(seq) else None
            raise TypeMismatchError("下标操作只支持列表或字符串")

        result_type = value_type.element or TypeSpec(DataType.TEXT)
        return _get, result_type

    def _slice(self, expr: Slice, schema, allow_agg):
        value_fn, value_type = self.compile(expr.value, schema, allow_agg=allow_agg)
        low_fn = self.compile(expr.low, schema, allow_agg=allow_agg)[0] if expr.low else None
        high_fn = self.compile(expr.high, schema, allow_agg=allow_agg)[0] if expr.high else None

        has_low = expr.low is not None
        has_high = expr.high is not None

        def _get(ctx):
            seq = value_fn(ctx)
            low = low_fn(ctx) if has_low else 1
            high = high_fn(ctx) if has_high else (len(seq) if seq is not None else 1)
            if seq is None or low is None or high is None:
                return None
            if isinstance(low, bool) or not isinstance(low, (int, float)):
                raise TypeMismatchError("切片边界必须是整数")
            if isinstance(high, bool) or not isinstance(high, (int, float)):
                raise TypeMismatchError("切片边界必须是整数")
            if not isinstance(seq, (list, tuple, str)):
                raise TypeMismatchError("切片操作只支持列表或字符串")
            n = len(seq)
            lo = int(low)
            hi = int(high)
            if lo < 0:
                lo = n + lo + 1
            if hi < 0:
                hi = n + hi + 1
            start = max(1, min(lo, n + 1))
            end = max(0, min(hi, n))
            return seq[start - 1 : end]

        return _get, value_type

    def _unnest(self, expr: Unnest, schema, allow_agg):
        fn, _ = self.compile(expr.expr, schema, allow_agg=allow_agg)

        def _expand(ctx):
            value = fn(ctx)
            return value if isinstance(value, (list, tuple)) else None

        _expand._unnest = True
        return _expand, TypeSpec(DataType.TEXT)

    def _between(self, expr: Between, schema, allow_agg):
        fn, _ = self.compile(expr.operand, schema, allow_agg=allow_agg)
        low, _ = self.compile(expr.low, schema, allow_agg=allow_agg)
        high, _ = self.compile(expr.high, schema, allow_agg=allow_agg)
        negated = expr.negated

        def _between(ctx):
            v = fn(ctx)
            lo, hi = low(ctx), high(ctx)
            if v is None or lo is None or hi is None:
                return None
            try:
                inside = lo <= v <= hi
            except TypeError as exc:
                raise TypeMismatchError(
                    "BETWEEN 两端的类型与比较值不兼容",
                    detail=str(exc),
                    hint="用 CAST 显式转换后再比较",
                ) from exc
            return (not inside) if negated else inside

        return _between, TypeSpec(DataType.BOOLEAN)

    def _like(self, expr: Like, schema, allow_agg):
        fn, _ = self.compile(expr.operand, schema, allow_agg=allow_agg)
        pat, _ = self.compile(expr.pattern, schema, allow_agg=allow_agg)
        esc = (
            self.compile(expr.escape, schema, allow_agg=allow_agg)[0]
            if expr.escape is not None
            else None
        )
        negated = expr.negated
        import re

        # 常量模式的转义/语法错误必须在绑定期抛出：页级指纹剪枝可能把
        # 全部页剪掉（匹配行为空），行求值永远不会执行，惰性校验的错误
        # 会被剪枝静默吞掉（test_like_escape 回归）。
        if isinstance(expr.pattern, Literal) and expr.pattern.value is not None:
            esc_val = (
                expr.escape.value
                if isinstance(expr.escape, Literal) and expr.escape.value is not None
                else None
            )
            _like_to_regex(expr.pattern.value, esc_val)

        cache: dict[tuple[str, str], Any] = {}

        def _like(ctx):
            value = fn(ctx)
            pattern = pat(ctx)
            escape = esc(ctx) if esc is not None else None
            if value is None or pattern is None:
                return None
            if expr.similar:
                key = ("similar", pattern)
                rx = cache.get(key)
                if rx is None:
                    rx = re.compile(pattern, re.DOTALL)
                    if len(cache) < 256:
                        cache[key] = rx
                hit = rx.fullmatch(str(value)) is not None
                return (not hit) if negated else hit
            if escape is not None:
                if not isinstance(escape, str) or len(escape) != 1:
                    raise TypeMismatchError(
                        "LIKE ESCAPE 必须是单个字符",
                        detail=f"实际值：{escape!r}",
                    )
            key = (pattern, escape)
            rx = cache.get(key)
            if rx is None:
                rx = re.compile(
                    _like_to_regex(pattern, escape),
                    re.DOTALL | (re.IGNORECASE if expr.case_insensitive else 0),
                )
                if len(cache) < 256:
                    cache[key] = rx
            hit = rx.fullmatch(str(value)) is not None
            return (not hit) if negated else hit

        return _like, TypeSpec(DataType.BOOLEAN)

    def _function(self, expr: FunctionCall, schema, allow_agg):
        name = expr.name.upper()
        decl = self.macros.get(name.lower())
        if decl is not None:
            if len(expr.args) != len(decl.params):
                raise BinderError(
                    f"宏 {name} 需要 {len(decl.params)} 个参数",
                    detail=f"实际传入 {len(expr.args)} 个",
                )
            binds = {p.lower(): a for p, a in zip(decl.params, expr.args)}
            body = self._expand_macro(decl.body, binds)
            return self.compile(body, schema, allow_agg=allow_agg)
        if expr.filter is not None and name not in AGGREGATE_FUNCTIONS:
            raise NotSupportedError("FILTER 子句只能用于聚合函数")
        if expr.order_by and name not in AGGREGATE_FUNCTIONS:
            raise NotSupportedError("ORDER BY 只能出现在聚合函数内部")
        if expr.over is not None:
            if not self._window_allowed:
                raise NotSupportedError(
                    "窗口函数不能出现在这里",
                    detail="WHERE / GROUP BY / HAVING / 窗口定义内部不允许窗口调用",
                    hint="把窗口函数放到 SELECT 列表或最外层 ORDER BY",
                )
            if name not in WINDOW_FUNCTIONS:
                raise NotSupportedError(
                    f"函数 {name} 不支持 OVER 子句",
                    hint="窗口函数支持 ROW_NUMBER/RANK/DENSE_RANK/NTILE/LAG/LEAD/"
                    "FIRST_VALUE/LAST_VALUE/NTH_VALUE/PERCENT_RANK/CUME_DIST/"
                    "COUNT/SUM/AVG/MIN/MAX",
                )
            return self._window_ref(expr, schema)
        if name in AGGREGATE_FUNCTIONS:
            if not allow_agg:
                raise NotSupportedError(
                    "聚合函数不能出现在这里",
                    detail="WHERE / GROUP BY 里不允许聚合",
                    hint="把聚合放到 SELECT 或 HAVING",
                )
            return self._aggregate_ref(expr, schema)

        args = [self.compile(a, schema, allow_agg=allow_agg) for a in expr.args]
        build = _SCALAR_FUNCTIONS.get(name)
        if build is None:
            raise NotSupportedError(
                f"函数 {name} 尚未实现",
                hint="支持 COUNT/SUM/AVG/MIN/MAX/STDDEV/VARIANCE/MEDIAN/PERCENTILE_CONT/"
                "PERCENTILE_DISC/CORR/APPROX_QUANTILE/LENGTH/UPPER/LOWER/ABS/COALESCE "
                "DATE_TRUNC/EXTRACT/DATE_ADD/DATE_DIFF 及 Allen 区间谓词",
            )
        return build(args)

    def _aggregate_ref(self, expr: FunctionCall, schema):
        key = id(expr)
        slot = self._agg_slots.get(key)
        if slot is None:
            spec = self._make_agg_spec(expr, schema)
            slot = len(self._agg_specs)
            self._agg_specs.append(spec)
            self._agg_slots[key] = slot

        # 聚合输出行 = 分组列 + 聚合结果，因此聚合结果的物理下标是
        # ``_agg_base + slot``。这里直接按 row 下标读，避免再引入一层上下文。
        def _ref(ctx, i=self._agg_base + slot):
            return ctx.row[i]

        return _ref, self._agg_specs[slot].result_type

    # -- 窗口函数 -------------------------------------------------------

    def _window_ref(self, expr: FunctionCall, schema):
        """登记一个窗口调用，返回"读结果列"的取值函数。

        相同 ``OVER`` 子句的调用合并到同一趟（同一份 PARTITION BY + ORDER BY
        排序），结果按出现顺序追加在子节点输出之后。这里返回的函数只是按
        行下标读——真正算值在 ``Window`` 节点里做，所以窗口调用不能被下推
        到 WHERE / GROUP BY（语法层已经拦住了）。
        """
        spec = expr.over
        assert spec is not None
        if self._suppress_window_passes:
            return (lambda ctx: None, self._window_result_type(expr, schema))
        # 命名窗口（OVER w / OVER (w ...)）先展开成完整定义：pass 的
        # PARTITION BY / ORDER BY 必须按展开后的 spec 编译，否则继承的
        # 排序/分区会丢失。
        spec = self._expand_window_spec(spec)
        # key 用展开后的 spec 渲染整调用，保证 OVER w 与其等价的内联定义
        # render 文本相同、合并到同一趟（差分验证的基础）；函数名与参数
        # 仍由 render_expr 自然参与。
        key = render_expr(dataclasses.replace(expr, over=spec)).lower()
        cell = self._window_cells.get(key)
        result_type = self._window_result_type(expr, schema)
        if cell is None:
            # 参数和 PARTITION BY / ORDER BY 里都不允许再出现窗口调用，
            # 所以整段编译都在"禁止窗口"的上下文里做。
            with self._windows_disallowed():
                call = self._make_window_call(expr, schema)
                pass_index = self._find_or_add_window_pass(spec, schema)
            call.key = key
            call.result_type = result_type
            window_pass = self._window_passes[pass_index]
            window_pass.calls.append(call)
            # 行下标要等所有趟都登记完才知道（每趟宽度 = 该趟调用数），
            # 所以先留一个待填的格子，建 Window 节点时统一填。
            cell = [self._window_base]
            self._window_cells[key] = cell

        def _ref(ctx, cell=cell):
            return ctx.row[cell[0]]

        return _ref, result_type

    def _find_or_add_window_pass(self, spec, schema) -> int:
        """按 ``OVER`` 子句的渲染文本找已有的趟，找不到就新建一趟。"""
        key = spec.render().lower()
        existing = self._window_pass_keys.get(key)
        if existing is not None:
            return existing
        # 窗口定义内部不能再出现窗口调用（SQL 标准禁止嵌套窗口）。
        with self._windows_disallowed():
            partition_fns = [
                self.compile(e, schema, allow_agg=False)[0] for e in spec.partition_by
            ]
            order_specs = []
            order_types = []
            for item in spec.order_by:
                fn, order_type = self.compile(item.expr, schema, allow_agg=False)
                order_specs.append((fn, item.descending, item.nulls_first))
                order_types.append(order_type)
        frame = _parse_window_frame(spec.frame, order_types)
        self._window_passes.append(
            WindowPass(
                partition_fns=partition_fns,
                order_specs=order_specs,
                frame=frame,
            )
        )
        index = len(self._window_passes) - 1
        self._window_pass_keys[key] = index
        return index

    @contextmanager
    def _windows_disallowed(self):
        """在 with 块内禁止窗口调用（用于 WHERE / GROUP BY / 窗口自身定义）。"""
        previous = self._window_allowed
        self._window_allowed = False
        try:
            yield
        finally:
            self._window_allowed = previous

    def _build_window_node(self, child: PlanNode) -> Optional[Window]:
        """把所有窗口调用的结果列接在 ``child`` 之后。

        没有窗口调用时返回 None（不改变计划）。行下标在此时才定下来：每趟
        的宽度等于该趟的调用数，前一趟的宽度决定后一趟的起点。
        """
        if not self._window_passes:
            return None

        columns = list(child.columns)
        describe_parts: list[str] = []
        # 每趟的调用依次占一列，起点 = 子节点宽度 + 前面各趟的宽度之和。
        offset = self._window_base
        for window_pass in self._window_passes:
            for call in window_pass.calls:
                assert call.result_type is not None
                columns.append(
                    OutputColumn(
                        f"$w{len(columns) - self._window_base}", call.result_type
                    )
                )
                describe_parts.append(_describe_window_call(call))
                cell = self._window_cells.get(call.key)
                if cell is not None:
                    cell[0] = offset
                offset += 1

        return Window(
            child=child,
            # 外层 bind_select 会 reset_aggregates() 清空 _window_passes；
            # CTE/派生表里的 Window 节点必须与 binder 状态解耦，否则其
            # specs 会被清空、窗口列不再追加，导致引用窗口列的投影越界。
            specs=list(self._window_passes),
            describe_parts=describe_parts,
            columns=columns,
            estimated=CostEstimate(
                rows=self._node_estimate(child).rows,
                cpu=float(self._node_estimate(child).rows)
                * max(1, len(self._window_passes)),
                confidence=self._node_estimate(child).confidence,
                algorithm="window",
                reason=f"{len(self._window_passes)} 趟窗口",
            ),
        )

    def _make_window_call(self, expr: FunctionCall, schema) -> WindowCall:
        kind = expr.name.upper()
        if kind in WINDOW_RANKING or kind == "NTILE":
            if kind == "NTILE":
                if len(expr.args) != 1:
                    raise TypeMismatchError("NTILE 需要且只需要 1 个参数")
                fn, _ = self.compile(expr.args[0], schema, allow_agg=False)
                return WindowCall(kind, fn)
            if expr.args:
                raise TypeMismatchError(f"{kind} 不接受参数")
            return WindowCall(kind)

        if kind in ("LAG", "LEAD"):
            if not 1 <= len(expr.args) <= 3:
                raise TypeMismatchError(
                    f"{kind} 需要 1 到 3 个参数",
                    detail="用法：LAG(expr [, offset [, default]])",
                )
            fn, _ = self.compile(expr.args[0], schema, allow_agg=False)
            offset = 1
            if len(expr.args) >= 2:
                literal = expr.args[1]
                if not isinstance(literal, Literal) or not isinstance(
                    literal.value, int
                ):
                    raise NotSupportedError(
                        f"{kind} 的偏移量必须是整数字面量",
                        hint="写成 LAG(x, 2) 而不是 LAG(x, 1+1)",
                    )
                offset = int(literal.value)
                if offset < 0:
                    raise TypeMismatchError(f"{kind} 的偏移量不能是负数")
            default_fn = None
            if len(expr.args) == 3:
                default_fn, _ = self.compile(expr.args[2], schema, allow_agg=False)
            return WindowCall(
                kind, fn, offset=offset, default_fn=default_fn,
                ignore_nulls=expr.ignore_nulls,
            )

        if kind in ("FIRST_VALUE", "LAST_VALUE"):
            if len(expr.args) != 1:
                raise TypeMismatchError(f"{kind} 需要且只需要 1 个参数")
            fn, _ = self.compile(expr.args[0], schema, allow_agg=False)
            return WindowCall(kind, fn, ignore_nulls=expr.ignore_nulls)

        if kind == "NTH_VALUE":
            if len(expr.args) != 2:
                raise TypeMismatchError("NTH_VALUE 需要且只需要 2 个参数")
            fn, _ = self.compile(expr.args[0], schema, allow_agg=False)
            literal = expr.args[1]
            if not isinstance(literal, Literal) or not isinstance(literal.value, int):
                raise NotSupportedError(
                    "NTH_VALUE 的行号必须是整数字面量",
                    hint="写成 NTH_VALUE(x, 2) 而不是 NTH_VALUE(x, 1+1)",
                )
            n = int(literal.value)
            if n < 1:
                raise TypeMismatchError("NTH_VALUE 的行号必须是正整数")
            return WindowCall(kind, fn, offset=n, ignore_nulls=expr.ignore_nulls)

        # COUNT/SUM/AVG/MIN/MAX 当窗口聚合用。
        if kind == "COUNT" and len(expr.args) == 1 and isinstance(expr.args[0], Star):
            return WindowCall(kind, None, distinct=expr.distinct)
        if len(expr.args) != 1:
            raise TypeMismatchError(f"{kind} 需要且只需要 1 个参数")
        fn, _ = self.compile(expr.args[0], schema, allow_agg=False)
        return WindowCall(kind, fn, distinct=expr.distinct)

    def _window_result_type(self, expr: FunctionCall, schema) -> TypeSpec:
        """窗口调用的输出类型：排名类是 BIGINT，其余跟参数走。"""
        kind = expr.name.upper()
        if kind in ("ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE", "COUNT"):
            return TypeSpec(DataType.BIGINT)
        if kind in ("PERCENT_RANK", "CUME_DIST"):
            return TypeSpec(DataType.FLOAT)
        if kind == "AVG":
            return TypeSpec(DataType.FLOAT)
        if expr.args and not isinstance(expr.args[0], Star):
            return self.compile(expr.args[0], schema, allow_agg=False)[1]
        return TypeSpec(DataType.TEXT, unknown=True)

    def _make_agg_spec(self, expr: FunctionCall, schema) -> AggSpec:
        kind = expr.name.upper()
        filter_fn = None
        if expr.filter is not None:
            with self._windows_disallowed():
                filter_fn, filter_type = self.compile(expr.filter, schema, allow_agg=False)
            if not filter_type.unknown and filter_type.kind != DataType.BOOLEAN:
                raise TypeMismatchError(
                    "FILTER 条件需要布尔表达式",
                    detail=f"实际类型 {filter_type.sql}",
                )
        order_fns = []
        if expr.order_by:
            with self._windows_disallowed():
                for item in expr.order_by:
                    fn, _ = self.compile(item.expr, schema, allow_agg=False)
                    order_fns.append((fn, item.descending, item.nulls_first))
        if kind == "COUNT" and len(expr.args) == 1 and isinstance(expr.args[0], Star):
            return AggSpec(kind, None, expr.distinct, TypeSpec(DataType.BIGINT), filter=filter_fn,
                           order_fns=tuple(order_fns))
        if kind in ("STRING_AGG", "GROUP_CONCAT"):
            if len(expr.args) != 2:
                raise TypeMismatchError(f"{kind} 需要 2 个参数：STRING_AGG(expr, delimiter)")
            with self._windows_disallowed():
                arg_fn, _ = self.compile(expr.args[0], schema, allow_agg=False)
                delim_fn, _ = self.compile(expr.args[1], schema, allow_agg=False)
            return AggSpec(
                kind, arg_fn, expr.distinct, TypeSpec(DataType.TEXT),
                extra=delim_fn, filter=filter_fn, order_fns=tuple(order_fns),
            )
        if kind in ("ARG_MAX", "ARG_MIN"):
            if len(expr.args) != 2:
                raise TypeMismatchError(f"{kind} 需要 2 个参数：{kind}(arg, val)")
            with self._windows_disallowed():
                arg_fn, arg_type = self.compile(expr.args[0], schema, allow_agg=False)
                val_fn, val_type = self.compile(expr.args[1], schema, allow_agg=False)
            if not val_type.unknown and not val_type.is_numeric:
                raise TypeMismatchError(f"{kind} 的第二个参数需要数值", detail=f"实际类型 {val_type.sql}")
            return AggSpec(
                kind, arg_fn, expr.distinct, arg_type, extra=val_fn,
                filter=filter_fn, order_fns=tuple(order_fns),
            )
        if kind in ("LIST", "ARRAY_AGG"):
            if len(expr.args) != 1:
                raise TypeMismatchError(f"{kind} 需要且只需要 1 个参数")
            with self._windows_disallowed():
                arg_fn, _ = self.compile(expr.args[0], schema, allow_agg=False)
            return AggSpec(
                kind, arg_fn, expr.distinct, TypeSpec(DataType.TEXT),
                filter=filter_fn, order_fns=tuple(order_fns),
            )
        if kind in STAT_AGGREGATES:
            nargs = 2 if kind in (
                "PERCENTILE_CONT", "PERCENTILE_DISC", "CORR", "APPROX_QUANTILE"
            ) else 1
            if len(expr.args) != nargs:
                raise TypeMismatchError(f"{kind} 需要且只需要 {nargs} 个参数")
            if nargs == 2 and expr.distinct:
                # 累积器只对第一个参数去重，双参数聚合的 DISTINCT 语义
                # 需要对 (y, x) 成对去重，直接拒绝避免静默错结果。
                raise NotSupportedError(f"{kind} 不支持 DISTINCT")
            # Stratum 语法：PERCENTILE_CONT(fraction, column)（分位在前）；
            # CORR(y, x)、APPROX_QUANTILE(column, fraction)（数值在前）。
            if kind in ("PERCENTILE_CONT", "PERCENTILE_DISC"):
                value_expr, second_expr = expr.args[1], expr.args[0]
            elif nargs == 2:
                value_expr, second_expr = expr.args[0], expr.args[1]
            else:
                value_expr, second_expr = expr.args[0], None
            with self._windows_disallowed():
                arg_fn, arg_type = self.compile(value_expr, schema, allow_agg=False)
                extra = None
                if second_expr is not None:
                    extra, second_type = self.compile(second_expr, schema, allow_agg=False)
                    if not second_type.unknown and not second_type.is_numeric:
                        raise TypeMismatchError(
                            f"{kind} 的第二个参数需要数值",
                            detail=f"实际类型 {second_type.sql}",
                        )
            if not arg_type.unknown and not arg_type.is_numeric:
                raise TypeMismatchError(
                    f"{kind} 需要数值参数",
                    detail=f"实际类型 {arg_type.sql}",
                )
            if kind == "APPROX_QUANTILE" and extra is not None:
                def _check_fraction(ctx, extra=extra):
                    p = extra(ctx)
                    if p is not None and (
                        isinstance(p, bool)
                        or not isinstance(p, (int, float))
                        or not (0.0 <= float(p) <= 1.0)
                    ):
                        raise TypeMismatchError(
                            "APPROX_QUANTILE 的分位参数必须是 0 到 1 之间的数值",
                            detail=f"实际值 {p!r}",
                        )
                    return p
                extra = _check_fraction
            return AggSpec(
                kind, arg_fn, expr.distinct, TypeSpec(DataType.FLOAT), extra, filter=filter_fn,
                order_fns=tuple(order_fns),
            )
        if len(expr.args) != 1:
            raise TypeMismatchError(f"{kind} 需要且只需要 1 个参数")
        # 聚合的参数里不能出现窗口调用（``SUM(SUM(v) OVER ())`` 非法）：
        # 分组聚合先于窗口求值，窗口结果此时还不存在。
        with self._windows_disallowed():
            arg_fn, arg_type = self.compile(expr.args[0], schema, allow_agg=False)
        if kind in ("SUM", "AVG") and arg_type.unknown:
            # SUM(NULL) / AVG(NULL) 的结果是 NULL；类型由各自聚合语义决定。
            result = (
                TypeSpec(DataType.TEXT, unknown=True)
                if kind == "SUM"
                else TypeSpec(DataType.FLOAT)
            )
            return AggSpec(kind, arg_fn, expr.distinct, result, filter=filter_fn)
        if kind in ("SUM", "AVG") and not arg_type.is_numeric:
            raise TypeMismatchError(
                f"{kind} 需要数值参数",
                detail=f"实际类型 {arg_type.sql}",
            )
        result = {
            "COUNT": TypeSpec(DataType.BIGINT),
            "SUM": arg_type,
            "AVG": TypeSpec(DataType.FLOAT),
            "MIN": arg_type,
            "MAX": arg_type,
            "MODE": arg_type,
            "APPROX_COUNT_DISTINCT": TypeSpec(DataType.BIGINT),
        }[kind]
        return AggSpec(kind, arg_fn, expr.distinct, result, filter=filter_fn,
                       order_fns=tuple(order_fns))

    def _cast(self, expr: Cast, schema, allow_agg):
        fn, _ = self.compile(expr.operand, schema, allow_agg=allow_agg)
        target = expr.target

        def _cast(ctx):
            value = fn(ctx)
            if value is None:
                return None
            if target.element is not None:
                if not isinstance(value, (list, tuple)):
                    if expr.try_cast:
                        return None
                    raise TypeMismatchError(f"无法把 {value!r} 转换成 {target.sql}")
                elem = target.element
                out = []
                for item in value:
                    if item is None:
                        out.append(None)
                        continue
                    try:
                        if elem.kind in (DataType.TEXT, DataType.VARCHAR) and not isinstance(item, str):
                            out.append("true" if item is True else "false" if item is False else str(item))
                        else:
                            out.append(elem.coerce(item))
                    except (ValueError, TypeMismatchError) as exc:
                        if expr.try_cast:
                            return None
                        raise TypeMismatchError(
                            f"无法把 {item!r} 转换成 {elem.sql}", detail=str(exc)
                        ) from exc
                return out
            if target.kind in (DataType.TEXT, DataType.VARCHAR) and not isinstance(value, str):
                # 显式 CAST 允许数值/布尔转文本；coerce 只接收字符串。
                value = ("true" if value else "false") if isinstance(value, bool) else str(value)
            if isinstance(value, float) and target.kind in (DataType.INT, DataType.BIGINT):
                # 显式 FLOAT（IEEE double）→整数按最近偶数（banker's rounding）
                # 对齐 DuckDB 的 DOUBLE→INT 与 PostgreSQL rint()；隐式转换仍
                # 禁止 FLOAT→INT，避免静默丢精度。
                if not math.isfinite(value):
                    raise TypeMismatchError(f"无法把 {value!r} 转换成 {target.sql}")
                value = int(round(value))
            elif isinstance(value, str) and target.kind in (DataType.INT, DataType.BIGINT):
                # DuckDB 把含小数点/指数的字符串先解释成浮点再舍入；
                # 纯整数字符串仍走 coerce 的严格解析与范围检查。
                if "." in value or "e" in value.lower():
                    try:
                        parsed = float(value)
                        if math.isfinite(parsed):
                            value = int(round(parsed))
                    except ValueError:
                        pass
            try:
                return target.coerce(value)
            except (ValueError, TypeMismatchError) as exc:
                if expr.try_cast:
                    return None
                raise TypeMismatchError(
                    f"无法把 {value!r} 转换成 {target.sql}",
                    detail=str(exc),
                ) from exc

        return _cast, target

    def _case(self, expr: CaseWhen, schema, allow_agg):
        operand_fn = None
        if expr.operand is not None:
            operand_fn, _ = self.compile(expr.operand, schema, allow_agg=allow_agg)

        tests: list[tuple[Callable[[EvalContext], bool], Callable[[EvalContext], Any]]] = []
        result_type: Optional[TypeSpec] = None

        for cond, value in expr.branches:
            cond_fn, cond_type = self.compile(cond, schema, allow_agg=allow_agg)
            if operand_fn is None:
                if cond_type.kind != DataType.BOOLEAN:
                    raise TypeMismatchError(
                        "CASE WHEN 的条件必须是布尔值",
                        detail=f"实际类型 {cond_type.sql}",
                        hint="写成 WHEN age > 18 THEN ... 这种能产生布尔值的比较",
                    )
                test = _bool_test(cond_fn)
            else:
                test = _equality_test(operand_fn, cond_fn)

            value_fn, value_type = self.compile(value, schema, allow_agg=allow_agg)
            result_type = _merge_branch_types(result_type, value_type)
            tests.append((test, value_fn))

        otherwise_fn = None
        if expr.otherwise is not None:
            otherwise_fn, other_type = self.compile(expr.otherwise, schema, allow_agg=allow_agg)
            result_type = _merge_branch_types(result_type, other_type)

        if result_type is None:
            result_type = TypeSpec(DataType.TEXT)

        def _case(ctx):
            for test, value in tests:
                if test(ctx):
                    return value(ctx)
            return otherwise_fn(ctx) if otherwise_fn is not None else None

        return _case, result_type

    def _scalar_subquery(self, expr: ScalarSubquery, schema, allow_agg):
        runner = self.subquery_runner
        if runner is None:
            raise NotSupportedError("子查询在当前上下文不可用")
        outer_schemas = [schema] + self.outer_schemas

        def _sub(ctx):
            rows = runner(expr.query, ctx, outer_schemas) or []
            if not rows:
                return None
            if len(rows) > 1:
                raise TypeMismatchError(
                    "标量子查询返回了多行",
                    detail=f"实际返回 {len(rows)} 行",
                    hint="用 LIMIT 1，或改用 IN / EXISTS",
                )
            return rows[0][0]

        type_spec = self._scalar_subquery_type(expr.query, schema)
        return _sub, type_spec

    def _scalar_subquery_type(self, query, schema) -> TypeSpec:
        """只绑定、不执行，用输出列推断标量子查询的静态类型。

        之前这里固定返回 TEXT，导致 ``id = (SELECT 2)`` 被误判为
        INT 与 TEXT 比较；类型必须来自子查询的真实输出列。
        """
        return self._subquery_column_type(query, "标量子查询", schema)

    def _bind_subquery(self, query, schema: Schema):
        """绑定子查询并把它的表/列依赖合并回当前 Binder。

        相关子查询的外层列引用发生在子查询 Binder 里；如果只把它当一次性
        类型推断，视图的列级依赖会漏掉这些列，DROP COLUMN CASCADE 就无法
        正确处理带相关子查询的视图。
        """
        binder = Binder(
            self.catalog,
            self.params,
            outer_schemas=[schema] + self.outer_schemas,
            history=self.history,
            as_of_targets=self.as_of_targets,
            clock=self.clock,
        )
        binder.subquery_runner = self.subquery_runner
        binder.ctes = dict(self.ctes)
        _, cols = binder.bind_select(query)
        self.source_dependencies.update(binder.source_dependencies)
        self.column_dependencies.update(binder.column_dependencies)
        return cols

    def _subquery_column_type(
        self, query, label: str, schema: Schema
    ) -> TypeSpec:
        cols = self._bind_subquery(query, schema)
        if len(cols) != 1:
            raise BinderError(
                f"{label}只能返回一列",
                detail=f"实际返回 {len(cols)} 列",
            )
        return cols[0].type

    def _in_subquery(self, expr: InSubquery, schema, allow_agg):
        fn, operand_type = self.compile(expr.operand, schema, allow_agg=allow_agg)
        cols = self._bind_subquery(expr.query, schema)
        is_row = isinstance(operand_type, _RowType)
        arity = len(operand_type.fields) if is_row else 1
        if len(cols) != arity:
            raise BinderError(
                "IN 子查询列数与左侧操作数不匹配",
                detail=f"左侧需要 {arity} 列，子查询返回 {len(cols)} 列",
            )
        sub_type = (
            _RowType(tuple(c.type for c in cols)) if is_row else cols[0].type
        )
        if not _comparable_types(operand_type, sub_type):
            raise TypeMismatchError(
                "IN 左侧与子查询列类型不兼容",
                detail=(
                    f"左侧 {operand_type.sql}，"
                    f"子查询 {sub_type.sql}"
                ),
                hint="用 CAST 显式转换，或改写成 JOIN",
            )
        runner = self.subquery_runner
        if runner is None:
            raise NotSupportedError("子查询在当前上下文不可用")
        negated = expr.negated
        outer_schemas = [schema] + self.outer_schemas

        def _in(ctx):
            value = fn(ctx)
            rows = runner(expr.query, ctx, outer_schemas) or []
            if not rows:
                # 空集：``x IN (空)`` 恒为 FALSE（即使 x 是 NULL），``NOT IN`` 恒为 TRUE。
                # 这与"列表里有 NULL"是两种不同的情形，不能一起按 UNKNOWN 处理。
                return bool(negated)
            if is_row:
                state = False
                saw_unknown = False
                for r in rows:
                    result = _compare_pair(
                        "=", value, tuple(r[:arity]), operand_type, sub_type
                    )
                    if result is True:
                        state = True
                        break
                    if result is None:
                        saw_unknown = True
                if state is False and saw_unknown:
                    state = None
            else:
                state = _in_three_valued(value, [r[0] for r in rows])
            if state is None:
                return None
            return (not state) if negated else state

        return _in, TypeSpec(DataType.BOOLEAN)

    def _quantified_comparison(self, expr: QuantifiedComparison, schema, allow_agg):
        fn, operand_type = self.compile(expr.operand, schema, allow_agg=allow_agg)
        cols = self._bind_subquery(expr.query, schema)
        is_row = isinstance(operand_type, _RowType)
        arity = len(operand_type.fields) if is_row else 1
        if len(cols) != arity:
            raise BinderError(
                f"{expr.quantifier} 子查询列数与左侧操作数不匹配",
                detail=f"左侧需要 {arity} 列，子查询返回 {len(cols)} 列",
            )
        sub_type = (
            _RowType(tuple(c.type for c in cols)) if is_row else cols[0].type
        )
        if not _comparable_types(operand_type, sub_type):
            raise TypeMismatchError(
                f"{expr.quantifier} 左侧与子查询列类型不兼容",
                detail=f"左侧 {operand_type.sql}，子查询 {sub_type.sql}",
                hint="用 CAST 显式转换，或改写成 JOIN",
            )
        runner = self.subquery_runner
        if runner is None:
            raise NotSupportedError("子查询在当前上下文不可用")
        outer_schemas = [schema] + self.outer_schemas
        is_any = expr.quantifier == "ANY"

        def _quantified(ctx):
            value = fn(ctx)
            rows = runner(expr.query, ctx, outer_schemas) or []
            if not rows:
                # 空集：ANY 恒 FALSE，ALL 恒 TRUE（即使左侧为 NULL）。
                return not is_any
            saw_unknown = False
            for row in rows:
                rhs = tuple(row[:arity]) if is_row else row[0]
                result = _compare_pair(expr.op, value, rhs, operand_type, sub_type)
                if result is None:
                    saw_unknown = True
                elif is_any:
                    if result:
                        return True
                elif not result:
                    return False
            return None if saw_unknown else (not is_any)

        return _quantified, TypeSpec(DataType.BOOLEAN)

    def _exists(self, expr: Exists, schema, allow_agg):
        runner = self.subquery_runner
        if runner is None:
            raise NotSupportedError("子查询在当前上下文不可用")
        negated = expr.negated
        outer_schemas = [schema] + self.outer_schemas
        self._bind_subquery(expr.query, schema)

        def _exists(ctx):
            rows = runner(expr.query, ctx, outer_schemas)
            found = bool(rows) if rows is not None else False
            return (not found) if negated else found

        return _exists, TypeSpec(DataType.BOOLEAN)

    # -- 表达式里的聚合收集 ---------------------------------------------

    def reset_aggregates(self) -> None:
        self._agg_slots.clear()
        self._agg_specs.clear()
        self._agg_base = 0
        self._window_cells.clear()
        self._window_pass_keys.clear()
        self._window_passes.clear()
        self._window_base = 0
        self._window_allowed = True

    @property
    def agg_specs(self) -> list[AggSpec]:
        return self._agg_specs

    # -- 语句绑定 -------------------------------------------------------

    def bind_table_schema(self, refs) -> tuple[Schema, list[Scan]]:
        schema_cols: list[SchemaColumn] = []
        scans: list[Scan] = []
        for ref in refs:
            table = self.catalog.get_table(ref.name)
            alias = (ref.alias or table.name).lower()
            columns = [
                OutputColumn(col.name, col.type) for col in table.columns
            ]
            scans.append(Scan(columns=columns, table=table.name, alias=alias))
            for col in table.columns:
                schema_cols.append(
                    SchemaColumn(
                        alias, col.name, col.type, source_table=table.name
                    )
                )
        return Schema(schema_cols), scans

    # -- SELECT 绑定 -----------------------------------------------------

    def bind_ctes(self, ctes, recursive: bool = False) -> None:
        """把一个 ``WITH`` 列表按书写顺序绑进当前作用域。"""
        saved = self.ctes
        self.ctes = dict(self.ctes)
        try:
            for cte in ctes:
                name = cte.name.lower()
                if name in self.ctes:
                    raise BinderError(f"CTE {cte.name!r} 重复定义")
                if recursive and isinstance(cte.query, CompoundSelect):
                    node, cols = self._bind_recursive_cte(cte, name)
                else:
                    node, cols = self.bind_select(cte.query)
                    cols = self._cte_output_columns(cte, cols)
                self.ctes[name] = (node, cols)
        except Exception:
            self.ctes = saved
            raise

    def _cte_output_columns(self, cte, cols):
        """应用 ``WITH c(x, y) AS ...`` 的显式输出列名，并校验列数/重名。"""
        if not cte.columns:
            return cols
        if len(cte.columns) != len(cols):
            raise BinderError(
                f"CTE {cte.name!r} 的列名清单与查询列数不一致",
                hint=f"{len(cte.columns)} vs {len(cols)}",
            )
        seen: set[str] = set()
        for column in cte.columns:
            lowered = column.lower()
            if lowered in seen:
                raise BinderError(
                    f"CTE {cte.name!r} 的输出列名重复：{column!r}",
                    hint="显式列名必须唯一",
                )
            seen.add(lowered)
        return [
            OutputColumn(column, column_type.type)
            for column, column_type in zip(cte.columns, cols)
        ]

    def _bind_recursive_cte(self, cte, name: str) -> tuple[
        PlanNode, list[OutputColumn]
    ]:
        query = cte.query
        if (
            len(query.parts) != 2
            or not query.ops
            or query.ops[0] not in ("UNION", "UNION ALL")
        ):
            raise BinderError(
                f"递归 CTE {cte.name!r} 必须是 seed UNION [ALL] recursive",
                hint="当前只支持两部分的 UNION / UNION ALL 递归定义",
            )
        seed_node, seed_cols = self.bind_select(query.parts[0])
        seed_cols = self._cte_output_columns(cte, seed_cols)
        placeholder = CteScan(
            columns=list(seed_cols),
            recursive=True,
            name=name,
        )
        self.ctes[name] = (placeholder, list(seed_cols))
        try:
            recursive_node, recursive_cols = self.bind_select(query.parts[1])
        except Exception:
            self.ctes.pop(name, None)
            raise
        if len(recursive_cols) != len(seed_cols):
            raise BinderError(
                f"递归 CTE {cte.name!r} 的 seed/recursive 列数不一致",
                hint=f"{len(seed_cols)} vs {len(recursive_cols)}",
            )
        plan = RecursiveCte(
            name=name,
            seed=seed_node,
            recursive=recursive_node,
            columns=list(seed_cols),
            union_all=query.all_flags[0],
        )
        return plan, list(seed_cols)

    def bind_query(self, query) -> tuple[PlanNode, list[OutputColumn]]:
        """绑定一条带 ``WITH`` 的顶层查询。

        CTE 注册表在成功后保留，供执行阶段的子查询复用同一个作用域；
        执行器每次执行语句都会新建 Binder，所以不会泄漏到下一条语句。
        """
        self.bind_ctes(query.ctes, recursive=query.recursive)
        return self.bind_select(query.select)

    def collect_view_dependencies(
        self, name: str
    ) -> tuple[set[str], set[tuple[str, str]]]:
        """重新绑定一个视图定义，返回它引用到的表/视图与基表列集合。"""
        tokens = self.catalog.get_view(name)
        view_query = Parser(
            [Token(kind, value, 0, 0) for kind, value in tokens]
            + [Token("eof", "", 0, 0)]
        ).parse_view_expression()
        binder = Binder(self.catalog, self.params, clock=self.clock)
        binder.view_stack = frozenset({name.lower()})
        if isinstance(view_query, Query):
            binder.bind_query(view_query)
        else:
            binder.bind_select(view_query)
        return (
            set(binder.source_dependencies),
            set(binder.column_dependencies),
        )

    def bind_returning(self, items, schema) -> tuple[list, list[OutputColumn]]:
        """把 ``RETURNING`` 列表编译成 (表达式函数, 输出列)。

        表达式在 DML 的行上求值：INSERT/UPDATE 用新行，DELETE 用旧行。
        ``*`` 直接展开成表的全部列，顺序与表定义一致。
        """
        if not items:
            return [], []
        fns: list = []
        cols: list[OutputColumn] = []
        for item in items:
            if isinstance(item.expr, Star):
                if item.expr.table:
                    wanted = item.expr.table.lower()
                    indices = [
                        i
                        for i, c in enumerate(schema.columns)
                        if c.qualifier == wanted
                    ]
                    if not indices:
                        raise TableNotFoundError(
                            f"没有名为 {item.expr.table} 的表"
                        )
                else:
                    indices = list(
                        schema.star_order
                        if schema.star_order is not None
                        else range(len(schema.columns))
                    )
                for index in indices:
                    col = schema.columns[index]
                    fns.append(lambda ctx, i=index: ctx.row[i])
                    cols.append(OutputColumn(col.name, col.type))
                continue

            fn, type_spec = self.compile(item.expr, schema, allow_agg=False)
            fns.append(fn)
            name = item.alias
            if name is None:
                if isinstance(item.expr, ColumnRef):
                    name = item.expr.name
                else:
                    name = render_expr(item.expr)
            cols.append(
                OutputColumn(name.lower() if item.alias else name, type_spec)
            )
        return fns, cols

    def _valid_time_predicates(self, from_, *, recurse: bool = True) -> list[Expr]:
        """把 FROM 里的 ``FOR VALID_TIME`` 子句编译成半开区间相交谓词。

        有效时间是一组普通谓词（``valid_from <= t AND valid_to > t``，区间
        左闭右开），与事务时间 ``AS OF SYSTEM TIME`` 正交：后者走版本链决定
        "读哪个提交版本"，前者只是在选定版本上按行的有效区间再过滤一次，
        不改变版本可见性。谓词交给现有 compile / Filter 路径执行，执行器与
        页格式都不需要为新语法改动一行。

        ``FOR VALID_TIME FROM t1 TO t2`` 把行的 ``[valid_from, valid_to)``
        与查询窗口 ``[t1, t2)`` 求交，非空条件为
        ``valid_from < t2 AND valid_to > t1``；与 ``AS OF`` 互斥。
        ``FOR VALID_TIME BETWEEN t1 AND t2`` 的查询窗口为闭区间 ``[t1, t2]``，
        非空条件为 ``valid_from <= t2 AND valid_to > t1``；``FOR ALL VALID_TIME``
        不生成谓词（读全部有效时间历史）。

        需要与 ``valid_from`` / ``valid_to`` 两个 BIGINT 列配合使用（存 epoch
        微秒）；列不存在时由 compile 抛 ColumnNotFoundError。
        """
        result: list[Expr] = []

        def visit(ref) -> None:
            literal = getattr(ref, "valid_time_as_of", None)
            start = getattr(ref, "valid_time_from", None)
            end = getattr(ref, "valid_time_to", None)
            if literal is not None and start is not None:
                raise NotSupportedError(
                    "同一个数据源不能同时给出 FOR VALID_TIME AS OF 与 FROM ... TO",
                    hint="只保留一种有效时间读法",
                )
            if literal is not None:
                target = parse_valid_time_bound(
                    str(literal), context="FOR VALID_TIME AS OF"
                )
                qualifier = ref.effective_name
                result.append(
                    BinaryOp(
                        op="<=",
                        left=ColumnRef(table=qualifier, name="valid_from"),
                        right=Literal(target),
                    )
                )
                result.append(
                    BinaryOp(
                        op=">",
                        left=ColumnRef(table=qualifier, name="valid_to"),
                        right=Literal(target),
                    )
                )
            elif start is not None:
                low = parse_valid_time_bound(str(start), context="FOR VALID_TIME FROM")
                high = parse_valid_time_bound(str(end), context="FOR VALID_TIME TO")
                between = getattr(ref, "valid_time_between", False)
                if low > high or (not between and low == high):
                    raise NotSupportedError(
                        "FOR VALID_TIME FROM 的起点必须早于 TO 的终点"
                        if not between
                        else "FOR VALID_TIME BETWEEN 的起点不能晚于终点",
                        detail=f"起点 {low} >= 终点 {high}",
                        hint="有效时间窗口是左闭右开 [起点, 终点)，不能倒置或为空"
                        if not between
                        else "BETWEEN 是闭区间 [起点, 终点]，允许两端相等",
                    )
                qualifier = ref.effective_name
                result.append(
                    BinaryOp(
                        op="<=" if between else "<",
                        left=ColumnRef(table=qualifier, name="valid_from"),
                        right=Literal(high),
                    )
                )
                result.append(
                    BinaryOp(
                        op=">",
                        left=ColumnRef(table=qualifier, name="valid_to"),
                        right=Literal(low),
                    )
                )
            if recurse:
                for join in getattr(ref, "joins", ()) or ():
                    visit(join.table)

        for ref in from_:
            visit(ref)
        return result

    @staticmethod
    def _has_valid_time(ref) -> bool:
        return (
            getattr(ref, "valid_time_as_of", None) is not None
            or getattr(ref, "valid_time_from", None) is not None
        )

    def _valid_time_alignment(
        self, left_qualifier: str, right_qualifier: str
    ) -> Expr:
        """两表有效区间的重叠条件 ``a.valid_from < b.valid_to AND b.valid_from < a.valid_to``。

        对左闭右开区间，一维区间族两两相交等价于公共交非空（Helly 性质），
        所以「各表与查询窗口相交」+「相邻两表区间相交」等价于 sequenced
        连接要求的三向交 ``[a.from, a.to) ∩ [b.from, b.to) ∩ [t1, t2) ≠ ∅``。
        按普通合取谓词交给 compile / Filter，外连接放进 ON 而非 WHERE，
        不改动执行器、索引识别器与页格式。
        """
        return BinaryOp(
            op="AND",
            left=BinaryOp(
                op="<",
                left=ColumnRef(table=left_qualifier, name="valid_from"),
                right=ColumnRef(table=right_qualifier, name="valid_to"),
            ),
            right=BinaryOp(
                op="<",
                left=ColumnRef(table=right_qualifier, name="valid_from"),
                right=ColumnRef(table=left_qualifier, name="valid_to"),
            ),
        )

    def _align_valid_time_joins(self, from_, where) -> Optional[Expr]:
        """给带有效时间子句的多表连接补 pairwise 区间对齐条件。

        显式 JOIN 链写进 ``join.on``（LEFT/RIGHT/FULL 的 ON 语义与 WHERE 不同，
        放在 WHERE 会把未匹配左行滤掉、把外连接变成内连接）；逗号连接都是
        INNER，追加到 WHERE 即可，现有下推与 DP 顺序选择能直接消费。
        """
        paired: list[Expr] = []

        def visit(ref) -> None:
            left_vt = self._has_valid_time(ref)
            left_qs = [ref.effective_name] if left_vt else []
            for join in getattr(ref, "joins", ()) or ():
                right_vt = self._has_valid_time(join.table)
                if left_qs and right_vt and not getattr(join, "_vt_aligned", False):
                    # 一维区间族的 Helly 性质要求整个链上的每一对都相交，
                    # 仅靠相邻对无法排除 (a1, b1, c) 这类首尾不交的组合。
                    align: Optional[Expr] = None
                    for left_q in left_qs:
                        pair = self._valid_time_alignment(
                            left_q, join.table.effective_name
                        )
                        align = (
                            pair if align is None
                            else BinaryOp(op="AND", left=align, right=pair)
                        )
                    join.on = (
                        align
                        if join.on is None
                        else BinaryOp(op="AND", left=join.on, right=align)
                    )
                    join._vt_aligned = True
                if right_vt:
                    left_qs.append(join.table.effective_name)

        for ref in from_:
            visit(ref)

        for i, left in enumerate(from_):
            if not self._has_valid_time(left):
                continue
            for right in from_[i + 1 :]:
                if self._has_valid_time(right):
                    paired.append(
                        self._valid_time_alignment(
                            left.effective_name, right.effective_name
                        )
                    )
        if not paired:
            return where
        combined = where
        for expr in paired:
            combined = (
                expr if combined is None else BinaryOp(op="AND", left=combined, right=expr)
            )
        return combined

    def _apply_valid_time(self, ref, node: PlanNode, schema: Schema) -> PlanNode:
        """把该数据源的有效时间子句编译成紧贴扫描的 Filter。

        ``FOR VALID_TIME`` 修饰单张表（等价于把它包成时间过滤后的派生表）。
        若 AND 到全局 WHERE，LEFT JOIN 中右表全 NULL 的未匹配行会被滤掉，
        悄悄把外连接变成内连接；紧贴扫描则先筛出有效行，再由 JOIN 的 ON
        决定匹配，两种连接语义都正确。
        """
        preds = self._valid_time_predicates([ref], recurse=False)
        if not preds:
            return node
        combined = preds[0]
        for pred in preds[1:]:
            combined = BinaryOp(op="AND", left=combined, right=pred)
        fn, _ = self.compile(combined, schema, allow_agg=False)
        result = Filter(
            child=node,
            predicate=fn,
            columns=node.columns,
            estimated=filter_estimate(
                self._node_estimate(node),
                self._predicate_selectivity(combined),
            ),
        )
        # 单表查询的索引识别器要求直接看到 Scan；记下原始谓词，绑定
        # SELECT 时把索引节点作为其下层、再把这层有效时间 Filter 覆回去。
        result._vt_predicate = combined
        if getattr(ref, "as_of_time", None) is not None:
            result.as_of_time = str(ref.as_of_time)
        return result

    def bind_select(self, select) -> tuple[PlanNode, list[OutputColumn]]:
        """绑定一个 SELECT，并为其 WINDOW 子句建立作用域。

        命名窗口表是 SELECT 局部的：每个 SELECT（含 CTE / 视图 / 子查询的
        递归绑定）都有自己的表。进入时保存外层表、挂上本层解析好的表，
        退出时恢复——这样内层 WINDOW w 不会污染外层同名引用。
        """
        if isinstance(select, ValuesQuery):
            return self._bind_values(select.rows)
        saved = self._named_windows
        self._named_windows = self._resolve_named_windows(
            getattr(select, "windows", ())
        )
        try:
            return self._bind_select_impl(select)
        finally:
            self._named_windows = saved

    def _bind_values(self, rows) -> tuple[PlanNode, list[OutputColumn]]:
        """绑定 VALUES 行构造：逐行编译表达式并合并每列类型。"""
        if not rows:
            return Values(rows=[], columns=[]), []
        width = len(rows[0])
        for row in rows:
            if len(row) != width:
                raise BinderError("VALUES 的每一行必须有相同数量的列")
        compiled = [
            [self.compile(item, Schema([]), allow_agg=False) for item in row]
            for row in rows
        ]
        cols = [
            OutputColumn(
                f"col{i}",
                _combine_types([row[i][1] for row in compiled]),
            )
            for i in range(width)
        ]
        values = Values(
            rows=[
                tuple(fn(EvalContext(())) for fn, _ in row) for row in compiled
            ],
            columns=cols,
        )
        return values, cols

    def _resolve_named_windows(self, windows) -> dict[str, Any]:
        """把 SELECT 的 ``WINDOW w AS (...)`` 列表建成 name -> spec 表。

        只做登记与重名检查；继承展开（``OVER (w ...)``）和循环检测在真正
        使用窗口的 ``_expand_window_spec`` 里做，因为只有那里才知道引用链。
        """
        table: dict[str, Any] = {}
        for named in windows:
            key = named.name.lower()
            if key in table:
                raise NotSupportedError(f"重复的命名窗口定义: {named.name}")
            table[key] = named.spec
        return table

    def _expand_window_spec(self, spec, _stack=None) -> Any:
        """把可能带 ``ref`` 的 WindowSpec 展开成完整定义。

        ``OVER w`` / ``OVER (w PARTITION BY ...)`` 里的 ref 指向 WINDOW 子句
        登记的名字；展开时把本层的 PARTITION BY / ORDER BY 覆盖到基础窗
        口之上（SQL 标准：本层写了就覆盖，没写就继承）。``_stack`` 记录
        引用链，回头即循环引用，直接报错而不是无限递归。
        """
        from ..sql.ast import WindowSpec

        if spec.ref is None:
            return spec
        if _stack is None:
            _stack = []
        name = spec.ref.lower()
        if name in _stack:
            chain = " -> ".join(_stack + [name])
            raise NotSupportedError(f"命名窗口循环引用: {chain}")
        base = self._named_windows.get(name)
        if base is None:
            raise NotSupportedError(
                f"未定义的命名窗口: {spec.ref}",
                hint="先在 SELECT ... WINDOW w AS (...) 里定义，再用 OVER w 引用",
            )
        expanded_base = self._expand_window_spec(base, _stack + [name])
        return WindowSpec(
            partition_by=spec.partition_by or expanded_base.partition_by,
            order_by=spec.order_by or expanded_base.order_by,
            frame=spec.frame if spec.frame is not None else expanded_base.frame,
        )

    def _bind_select_impl(self, select) -> tuple[PlanNode, list[OutputColumn]]:
        if isinstance(select, CompoundSelect):
            return self._bind_compound(select)
        self.reset_aggregates()

        effective_where = self._align_valid_time_joins(select.from_, select.where)
        node, schema = self._bind_from(select.from_, effective_where)

        vt_filter = (
            node
            if isinstance(node, Filter)
            and getattr(node, "_vt_predicate", None) is not None
            else None
        )
        base_node = vt_filter.child if vt_filter is not None else node

        if (
            select.where is not None
            and len(select.from_) == 1
            and not select.from_[0].joins
        ):
            if isinstance(base_node, Scan):
                # LIKE 页级指纹剪枝提示：只对「合取项整体是常量模式正向
                # LIKE」收集（OR 内的 LIKE 不能单独剪页，不做）。
                hints = []
                range_hints = []
                in_hints: list[tuple[str, tuple]] = []
                is_null_hints: list[str] = []
                pair_eqs: list[tuple] = []
                or_range_hints: list[tuple[str, list]] = []
                for conjunct in _conjuncts(select.where):
                    hint = self._like_hint(conjunct, schema)
                    if hint is not None:
                        hints.append(hint)
                    range_hints.extend(self._range_hints(conjunct, schema))
                    in_hints.extend(self._in_hints(conjunct, schema))
                    is_null_hints.extend(self._is_null_hints(conjunct, schema))
                    pair_eqs.extend(self._eq_hints(conjunct, schema))
                    or_range_hints.extend(self._or_range_hints(conjunct, schema))
                if hints:
                    base_node.like_hints = tuple(hints)
                if range_hints:
                    base_node.range_hints = tuple(range_hints)
                if pair_eqs:
                    # 等值列（索引顾问 workload 统计：等值命中次数）
                    eq_cols = [col for col, _value in pair_eqs]
                    base_node.eq_hints = tuple(eq_cols)
                if in_hints:
                    base_node.in_hints = tuple(in_hints)
                if or_range_hints:
                    base_node.or_range_hints = tuple(or_range_hints)
                if is_null_hints:
                    base_node.is_null_hints = tuple(is_null_hints)
                if len(pair_eqs) >= 2:
                    # 相关列对共现 zone（Pando 式逻辑分区思想）：两个不同列
                    # 的等值项组合，页内没出现过该 (v1, v2) 组合的页可剪。
                    pair_hints: list[tuple] = []
                    seen_pairs: set[tuple] = set()
                    for i in range(len(pair_eqs)):
                        for j in range(i + 1, len(pair_eqs)):
                            col_a, val_a = pair_eqs[i]
                            col_b, val_b = pair_eqs[j]
                            if col_a == col_b:
                                continue
                            pair = tuple(sorted((col_a, col_b)))
                            if pair in seen_pairs:
                                continue
                            seen_pairs.add(pair)
                            pair_hints.append((col_a, val_a, col_b, val_b))
                            if len(pair_hints) >= 8:
                                break
                        if len(pair_hints) >= 8:
                            break
                    if pair_hints:
                        base_node.pair_hints = tuple(pair_hints)
            lookup = self._try_index_lookup(select.where, schema, base_node)
            if lookup is None:
                lookup = self._try_index_in(select.where, schema, base_node)
            if lookup is None:
                lookup = self._try_composite_lookup(select.where, schema, base_node)

            range_node = None
            if lookup is None:
                range_node = self._try_index_range(select.where, schema, base_node)
                if range_node is None:
                    range_node = self._try_composite_range(select.where, schema, base_node)
                if range_node is None:
                    range_node = self._try_index_like(select.where, schema, base_node)

            # lookup / range 家族命中后都保留残余 Filter：索引节点只承诺
            # 「不漏行的超集」，残余谓词（类型强制、NULL 三值逻辑、索引未
            # 覆盖的条件）由 SQL 求值器逐字复核。识别器从此不必手工复刻
            # compile 的语义——漏掉任何谓词的静默错结果在结构上不再可能。
            with self._windows_disallowed():
                predicate, _ = self.compile(effective_where, schema, allow_agg=False)
            child = (
                lookup
                if lookup is not None
                else range_node if range_node is not None else base_node
            )
            # 索引节点已应用 WHERE 里它能表达的谓词；Filter 只做复核，
            # 不能再把同一谓词的选择率乘一遍。
            selectivity = (
                1.0
                if (lookup is not None or range_node is not None)
                else self._predicate_selectivity(effective_where, schema)
            )
            node = Filter(
                child=child,
                predicate=predicate,
                columns=child.columns,
                estimated=filter_estimate(
                    self._node_estimate(child),
                    selectivity,
                    reason=(
                        "等值/范围已由索引应用，Filter 只复核残余谓词"
                        if lookup is not None or range_node is not None
                        else "WHERE 谓词过滤"
                    ),
                ),
            )
            if vt_filter is not None:
                node = Filter(
                    child=node,
                    predicate=vt_filter.predicate,
                    columns=node.columns,
                    estimated=self._node_estimate(node),
                )
        elif effective_where is not None:
            with self._windows_disallowed():
                predicate, _ = self.compile(effective_where, schema, allow_agg=False)
            node = Filter(
                child=base_node,
                predicate=predicate,
                columns=node.columns,
                estimated=filter_estimate(
                    self._node_estimate(base_node),
                    self._predicate_selectivity(effective_where, schema),
                ),
            )
            if vt_filter is not None:
                node = Filter(
                    child=node,
                    predicate=vt_filter.predicate,
                    columns=node.columns,
                    estimated=self._node_estimate(node),
                )

        has_agg = (
            bool(select.group_by)
            or select.group_by_all
            or any(_contains_aggregate(item.expr) for item in select.items)
            or (select.having is not None and _contains_aggregate(select.having))
            or any(_contains_aggregate(item.expr) for item in select.order_by)
        )

        column_group: dict[int, str] = {}
        expr_group: dict[str, str] = {}
        if has_agg:
            having_expr = (
                self._rewrite_select_aliases(
                    select.having,
                    {item.alias.lower(): item.expr
                     for item in select.items if item.alias},
                )
                if select.having is not None
                else None
            )
            node, out_schema, (column_group, expr_group) = self._bind_aggregate(
                node, schema, select, having_expr
            )
            if having_expr is not None:
                having_expr = self._rewrite_group_refs(
                    having_expr, schema, column_group, expr_group
                )
                with self._windows_disallowed():
                    having_fn, _ = self.compile(
                        having_expr, out_schema, allow_agg=True
                    )
                node = Filter(
                    child=node,
                    predicate=having_fn,
                    columns=node.columns,
                    estimated=filter_estimate(
                        self._node_estimate(node), OTHER_SELECTIVITY
                    ),
                )
        else:
            out_schema = schema

        proj_fns: list[Callable[[EvalContext], Any]] = []
        proj_cols: list[OutputColumn] = []
        #: 每个投影槽位对应的底层源列名；表达式/聚合为 None。
        #: 用来判断 ORDER BY 指向的列是否正是索引前导列。
        proj_src_cols: list[Optional[str]] = []
        #: 窗口结果追加在子节点输出之后，起点就是子节点的列数。
        self._window_base = len(node.columns)
        for item in select.items:
            if isinstance(item.expr, Star):
                if item.expr.table:
                    wanted = item.expr.table.lower()
                    indices = [
                        i
                        for i, c in enumerate(out_schema.columns)
                        if c.qualifier == wanted
                    ]
                    if not indices:
                        raise TableNotFoundError(f"没有名为 {item.expr.table} 的表")
                else:
                    indices = list(
                        out_schema.star_order
                        if out_schema.star_order is not None
                        else range(len(out_schema.columns))
                    )
                excluded = {name.lower() for name in item.expr.exclude}
                renamed = {old: new for old, new in item.expr.rename}
                replaced = {name: expr for expr, name in item.expr.replace}
                available = {out_schema.columns[i].name.lower() for i in indices}
                for name in item.expr.exclude:
                    if name.lower() not in available:
                        raise BinderError(
                            f"Column {name} in EXCLUDE list not found in FROM clause"
                        )
                for index in indices:
                    col = out_schema.columns[index]
                    key = col.name.lower()
                    if key in excluded:
                        continue
                    self._record_column_dependency(col)
                    if key in replaced:
                        rep_expr = replaced[key]
                        fn, spec = self.compile(
                            self._rewrite_group_refs(
                                rep_expr, schema, column_group, expr_group
                            )
                            if has_agg
                            else rep_expr,
                            out_schema,
                            allow_agg=has_agg,
                        )
                        proj_fns.append(fn)
                        proj_cols.append(OutputColumn(renamed.get(key, key), spec))
                        proj_src_cols.append(None)
                    else:
                        proj_fns.append(lambda ctx, i=index: ctx.row[i])
                        proj_cols.append(
                            OutputColumn(renamed.get(key, col.name), col.type)
                        )
                        proj_src_cols.append(key)
                continue

            fn, type_spec = self.compile(
                self._rewrite_group_refs(item.expr, schema, column_group, expr_group)
                if has_agg
                else item.expr,
                out_schema,
                allow_agg=has_agg,
            )
            proj_fns.append(fn)
            name = item.alias
            if name is None:
                if isinstance(item.expr, ColumnRef):
                    name = item.expr.name
                else:
                    from ..sql.ast import render_expr

                    name = render_expr(item.expr)
            proj_cols.append(OutputColumn(name.lower() if item.alias else name, type_spec))
            proj_src_cols.append(
                item.expr.name.lower() if isinstance(item.expr, ColumnRef) else None
            )

        # ORDER BY：先尝试按输出别名解析，否则编译成隐藏列
        extra_fns: list[Callable[[EvalContext], Any]] = []
        distinct_on_fns: list[Callable[[EvalContext], Any]] = []
        on_indices: list[int] = []
        for expr in select.distinct_on:
            ordinal = (
                expr.value
                if isinstance(expr, Literal)
                and isinstance(expr.value, int)
                and not isinstance(expr.value, bool)
                else None
            )
            if ordinal is not None:
                if not 1 <= ordinal <= len(proj_cols):
                    raise NotSupportedError(
                        f"DISTINCT ON 列序号 {ordinal} 超出输出列范围 1..{len(proj_cols)}",
                        hint="列序号从 1 开始，且不能超过 SELECT 输出列数",
                    )
                fn = proj_fns[ordinal - 1]
            else:
                fn, _ = self.compile(
                    self._rewrite_group_refs(expr, schema, column_group, expr_group)
                    if has_agg
                    else expr,
                    out_schema,
                    allow_agg=has_agg,
                )
            on_indices.append(len(proj_fns) + len(distinct_on_fns))
            distinct_on_fns.append(fn)
        hidden_base = len(proj_fns) + len(distinct_on_fns)
        sort_keys: list[
            tuple[Callable[[EvalContext], Any], bool, Optional[bool]]
        ] = []
        #: 与 sort_keys 平行的源列名（None 表示表达式，不能靠索引满足）
        order_src_cols: list[Optional[str]] = []
        out_names = [c.name.lower() for c in proj_cols]
        if select.order_by_all:
            for i in range(len(proj_cols)):
                sort_keys.append((lambda ctx, i=i: ctx.row[i], False, None))
                order_src_cols.append(
                    proj_src_cols[i] if i < len(proj_src_cols) else None
                )
        for item in select.order_by:
            index: Optional[int] = None
            src_col: Optional[str] = None
            if isinstance(item.expr, ColumnRef) and item.expr.table is None:
                lowered = item.expr.name.lower()
                if lowered in out_names:
                    index = out_names.index(lowered)
                    src_col = (
                        proj_src_cols[index] if index < len(proj_src_cols) else None
                    )
            elif isinstance(item.expr, Literal) and isinstance(
                item.expr.value, int
            ) and not isinstance(item.expr.value, bool):
                ordinal = item.expr.value
                if 1 <= ordinal <= len(proj_cols):
                    index = ordinal - 1
                    src_col = (
                        proj_src_cols[index] if index < len(proj_src_cols) else None
                    )
                else:
                    raise NotSupportedError(
                        f"ORDER BY 列序号 {ordinal} 超出输出列范围 1..{len(proj_cols)}",
                        hint="列序号从 1 开始，且不能超过 SELECT 输出列数",
                    )
            elif isinstance(item.expr, Literal):
                raise BinderError("ORDER BY non-integer literal has no effect.")
            if index is None:
                if isinstance(item.expr, ColumnRef):
                    src_col = item.expr.name.lower()
                sort_expr = (
                    self._rewrite_group_refs(
                        item.expr, schema, column_group, expr_group
                    )
                    if has_agg
                    else item.expr
                )
                fn, _ = self.compile(sort_expr, out_schema, allow_agg=has_agg)
                extra_fns.append(fn)
                index = hidden_base + len(extra_fns) - 1
            sort_keys.append(
                (
                    lambda ctx, i=index: ctx.row[i],
                    item.descending,
                    item.nulls_first,
                )
            )
            order_src_cols.append(src_col)

        # QUALIFY：窗口结果算完后、投影/DISTINCT/ORDER BY 之前过滤行。
        # 允许引用 SELECT 输出别名（含窗口别名）以及直接写窗口函数；
        # 与投影共用 _window_cells，重复窗口调用合并到同一趟。必须在
        # _build_window_node 之前编译，这样 QUALIFY 独有的窗口调用也会
        # 进入同一份 Window 节点并拿到正确的行下标。
        qualify_fn = None
        if select.qualify is not None:
            qualify_expr = self._rewrite_select_aliases(
                select.qualify,
                {item.alias.lower(): item.expr for item in select.items if item.alias},
            )
            if has_agg:
                qualify_expr = self._rewrite_group_refs(
                    qualify_expr, schema, column_group, expr_group
                )
            qualify_fn, _ = self.compile(
                qualify_expr, out_schema, allow_agg=has_agg
            )

        # 窗口节点插在 Project 之下：窗口函数要先看到"分组/过滤之后"的行，
        # 而 Project 只做最后一步取值。窗口结果作为额外列追加在行尾，
        # SELECT 列表里的窗口调用按行下标读。
        window_node = self._build_window_node(node)
        if window_node is not None:
            node = window_node

        if qualify_fn is not None:
            node = Filter(
                child=node,
                predicate=qualify_fn,
                columns=node.columns,
                estimated=filter_estimate(
                    self._node_estimate(node), OTHER_SELECTIVITY,
                    reason="QUALIFY 窗口结果过滤",
                ),
            )

        project = Project(
            child=node,
            exprs=proj_fns + distinct_on_fns + extra_fns,
            columns=proj_cols
            + [OutputColumn(f"$on{i}", TypeSpec(DataType.TEXT)) for i in range(len(distinct_on_fns))]
            + [OutputColumn(f"$sort{i}", TypeSpec(DataType.TEXT)) for i in range(len(extra_fns))],
            estimated=project_estimate(
                self._node_estimate(node),
                width=len(proj_cols) + len(distinct_on_fns) + len(extra_fns),
            ),
        )
        node = project

        if select.distinct_on:
            # DISTINCT ON 必须先按 ORDER BY 排序，再按 ON 键流式保留首行，
            # 最后剥掉隐藏的 ORDER BY / ON 列。
            if sort_keys:
                node = Sort(
                    child=node,
                    keys=sort_keys,
                    columns=node.columns,
                    estimated=sort_estimate(
                        self._node_estimate(node), keys=len(sort_keys)
                    ),
                )
            node = Distinct(
                child=node,
                columns=proj_cols,
                on_indices=on_indices,
                estimated=distinct_estimate(self._node_estimate(node)),
            )
            node = Project(
                child=node,
                exprs=[lambda ctx, i=i: ctx.row[i] for i in range(len(proj_cols))],
                columns=proj_cols,
                estimated=project_estimate(
                    self._node_estimate(node), width=len(proj_cols)
                ),
            )
        elif select.distinct:
            node = Distinct(
                child=node,
                columns=proj_cols,
                limit_columns=len(proj_cols),
                estimated=distinct_estimate(self._node_estimate(project)),
            )

        # ORDER BY 消除排序：把"这个查询要什么顺序"交给计划树自己回答。
        # 每个节点声明它已保证的排序前缀（``delivered_ordering``），并可以
        # 被请求额外提供某个前缀（``request_ordering``）；绑定器只问一次，
        # 拿到的前缀覆盖全部排序键就省掉 Sort，否则补一个 Sort 兜底。
        # 这样"哪种形状能省排序"由节点的能力决定，不用在绑定器里按节点类型
        # 堆分支：索引节点知道自己的键序方向，Aggregate 知道组序来自子节点
        # 行序，Project/Distinct/Filter/Window 知道它们只做逐行映射。
        ordered_prefix = 0
        wanted = ()
        if select.distinct_on:
            ordered_prefix = len(sort_keys)
        elif sort_keys and all(c is not None for c in order_src_cols):
            wanted = tuple(
                (name, descending)
                for name, (_, descending, _nulls_first) in zip(
                    order_src_cols, sort_keys
                )
            )
            ordered_prefix = node.request_ordering(wanted)

        if sort_keys and ordered_prefix < len(sort_keys):
            # Join&Sort DP 式增量排序：子节点已保证 ORDER BY 的升序前缀时，
            # 只对每个前缀分组内部排序，不必对全量结果重排。
            inc_prefix = (
                match_ordering(node.delivered_ordering(), wanted)
                if wanted
                else 0
            )
            if 0 < inc_prefix < len(sort_keys):
                node = IncrementalSort(
                    child=node,
                    keys=sort_keys,
                    columns=node.columns,
                    estimated=sort_estimate(
                        self._node_estimate(node), keys=len(sort_keys) - inc_prefix
                    ),
                    presorted_keys=inc_prefix,
                )
            else:
                node = Sort(
                    child=node,
                    keys=sort_keys,
                    columns=node.columns,
                    estimated=sort_estimate(
                        self._node_estimate(node), keys=len(sort_keys)
                    ),
                )

        limit_value = self._limit_value(select.limit, "LIMIT")
        offset_value = self._limit_value(select.offset, "OFFSET")
        if limit_value is not None or offset_value:
            # LIMIT 直接跟在 ORDER BY 上时把 top_n 下推给 Sort：只需保留前
            # offset+limit 行，Sort 可用堆代替全量排序。WITH TIES 需要看到
            # 边界后的并列行，不能下推；无 limit 也不下推。
            if (
                isinstance(node, Sort)
                and not select.with_ties
                and limit_value is not None
            ):
                node.top_n = (offset_value or 0) + limit_value
            node = Limit(
                child=node,
                limit=limit_value,
                offset=offset_value or 0,
                with_ties=select.with_ties,
                tie_keys=[fn for fn, _descending, _nulls_first in sort_keys],
                columns=node.columns,
                estimated=limit_estimate(
                    self._node_estimate(node),
                    limit=limit_value,
                    offset=offset_value or 0,
                ),
            )

        self._check_as_of_targets()
        return node, proj_cols

    def _check_as_of_targets(self) -> None:
        """同一条查询里的所有 AS OF 数据源必须停在同一个 LSN。"""
        if len(self.as_of_targets) <= 1:
            return
        targets = ", ".join(str(value) for value in sorted(self.as_of_targets))
        raise BinderError(
            "同一查询里的 AS OF 目标点不一致",
            detail=f"查询里出现了多个历史目标：LSN {targets}",
            hint="JOIN / 子查询 / CTE 的每个基表都要写同一个 AS OF LSN",
        )

    def _bind_compound(self, select: CompoundSelect) -> tuple[PlanNode, list[OutputColumn]]:
        parts = select.parts
        node, out_cols = self.bind_select(parts[0])
        for i, part in enumerate(parts[1:]):
            op = select.ops[i] if i < len(select.ops) else "UNION"
            right_node, right_cols = self.bind_select(part)
            if i < len(select.by_name) and select.by_name[i]:
                left_names = [c.name.lower() for c in out_cols]
                extra = [
                    (ri, rc)
                    for ri, rc in enumerate(right_cols)
                    if rc.name.lower() not in left_names
                ]
                all_names = left_names + [rc.name.lower() for _, rc in extra]
                left_schema = Schema(
                    [SchemaColumn(None, c.name, c.type) for c in out_cols]
                )
                right_schema = Schema(
                    [SchemaColumn(None, c.name, c.type) for c in right_cols]
                )
                right_map = {c.name.lower(): ri for ri, c in enumerate(right_cols)}
                left_exprs: list[Callable[[EvalContext], Any]] = []
                left_aligned: list[OutputColumn] = []
                for lc in out_cols:
                    fn, spec = self.compile(
                        ColumnRef(None, lc.name), left_schema, allow_agg=False
                    )
                    left_exprs.append(fn)
                    left_aligned.append(OutputColumn(lc.name, spec))
                for _, rc in extra:
                    fn, spec = self.compile(
                        Literal(None), left_schema, allow_agg=False
                    )
                    left_exprs.append(fn)
                    left_aligned.append(OutputColumn(rc.name, spec))
                right_exprs: list[Callable[[EvalContext], Any]] = []
                right_aligned: list[OutputColumn] = []
                for name in all_names:
                    ri = right_map.get(name)
                    if ri is None:
                        fn, spec = self.compile(
                            Literal(None), right_schema, allow_agg=False
                        )
                    else:
                        rc = right_cols[ri]
                        fn, spec = self.compile(
                            ColumnRef(None, rc.name), right_schema, allow_agg=False
                        )
                    right_exprs.append(fn)
                    right_aligned.append(OutputColumn(name, spec))
                node = Project(
                    child=node,
                    exprs=left_exprs,
                    columns=left_aligned,
                    estimated=self._node_estimate(node),
                )
                right_node = Project(
                    child=right_node,
                    exprs=right_exprs,
                    columns=right_aligned,
                    estimated=self._node_estimate(right_node),
                )
                out_cols, right_cols = left_aligned, right_aligned
            if len(right_cols) != len(out_cols):
                raise TypeMismatchError(
                    f"{op} 两侧的列数不同",
                    detail=f"左侧 {len(out_cols)} 列，右侧 {len(right_cols)} 列",
                )
            merged_cols: list[OutputColumn] = []
            for left_col, right_col in zip(out_cols, right_cols):
                try:
                    merged_type = common_type(left_col.type, right_col.type)
                except TypeMismatchError as exc:
                    raise TypeMismatchError(
                        f"{op} 两侧的列类型不兼容",
                        detail=(
                            f"{left_col.name}: {left_col.type.name} 与 "
                            f"{right_col.type.name}"
                        ),
                    ) from exc
                merged_cols.append(OutputColumn(left_col.name, merged_type))
            out_cols = merged_cols
            node = SetOp(
                left=node,
                right=right_node,
                op=op,
                all=select.all_flags[i],
                columns=list(out_cols),
                estimated=setop_estimate(
                    self._node_estimate(node),
                    self._node_estimate(right_node),
                    distinct=not select.all_flags[i],
                ),
            )

        sort_keys = []
        if select.order_by_all:
            for i in range(len(out_cols)):
                sort_keys.append((lambda ctx, i=i: ctx.row[i], False, None))
        elif select.order_by:
            names = [c.name.lower() for c in out_cols]
            for item in select.order_by:
                index: Optional[int] = None
                if isinstance(item.expr, ColumnRef) and item.expr.table is None:
                    lowered = item.expr.name.lower()
                    if lowered in names:
                        index = names.index(lowered)
                elif isinstance(item.expr, Literal) and isinstance(item.expr.value, int):
                    ordinal = item.expr.value
                    if 1 <= ordinal <= len(out_cols):
                        index = ordinal - 1
                if index is None:
                    raise NotSupportedError(
                        "集合查询的 ORDER BY 只支持输出列名或列序号",
                        hint="先给 SELECT 的输出列起别名，再按别名排序",
                    )
                sort_keys.append(
                    (
                        lambda ctx, i=index: ctx.row[i],
                        item.descending,
                        item.nulls_first,
                    )
                )
            node = Sort(
                child=node,
                keys=sort_keys,
                columns=node.columns,
                estimated=sort_estimate(
                    self._node_estimate(node), keys=len(sort_keys)
                ),
            )

        limit_value = self._limit_value(select.limit, "LIMIT")
        offset_value = self._limit_value(select.offset, "OFFSET")
        if limit_value is not None or offset_value:
            if (
                isinstance(node, Sort)
                and not select.with_ties
                and limit_value is not None
            ):
                node.top_n = (offset_value or 0) + limit_value
            node = Limit(
                child=node,
                limit=limit_value,
                offset=offset_value or 0,
                with_ties=select.with_ties,
                tie_keys=[fn for fn, _descending, _nulls_first in sort_keys],
                columns=node.columns,
                estimated=limit_estimate(
                    self._node_estimate(node),
                    limit=limit_value,
                    offset=offset_value or 0,
                ),
            )
        return node, out_cols

    def _limit_value(self, value, clause: str) -> Optional[int]:
        """把 ``LIMIT`` / ``OFFSET`` 的整数、``$n`` 或常量表达式统一成 int。

        ``None`` 表示不限行数（``LIMIT ALL`` / ``LIMIT NULL`` / 绑定参数为 NULL）。
        """
        def coerce(bound: Any, *, param: bool = False) -> Optional[int]:
            if bound is None:
                return None
            if isinstance(bound, bool):
                raise TypeMismatchError(
                    f"{clause} 需要整数",
                    detail=f"实际是 {type(bound).__name__}",
                )
            if isinstance(bound, int):
                value = bound
            elif isinstance(bound, float):
                if not math.isfinite(bound):
                    raise TypeMismatchError(
                        f"{clause} 需要有限数值",
                        detail=f"实际是 {bound}",
                    )
                value = math.floor(bound + 0.5)
            elif isinstance(bound, str) and not param:
                text = bound.strip()
                try:
                    value = int(text)
                except ValueError:
                    try:
                        number = float(text)
                    except ValueError:
                        raise TypeMismatchError(
                            f"{clause} 需要整数",
                            detail=f"实际是 {bound!r}",
                        ) from None
                    if not math.isfinite(number):
                        raise TypeMismatchError(
                            f"{clause} 需要有限数值",
                            detail=f"实际是 {bound!r}",
                        )
                    value = math.floor(number + 0.5)
            else:
                raise TypeMismatchError(
                    f"{clause} 需要整数",
                    detail=f"实际是 {type(bound).__name__}",
                )
            if value < 0:
                raise TypeMismatchError(
                    f"{clause} 不能为负数",
                    detail=f"实际是 {bound}",
                )
            return value

        if value is None:
            return None
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return coerce(value)
        if isinstance(value, ParamRef):
            index = value.index - 1
            if index < 0 or index >= len(self.params):
                raise UndefinedParameterError(
                    f"参数 ${value.index} 没有绑定值",
                    detail=f"{clause} 引用了这个参数",
                )
            return coerce(self.params[index], param=True)
        fn, _type = self.compile(value, Schema([]), allow_agg=False)
        bound = fn(EvalContext(()))
        return coerce(bound)

    @staticmethod
    def _index_subtree_total(estimate: CostEstimate) -> float:
        """索引路径连同残余 Filter 的总代价。

        索引识别器命中后仍挂一层 ``Filter(compile(where))`` 做语义复核
        （见 ``_bind_base_table``），该 Filter 选择率为 1.0、代价为
        ``filter_estimate(estimate, 1.0).total = estimate.total + estimate.rows``。
        代价比较必须计入这层复核，否则高选择率范围查询会误选索引路径：
        IndexRange(cpu=64) + Filter(+40) = 144 输给 SeqScan(40) + Filter(+40) = 120，
        而只看 index≈104 < seq≈120 会得出相反结论。
        """
        return estimate.total + estimate.rows

    def _note_index_rejected(
        self,
        scan: PlanNode,
        kind: str,
        index_estimate: CostEstimate,
        seq_estimate: CostEstimate,
    ) -> None:
        """索引候选存在但代价更高：把决策依据留在基表扫描的 EXPLAIN 上。"""
        if not isinstance(scan, Scan) or scan.estimated is None:
            return
        scan.estimated = dataclasses.replace(
            scan.estimated,
            reason=(
                scan.estimated.reason
                + f"；{kind}索引命中但代价 index≈{self._index_subtree_total(index_estimate):.0f} "
                f"≥ seq≈{seq_estimate.total:.0f}，选顺序扫描"
            ),
        )

    def _collect_equality_literals(self, expr, schema: Schema) -> dict[str, tuple]:
        """把 AND 链上的 ``列 = 常量`` 收成 ``{列名: (ColumnRef, 值)}``。

        只接受纯 AND 等值链：混入范围、OR、NULL 比较或同一列重复出现就返回
        空字典，宁可退回全表扫描 —— 残余谓词虽已由上层 Filter 兜底，但识别
        器仍保持保守：覆盖不全的等值链不值得为它走索引。
        """
        found: dict[str, tuple] = {}
        pending = [expr]
        while pending:
            item = pending.pop()
            if isinstance(item, BinaryOp) and item.op == "AND":
                pending.extend((item.left, item.right))
                continue
            if not isinstance(item, BinaryOp) or item.op != "=":
                return {}
            ref, literal = _column_literal_pair(item)
            if ref is None or literal is None or literal.value is None:
                return {}
            try:
                pos = schema.resolve(ref.table, ref.name)
                meta = schema.columns[pos]
                source = meta.source_table
                if source is None or meta.name.lower() in found:
                    return {}
                column = self.catalog.get_table(source).column(meta.name)
                if not _literal_type_matches_column(column.type, literal.value):
                    return {}
                value = column.type.coerce(literal.value)
            except (BinderError, ValueError, KeyError):
                return {}
            found[meta.name.lower()] = (ref, value)
        return found

    def _try_composite_lookup(
        self, where, schema: Schema, scan: PlanNode
    ) -> Optional[PlanNode]:
        """识别 ``a = 1 AND b = 2`` 这类命中复合索引全部列的等值条件。"""
        if not isinstance(scan, Scan):
            return None
        if not isinstance(where, BinaryOp) or where.op != "AND":
            return None
        equalities = self._collect_equality_literals(where, schema)
        if len(equalities) < 2:
            return None
        table = self.catalog.get_table(scan.table)
        # 索引路径现在统一由上层 Filter 复核残余谓词（超集契约），所以这里
        # 只要求索引列被等值条件覆盖：``a=1 AND b=2 AND c=3`` 走 (a,b) 索引
        # 时，``c=3`` 由 Filter 兜底，不再因为「索引没盖全」退回全表扫描。
        equality_columns = set(equalities)
        candidates = [
            index
            for index in table.indexes.values()
            if len(index.columns) > 1
            and {col.lower() for col in index.columns} <= equality_columns
        ]
        if not candidates:
            return None
        index = max(candidates, key=lambda item: len(item.columns))
        key = tuple(equalities[col.lower()][1] for col in index.columns)

        base = scan.estimated or unknown_estimate()
        selectivity = self._predicate_selectivity(where, schema)
        seq_estimate = filter_estimate(base, selectivity)
        estimate = index_access_estimate(base, selectivity, algorithm="index_lookup")
        if self._index_subtree_total(estimate) >= seq_estimate.total:
            self._note_index_rejected(scan, "复合等值", estimate, seq_estimate)
            return None
        return IndexLookup(
            columns=scan.columns,
            table=scan.table,
            alias=scan.alias,
            index_name=index.name,
            index_columns=index.columns,
            key=key,
            as_of_lsn=scan.as_of_lsn,
            as_of_time=scan.as_of_time,
            estimated=CostEstimate(
                rows=estimate.rows,
                cpu=estimate.cpu,
                confidence=estimate.confidence,
                algorithm=estimate.algorithm,
                reason=(
                    f"复合等值谓词命中索引 {index.name}；SeqScan≈{base.rows:.0f} → "
                    f"IndexScan≈{estimate.rows:.0f}"
                    f"；代价 index≈{self._index_subtree_total(estimate):.0f} < seq≈{seq_estimate.total:.0f}"
                ),
            ),
        )

    def _collect_or_equalities(self, expr, schema: Schema):
        """把 ``col = v1 OR col = v2 ...`` 收成 ``(ColumnRef, [值...])``。

        要求 OR 链上每一片都是同一列的 ``= 常量``，且常量非 NULL。混入
        其他形状就返回 ``(None, [])``——残余谓词虽已由上层 Filter 兜底，
        识别器仍保持保守，不把非等值形状误当等值点查。NULL 常量同样拒绝：
        ``col = NULL`` 永远不是 TRUE，交给上层 Filter 求值更安全。
        """
        pending = [expr]
        ref: Optional[ColumnRef] = None
        values: list = []
        while pending:
            item = pending.pop(0)
            if isinstance(item, BinaryOp) and item.op == "OR":
                pending.insert(0, item.right)
                pending.insert(0, item.left)
                continue
            # OR 链每一片必须是同列的 ``= 常量``。此前不校验 op，把
            # ``a > 20 OR a < 10`` 当成两次等值点查，结果少返回整段范围。
            if not isinstance(item, BinaryOp) or item.op != "=":
                return None, []
            left, right = item.left, item.right
            if isinstance(right, ColumnRef) and isinstance(left, Literal):
                left, right = right, left
            if not isinstance(left, ColumnRef) or not isinstance(right, Literal):
                return None, []
            if right.value is None:
                return None, []
            name = left.name.lower()
            if ref is not None and ref.name.lower() != name:
                return None, []
            try:
                _ = schema.resolve(left.table, left.name)
            except (BinderError, KeyError):
                return None, []
            if ref is None:
                ref = left
            values.append(right.value)
        if ref is None or not values:
            return None, []
        return ref, values

    @staticmethod
    def _index_for_leftmost(table, schema: Schema, ref: ColumnRef):
        """为 IN / 范围 / LIKE 前缀选择单列索引或复合索引的最左前缀。"""
        try:
            idx = schema.resolve(ref.table, ref.name)
            col_name = schema.columns[idx].name.lower()
            # 表列别名（AS x(code, ...)）下 SchemaColumn.name 是别名，
            # 位置不变：按序号回到基表列名，避免拿别名去查 catalog。
            if col_name not in table.column_names:
                col_name = table.column_names[idx].lower()
        except (BinderError, KeyError):
            return None, ""
        index = table.index_for_columns((col_name,))
        if index is None:
            index = next(
                (
                    idx
                    for idx in table.indexes.values()
                    if len(idx.columns) > 1 and idx.columns[0].lower() == col_name
                ),
                None,
            )
        return index, col_name

    def _try_index_in(
        self, where, schema: Schema, scan: PlanNode
    ) -> Optional[PlanNode]:
        """识别 ``col IN (v1, v2, ...)`` 与同列 ``col=v1 OR col=v2``。

        这两者语义相同，都是几次点查后去重。只处理整条 WHERE 就是这一个
        条件、且列表项全是字面量的情况；``IN (SELECT ...)``、含 NULL 的
        列表、负向 ``NOT IN`` 都退回上层 Filter，避免三值逻辑漏判。
        """
        if not isinstance(scan, Scan):
            return None

        ref: Optional[ColumnRef] = None
        raw_values: list = []
        if isinstance(where, InList):
            if where.negated or not isinstance(where.operand, ColumnRef):
                return None
            if not all(isinstance(item, Literal) for item in where.items):
                return None
            if any(item.value is None for item in where.items):
                return None
            try:
                _ = schema.resolve(where.operand.table, where.operand.name)
            except (BinderError, KeyError):
                return None
            ref = where.operand
            raw_values = [item.value for item in where.items]
        elif isinstance(where, BinaryOp) and where.op == "OR":
            ref, raw_values = self._collect_or_equalities(where, schema)
            if ref is None:
                return None
        else:
            return None

        table = self.catalog.get_table(scan.table)
        index, col_name = self._index_for_leftmost(table, schema, ref)
        if index is None:
            return None
        column = table.column(col_name)
        if not all(_literal_type_matches_column(column.type, v) for v in raw_values):
            return None
        try:
            keys_raw = [column.type.coerce(v) for v in raw_values]
        except (ValueError, TypeError, TypeMismatchError, NotSupportedError):
            return None
        # 去重同时保持书写顺序，避免重复值多付一次树下降。
        keys: list[tuple] = []
        seen: set = set()
        for value in keys_raw:
            marker = (type(value).__name__, value)
            if marker in seen:
                continue
            seen.add(marker)
            keys.append((value,))
        if not keys:
            return None

        base = scan.estimated or unknown_estimate()
        per_value = (
            _stats_equality_selectivity(self.catalog, ref, schema) or EQ_SELECTIVITY
        )
        selectivity = min(1.0, per_value * len(keys))
        seq_estimate = filter_estimate(base, selectivity)
        estimate = index_access_estimate(
            base, selectivity, algorithm="index_in", probes=len(keys)
        )
        if self._index_subtree_total(estimate) >= seq_estimate.total:
            self._note_index_rejected(scan, "IN 列表", estimate, seq_estimate)
            return None
        values_text = " | ".join(
            ", ".join(repr(v) for v in key) for key in keys
        )
        return IndexInLookup(
            columns=scan.columns,
            table=scan.table,
            alias=scan.alias,
            index_name=index.name,
            index_columns=index.columns,
            keys=tuple(keys),
            as_of_lsn=scan.as_of_lsn,
            as_of_time=scan.as_of_time,
            estimated=CostEstimate(
                rows=estimate.rows,
                cpu=estimate.cpu,
                confidence=estimate.confidence,
                algorithm=estimate.algorithm,
                reason=(
                    f"IN 列表命中索引；SeqScan≈{base.rows:.0f} → "
                    f"IndexScan≈{estimate.rows:.0f}（{len(keys)} 次点查）"
                    f"；代价 index≈{self._index_subtree_total(estimate):.0f} < seq≈{seq_estimate.total:.0f}"
                ),
            ),
        )

    def _try_index_lookup(
        self, where, schema: Schema, scan: PlanNode
    ) -> Optional[PlanNode]:
        """识别 ``col = 常量`` 这种能走索引的等值条件。

        只处理单列等值，且要求该列上确实有索引。更复杂的条件留给全表扫描 +
        Filter —— 与其做一个半吊子的索引匹配，不如明确只支持一种模式。
        """
        if not isinstance(scan, Scan):
            return None
        if not isinstance(where, BinaryOp) or where.op != "=":
            return None

        left, right = where.left, where.right
        if isinstance(right, ColumnRef) and isinstance(left, Literal):
            left, right = right, left
        if not isinstance(left, ColumnRef) or not isinstance(right, Literal):
            return None
        if right.value is None:
            return None

        table = self.catalog.get_table(scan.table)
        try:
            # 列别名（如 SELECT x AS code FROM users x WHERE code=1）需还原基表列名
            idx = schema.resolve(left.table, left.name)
            col_name = schema.columns[idx].name.lower()
            if col_name not in table.column_names:
                col_name = table.column_names[idx].lower()
            column = table.column(col_name)
        except (BinderError, KeyError):
            return None
        index = table.index_for_columns((col_name,))
        if not _literal_type_matches_column(column.type, right.value):
            return None
        try:
            value = column.type.coerce(right.value)
        except (ValueError, TypeError, TypeMismatchError, NotSupportedError):
            return None

        base = scan.estimated or unknown_estimate()
        selectivity = (
            _stats_equality_selectivity(self.catalog, left, schema)
            or EQ_SELECTIVITY
        )
        seq_estimate = filter_estimate(base, selectivity)
        if index is None:
            # B+ 树最左前缀：复合索引 (k, v) 也能服务单列 k = 常量，
            # 用短边界 (value,) 扫出所有 (value, *) 键，执行器按 prefix_equal 复核。
            index = next(
                (
                    idx for idx in table.indexes.values()
                    if len(idx.columns) > 1 and idx.columns[0].lower() == col_name
                ),
                None,
            )
            if index is None:
                return None
            estimate = index_access_estimate(
                base, selectivity, algorithm="index_range"
            )
            if self._index_subtree_total(estimate) >= seq_estimate.total:
                self._note_index_rejected(scan, "等值前缀", estimate, seq_estimate)
                return None
            return IndexRange(
                columns=scan.columns,
                table=scan.table,
                alias=scan.alias,
                index_name=index.name,
                index_columns=index.columns,
                low=(value,),
                high=(value,),
                low_inclusive=True,
                high_inclusive=True,
                prefix_equal=(value,),
                as_of_lsn=scan.as_of_lsn,
                as_of_time=scan.as_of_time,
                estimated=CostEstimate(
                    rows=estimate.rows,
                    cpu=estimate.cpu,
                    confidence=estimate.confidence,
                    algorithm=estimate.algorithm,
                    reason=(
                        f"等值谓词命中复合索引最左前缀；SeqScan≈{base.rows:.0f} → "
                        f"IndexRange≈{estimate.rows:.0f}"
                        f"；代价 index≈{self._index_subtree_total(estimate):.0f} < seq≈{seq_estimate.total:.0f}"
                    ),
                ),
            )
        estimate = index_access_estimate(
            base, selectivity, algorithm="index_lookup"
        )
        if self._index_subtree_total(estimate) >= seq_estimate.total:
            self._note_index_rejected(scan, "等值", estimate, seq_estimate)
            return None
        return IndexLookup(
            columns=scan.columns,
            table=scan.table,
            alias=scan.alias,
            index_name=index.name,
            index_columns=index.columns,
            key=(value,),
            as_of_lsn=scan.as_of_lsn,
            as_of_time=scan.as_of_time,
            estimated=CostEstimate(
                rows=estimate.rows,
                cpu=estimate.cpu,
                confidence=estimate.confidence,
                algorithm=estimate.algorithm,
                reason=(
                    f"等值谓词命中索引；SeqScan≈{base.rows:.0f} → "
                    f"IndexScan≈{estimate.rows:.0f}"
                    f"；代价 index≈{self._index_subtree_total(estimate):.0f} < seq≈{seq_estimate.total:.0f}"
                ),
            ),
        )

    @staticmethod
    def _range_bounds_of(item, schema: Schema):
        """解析单个范围谓词，返回 ``(ref, low, high, low_inc, high_inc)``。

        只认 ``>`` / ``>=`` / ``<`` / ``<=`` / 正向 ``BETWEEN``，且必须是
        ``列 比较 字面量``（字面量在左时翻转比较符）。非范围形状返回 None。
        ``low`` / ``high`` 为 None 表示该侧无界；字面量 None 直接拒绝。
        """
        if isinstance(item, Between):
            if item.negated or not isinstance(item.operand, ColumnRef):
                return None
            if not isinstance(item.low, Literal) or not isinstance(item.high, Literal):
                return None
            if item.low.value is None or item.high.value is None:
                return None
            return item.operand, item.low.value, item.high.value, True, True
        if not isinstance(item, BinaryOp) or item.op not in (">", ">=", "<", "<="):
            return None
        left, right = item.left, item.right
        op = item.op
        if isinstance(left, Literal) and isinstance(right, ColumnRef):
            left, right = right, left
            op = {"<": ">", ">": "<", "<=": ">=", ">=": "<="}[op]
        if not isinstance(left, ColumnRef) or not isinstance(right, Literal):
            return None
        if right.value is None:
            return None
        low = high = None
        low_inc = high_inc = True
        if op == ">":
            low, low_inc = right.value, False
        elif op == ">=":
            low = right.value
        elif op == "<":
            high, high_inc = right.value, False
        else:
            high = right.value
        return left, low, high, low_inc, high_inc

    def _collect_range_bounds(self, where, schema: Schema):
        """把 AND 链上同一列的范围谓词取交集，合成一个 B+ 树区间。

        每条叶子都必须是同一列的范围条件（``> >= < <= BETWEEN``）；混入
        等值、OR、NULL、其他列或任何别的形状就整体返回 None，退回原有路径。
        下界取最大值、上界取最小值，开闭性取更严格的一侧（有任一开端点则
        开）。上层 Filter 会用完整谓词复核，所以这里只做候选收窄，不会漏行。

        返回 ``(ref, low, high, low_inc, high_inc)``；至少需要两条同列范围
        谓词才合并（单条交给原来的单条件路径，避免改变既有 EXPLAIN 文案）。
        """
        pending = [where]
        leaves: list = []
        while pending:
            item = pending.pop()
            if isinstance(item, BinaryOp) and item.op == "AND":
                pending.extend((item.left, item.right))
                continue
            leaves.append(item)
        if len(leaves) < 2:
            return None

        ref: Optional[ColumnRef] = None
        key: Optional[str] = None
        low = high = None
        low_inc = high_inc = True
        for leaf in leaves:
            parsed = self._range_bounds_of(leaf, schema)
            if parsed is None:
                return None
            leaf_ref, l, h, l_inc, h_inc = parsed
            try:
                pos = schema.resolve(leaf_ref.table, leaf_ref.name)
                meta = schema.columns[pos]
                col_key = (meta.source_table, meta.name.lower())
            except (BinderError, KeyError, IndexError):
                return None
            if col_key[0] is None:
                return None
            if key is None:
                key, ref = col_key, leaf_ref
            elif key != col_key:
                return None

            if l is not None:
                if low is None or l > low:
                    low, low_inc = l, l_inc
                elif l == low:
                    low_inc = low_inc and l_inc
            if h is not None:
                if high is None or h < high:
                    high, high_inc = h, h_inc
                elif h == high:
                    high_inc = high_inc and h_inc

        if ref is None or (low is None and high is None):
            return None
        return ref, low, high, low_inc, high_inc

    def _try_index_range(
        self, where, schema: Schema, scan: PlanNode
    ) -> Optional[PlanNode]:
        """识别单列范围条件：``>`` / ``>=`` / ``<`` / ``<=`` / ``BETWEEN``。

        支持两类形状：①整条 WHERE 就是单个范围条件；②AND 链上同列的多条
        范围条件取交集。混入其他列 / OR / NULL 的交给全表扫描 + Filter。
        """
        if not isinstance(scan, Scan):
            return None

        column_ref: Optional[ColumnRef] = None
        merged = False
        single = self._range_bounds_of(where, schema)
        if single is not None:
            column_ref, low, high, low_inclusive, high_inclusive = single
        else:
            bounds = self._collect_range_bounds(where, schema)
            if bounds is None:
                return None
            column_ref, low, high, low_inclusive, high_inclusive = bounds
            merged = True

        table = self.catalog.get_table(scan.table)
        if not table.indexes:
            return None
        index, col_name = self._index_for_leftmost(table, schema, column_ref)
        if index is None:
            return None
        column = table.column(col_name)
        try:
            low_key = (column.type.coerce(low),) if low is not None else None
            high_key = (column.type.coerce(high),) if high is not None else None
        except (ValueError, TypeError, TypeMismatchError, NotSupportedError):
            return None

        base = scan.estimated or unknown_estimate()
        stats_selectivity = _stats_range_selectivity(
            self.catalog, column_ref, schema, low, high
        )
        selectivity = (
            stats_selectivity if stats_selectivity is not None else RANGE_SELECTIVITY
        )
        seq_estimate = filter_estimate(base, selectivity)
        estimate = index_access_estimate(base, selectivity, algorithm="index_range")
        if self._index_subtree_total(estimate) >= seq_estimate.total:
            self._note_index_rejected(scan, "范围", estimate, seq_estimate)
            return None
        return IndexRange(
            columns=scan.columns,
            table=scan.table,
            alias=scan.alias,
            index_name=index.name,
            index_columns=index.columns,
            low=low_key,
            high=high_key,
            low_inclusive=low_inclusive,
            high_inclusive=high_inclusive,
            as_of_lsn=scan.as_of_lsn,
            as_of_time=scan.as_of_time,
            estimated=CostEstimate(
                rows=estimate.rows,
                cpu=estimate.cpu,
                confidence=estimate.confidence,
                algorithm=estimate.algorithm,
                reason=(
                    f"{'同列多范围取交集' if merged else '范围谓词'}命中索引；"
                    f"SeqScan≈{base.rows:.0f} → "
                    f"IndexRange≈{estimate.rows:.0f}"
                    f"；代价 index≈{self._index_subtree_total(estimate):.0f} < seq≈{seq_estimate.total:.0f}"
                ),
            ),
        )

    @staticmethod
    def _like_prefix_bounds(pattern: str) -> Optional[tuple[str, str]]:
        """把 ``'abc%'`` 转成半开范围 ``('abc', 'abd')``。

        只接受"尾部恰好一个 ``%``、前面没有通配符"的模式；``%`` 在中间、
        ``_`` 单字符通配、空前缀都不转，交给 Filter 精确求值。上界取最后一个
        字符的码点 +1；末位是 ``\\uffff`` 时逐位进位，全部进位失败（模式前缀
        全由 ``\\uffff`` 组成）时返回 None，宁可退回顺序扫描也不构造错边界。
        """
        if not pattern.endswith("%") or not pattern[:-1]:
            return None
        prefix = pattern[:-1]
        if "%" in prefix or "_" in prefix:
            return None
        chars = list(prefix)
        while chars:
            code = ord(chars[-1])
            if code < 0x10FFFF:
                chars[-1] = chr(code + 1)
                return prefix, "".join(chars)
            chars.pop()
        return None

    def _try_index_like(
        self, where, schema: Schema, scan: PlanNode
    ) -> Optional[PlanNode]:
        """识别 ``col LIKE 'prefix%'`` 并转成 B+ 树前缀范围扫描。

        严格限定形状：单个字符串字面量、不带 ESCAPE、非 ``NOT LIKE``、尾部
        一个 ``%`` 且前缀非空；列必须是字符串类型且有单列索引。任何其他
        形状都退回上层 Filter——索引路径只做能保证与 LIKE 语义等价的匹配。
        """
        if not isinstance(scan, Scan) or not isinstance(where, Like):
            return None
        if where.negated or where.escape is not None or where.case_insensitive:
            return None
        if not isinstance(where.operand, ColumnRef) or not isinstance(
            where.pattern, Literal
        ):
            return None
        pattern = where.pattern.value
        if not isinstance(pattern, str):
            return None
        bounds = self._like_prefix_bounds(pattern)
        if bounds is None:
            return None
        prefix, upper = bounds

        table = self.catalog.get_table(scan.table)
        if not table.indexes:
            return None
        index, col_name = self._index_for_leftmost(table, schema, where.operand)
        if index is None:
            return None
        column = table.column(col_name)
        if not column.type.is_string:
            return None
        try:
            low_key = (column.type.coerce(prefix),)
            high_key = (column.type.coerce(upper),)
        except (ValueError, TypeError, TypeMismatchError, NotSupportedError):
            return None

        base = scan.estimated or unknown_estimate()
        stats_selectivity = _stats_range_selectivity(
            self.catalog, where.operand, schema, prefix, upper
        )
        selectivity = (
            stats_selectivity if stats_selectivity is not None else RANGE_SELECTIVITY
        )
        seq_estimate = filter_estimate(base, selectivity)
        estimate = index_access_estimate(base, selectivity, algorithm="index_range")
        if self._index_subtree_total(estimate) >= seq_estimate.total:
            self._note_index_rejected(scan, "LIKE 前缀", estimate, seq_estimate)
            return None
        return IndexRange(
            columns=scan.columns,
            table=scan.table,
            alias=scan.alias,
            index_name=index.name,
            index_columns=index.columns,
            low=low_key,
            high=high_key,
            low_inclusive=True,
            high_inclusive=False,
            like_prefix=prefix,
            as_of_lsn=scan.as_of_lsn,
            as_of_time=scan.as_of_time,
            estimated=CostEstimate(
                rows=estimate.rows,
                cpu=estimate.cpu,
                confidence=estimate.confidence,
                algorithm=estimate.algorithm,
                reason=(
                    f"LIKE 前缀谓词命中索引；SeqScan≈{base.rows:.0f} → "
                    f"IndexRange≈{estimate.rows:.0f}"
                    f"；代价 index≈{self._index_subtree_total(estimate):.0f} < seq≈{seq_estimate.total:.0f}"
                ),
            ),
        )

    @staticmethod
    def _parse_range_terms(term):
        """单个范围条件 → ``(列, 下界, 上界, 含下界, 含上界)``；不识别返回 None。"""
        if isinstance(term, Between):
            if (
                term.negated
                or not isinstance(term.operand, ColumnRef)
                or not isinstance(term.low, Literal)
                or not isinstance(term.high, Literal)
                or term.low.value is None
                or term.high.value is None
            ):
                return None
            return term.operand, term.low.value, term.high.value, True, True
        if isinstance(term, BinaryOp) and term.op in (">", ">=", "<", "<="):
            left, right, op = term.left, term.right, term.op
            if isinstance(left, Literal) and isinstance(right, ColumnRef):
                left, right = right, left
                op = {"<": ">", ">": "<", "<=": ">=", ">=": "<="}[op]
            if (
                not isinstance(left, ColumnRef)
                or not isinstance(right, Literal)
                or right.value is None
            ):
                return None
            low = high = None
            low_inc = high_inc = True
            if op == ">":
                low, low_inc = right.value, False
            elif op == ">=":
                low = right.value
            elif op == "<":
                high, high_inc = right.value, False
            else:
                high = right.value
            return left, low, high, low_inc, high_inc
        return None

    def _try_composite_range(
        self, where, schema: Schema, scan: PlanNode
    ) -> Optional[PlanNode]:
        """识别 ``a = 1 AND b > 2`` 这类命中复合索引前缀 + 范围的条件。

        索引列必须严格排成 ``[等值列...] + [范围列]``，别的形状留给全表扫描。
        执行器按 ``prefix_equal`` 复核边界泄露的其他前缀行。
        """
        if not isinstance(scan, Scan):
            return None
        if not isinstance(where, BinaryOp) or where.op != "AND":
            return None

        terms: list = []
        pending = [where]
        while pending:
            item = pending.pop()
            if isinstance(item, BinaryOp) and item.op == "AND":
                pending.append(item.right)
                pending.append(item.left)
            else:
                terms.append(item)

        equalities: dict[str, Any] = {}
        range_column: Optional[ColumnRef] = None
        low = high = None
        low_inclusive = high_inclusive = True
        for term in terms:
            if isinstance(term, BinaryOp) and term.op == "=":
                ref, literal = _column_literal_pair(term)
                if ref is None or literal is None or literal.value is None:
                    return None
                try:
                    pos = schema.resolve(ref.table, ref.name)
                    meta = schema.columns[pos]
                    source = meta.source_table
                    if source is None or meta.name.lower() in equalities:
                        return None
                    column = self.catalog.get_table(source).column(meta.name)
                    equalities[meta.name.lower()] = column.type.coerce(literal.value)
                except (BinderError, ValueError, KeyError):
                    return None
                continue
            if range_column is not None:
                return None
            parsed = self._parse_range_terms(term)
            if parsed is None:
                return None
            range_column, low, high, low_inclusive, high_inclusive = parsed

        if not equalities or range_column is None:
            return None
        range_name = range_column.name.lower()
        if range_name in equalities:
            return None

        table = self.catalog.get_table(scan.table)
        candidates: list[tuple[Any, list[str]]] = []
        for index in table.indexes.values():
            cols = [c.lower() for c in index.columns]
            if (
                len(cols) == len(equalities) + 1
                and cols[-1] == range_name
                and set(cols[:-1]) == set(equalities)
            ):
                candidates.append((index, cols))
        if not candidates:
            return None
        index, cols = max(candidates, key=lambda item: len(item[1]))

        column = table.column(range_name)
        try:
            low_value = column.type.coerce(low) if low is not None else None
            high_value = column.type.coerce(high) if high is not None else None
        except (ValueError, TypeError, TypeMismatchError, NotSupportedError):
            return None
        prefix = tuple(equalities[c] for c in cols[:-1])
        low_key = prefix + ((low_value,) if low_value is not None else ())
        high_key = prefix + ((high_value,) if high_value is not None else ())

        base = scan.estimated or unknown_estimate()
        selectivity = self._predicate_selectivity(where, schema)
        seq_estimate = filter_estimate(base, selectivity)
        estimate = index_access_estimate(base, selectivity, algorithm="index_range")
        if self._index_subtree_total(estimate) >= seq_estimate.total:
            self._note_index_rejected(scan, "复合范围", estimate, seq_estimate)
            return None
        return IndexRange(
            columns=scan.columns,
            table=scan.table,
            alias=scan.alias,
            index_name=index.name,
            index_columns=index.columns,
            low=low_key,
            high=high_key if high is not None else None,
            low_inclusive=low_inclusive,
            high_inclusive=high_inclusive,
            prefix_equal=prefix,
            as_of_lsn=scan.as_of_lsn,
            as_of_time=scan.as_of_time,
            estimated=CostEstimate(
                rows=estimate.rows,
                cpu=estimate.cpu,
                confidence=estimate.confidence,
                algorithm=estimate.algorithm,
                reason=(
                    f"复合范围谓词命中索引 {index.name}；SeqScan≈{base.rows:.0f} → "
                    f"IndexRange≈{estimate.rows:.0f}"
                    f"；代价 index≈{self._index_subtree_total(estimate):.0f} < seq≈{seq_estimate.total:.0f}"
                ),
            ),
        )

    def _equi_keys(
        self, on, merged: Schema, left_width: int
    ) -> tuple[tuple[tuple[int, int], ...], tuple[str, ...]]:
        """从 ``ON`` 里提取左右两侧的等值列对，供哈希连接使用。

        只提取顶层 ``AND`` 的连接项；``OR`` 里的等值不能单独当哈希键，
        否则会把本应匹配的行漏掉。剩余谓词仍由完整 ``on`` 复核。
        """
        if on is None:
            return (), ()
        keys: list[tuple[int, int]] = []
        labels: list[str] = []
        for expr in _conjuncts(on):
            if not isinstance(expr, BinaryOp) or expr.op != "=":
                continue
            left, right = expr.left, expr.right
            if not isinstance(left, ColumnRef) or not isinstance(right, ColumnRef):
                continue
            li = merged.resolve(left.table, left.name)
            ri = merged.resolve(right.table, right.name)
            if li >= left_width > ri:
                li, ri = ri, li
            if not (li < left_width <= ri):
                continue
            lcol, rcol = merged.columns[li], merged.columns[ri]
            keys.append((li, ri - left_width))
            labels.append(f"{lcol.qualifier}.{lcol.name} = {rcol.qualifier}.{rcol.name}")
        return tuple(keys), tuple(labels)

    def _node_estimate(self, node: PlanNode):
        est = node.estimated or unknown_estimate()
        hbo = self.catalog.feedback.hbo_lookup()
        if hbo is not None:
            label = _hbo_node_label(node)
            actual = hbo.get(label)
            if actual is not None and actual >= 0 and est.rows > 0:
                scale = min(max(actual / est.rows, 0.05), 20.0)
                return replace(
                    est,
                    rows=max(1.0, actual),
                    cpu=est.cpu * scale,
                    reason=(est.reason + "；HBO 历史基数") if est.reason else "HBO 历史基数",
                )
        return est

    @staticmethod
    def _choose_join_algorithm(left: PlanNode, right: PlanNode, hash_keys) -> str:
        """双侧均按等值键升序有序时选归并连接，输出继承连接键序。"""
        if not hash_keys:
            return "hash"
        lnames = tuple(left.columns[li].name.lower() for li, _ in hash_keys)
        rnames = tuple(right.columns[ri].name.lower() for _, ri in hash_keys)
        wanted_l = tuple((n, False) for n in lnames)
        wanted_r = tuple((n, False) for n in rnames)
        lo = left.delivered_ordering()
        ro = right.delivered_ordering()
        if lo[: len(wanted_l)] == wanted_l and ro[: len(wanted_r)] == wanted_r:
            return "merge"
        return "hash"



    def _predicate_selectivity(self, expr, schema: Optional[Schema] = None) -> float:
        """给常见谓词选择率；有 ANALYZE 统计时优先用列级 n_distinct。"""
        if isinstance(expr, BinaryOp):
            if expr.op == "AND":
                left = self._predicate_selectivity(expr.left, schema)
                right = self._predicate_selectivity(expr.right, schema)
                # 同列上的多个范围/等值条件相互关联（如 id>=10 AND id<=40），
                # 按独立事件相乘会低估选择率，与索引范围路径的估算不一致，
                # 甚至让 OR 分支的估算低于其中一支。取较窄选择率与索引路径对齐。
                lc, rc = _predicate_column(expr.left), _predicate_column(expr.right)
                if lc is not None and lc == rc:
                    return min(left, right)
                adjusted = _pair_equality_correction(
                    self.catalog, schema, expr.left, expr.right, left, right
                )
                if adjusted is not None:
                    return adjusted
                return left * right
            if expr.op == "OR":
                left = self._predicate_selectivity(expr.left, schema)
                right = self._predicate_selectivity(expr.right, schema)
                return left + right - left * right
            if expr.op == "=":
                ref, literal = _column_literal_pair(expr)
                if ref is not None and schema is not None:
                    value = _stats_equality_selectivity(
                        self.catalog, ref, schema, literal.value if literal else None
                    )
                    if value is not None:
                        return value
                return EQ_SELECTIVITY
            if expr.op in (">", ">=", "<", "<="):
                pair = _column_range_pair(expr, schema)
                if pair is not None and schema is not None:
                    ref, low, high = pair
                    value = _stats_range_selectivity(
                        self.catalog, ref, schema, low, high
                    )
                    if value is not None:
                        return value
                return RANGE_SELECTIVITY
        if isinstance(expr, Between):
            pair = _column_range_pair(expr, schema)
            if pair is not None and schema is not None:
                ref, low, high = pair
                value = _stats_range_selectivity(
                    self.catalog, ref, schema, low, high
                )
                if value is not None:
                    return value
            return RANGE_SELECTIVITY
        return OTHER_SELECTIVITY

    def _cross_equalities(
        self, where, left: Schema, right: Schema
    ) -> Optional[Expr]:
        """从 WHERE 顶层的 AND 项里挑出跨左右两个数据源的等值条件。

        只收集 ``列 = 列`` 且两列分别能解析到左右两侧的项。其他谓词继续由
        上层 Filter 处理，所以这里即使多收集也不会改变结果。
        """
        if where is None:
            return None
        terms: list[Expr] = []
        for expr in _conjuncts(where):
            if not isinstance(expr, BinaryOp) or expr.op != "=":
                continue
            if not isinstance(expr.left, ColumnRef) or not isinstance(
                expr.right, ColumnRef
            ):
                continue
            try:
                left.resolve(expr.left.table, expr.left.name)
                right.resolve(expr.right.table, expr.right.name)
            except BinderError:
                try:
                    left.resolve(expr.right.table, expr.right.name)
                    right.resolve(expr.left.table, expr.left.name)
                except BinderError:
                    continue
            terms.append(expr)
        if not terms:
            return None
        combined = terms[0]
        for term in terms[1:]:
            combined = BinaryOp(op="AND", left=combined, right=term)
        return combined

    def _source_index(self, schemas: list[Schema], col: ColumnRef) -> Optional[int]:
        """返回列引用所属的数据源下标；找不到或歧义时返回 ``None``。"""
        found: Optional[int] = None
        for i, schema in enumerate(schemas):
            try:
                schema.resolve(col.table, col.name)
            except BinderError:
                continue
            if found is not None:
                return None
            found = i
        return found

    def _join_edges(
        self, where, schemas: list[Schema], extra_conditions=()
    ) -> set[tuple[int, int]]:
        """收集 ``WHERE`` / ``ON`` 顶层 AND 中跨数据源的等值边。"""
        edges: set[tuple[int, int]] = set()
        conditions = list(_conjuncts(where)) if where is not None else []
        for extra in extra_conditions:
            conditions.extend(_conjuncts(extra))
        for expr in conditions:
            if not isinstance(expr, BinaryOp) or expr.op != "=":
                continue
            if not isinstance(expr.left, ColumnRef) or not isinstance(
                expr.right, ColumnRef
            ):
                continue
            left = self._source_index(schemas, expr.left)
            right = self._source_index(schemas, expr.right)
            if left is None or right is None or left == right:
                continue
            edges.add((min(left, right), max(left, right)))
        return edges

    def _o3_order(
        self,
        n: int,
        bindings: list[tuple[PlanNode, Schema]],
        where,
        extra_conditions=(),
    ) -> list[int] | None:
        """n>8 时构造 α-acyclic 连接树并给出无笛卡尔积的左深顺序。"""
        schemas = [schema for _node, schema in bindings]
        conditions = list(_conjuncts(where)) if where is not None else []
        for extra in extra_conditions:
            conditions.extend(_conjuncts(extra))
        parent: dict[tuple[int, str], tuple[int, str]] = {}

        def find(x):
            parent.setdefault(x, x)
            while parent[x] != x:
                parent[x] = parent[parent[x]]
                x = parent[x]
            return x

        def union(a, b):
            ra, rb = find(a), find(b)
            if ra != rb:
                parent[ra] = rb

        for expr in conditions:
            if (
                not isinstance(expr, BinaryOp)
                or expr.op != "="
                or not isinstance(expr.left, ColumnRef)
                or not isinstance(expr.right, ColumnRef)
            ):
                continue
            i = self._source_index(schemas, expr.left)
            j = self._source_index(schemas, expr.right)
            if i is None or j is None or i == j:
                continue
            union((i, expr.left.name.lower()), (j, expr.right.name.lower()))
        var_ids: dict[tuple[int, str], int] = {}
        edges: list[frozenset[int]] = []
        for i, schema in enumerate(schemas):
            attrs = set()
            for col in schema.columns:
                key = (i, col.name.lower())
                root = find(key)
                if root not in var_ids:
                    var_ids[root] = len(var_ids)
                attrs.add(var_ids[root])
            edges.append(frozenset(attrs))
        sizes = [self._node_estimate(node).rows for node, _schema in bindings]
        return o3_join_order(sizes, edges)

    def _choose_join_order(
        self, bindings: list[tuple[PlanNode, Schema]], where,
        extra_conditions=(),
    ) -> tuple[Optional[list[int]], int, list[tuple[str, float, float]]]:
        """用左深动态规划选择连接顺序；不满足条件时返回 ``(None, 0, [])``。

        对隐式逗号连接和纯 INNER 显式 JOIN 链生效；外连接/混合 JOIN 仍按原序。
        状态是“已选源集合”的最优
        左深顺序；每一步把一个新的源接到左侧，代价取 ``rows + cpu``。源数超过
        8 时直接回退原序，避免为小收益引入指数级状态。

        第三个返回值是**完整集合上的候选顺序代价**：每个能拼出全部源的最后
        一步都记一条 ``(顺序标签, rows, cpu)``，按代价升序、最多 5 条，第 0 条
        即胜出者。它只用于 EXPLAIN 展开，不参与决策。
        """
        n = len(bindings)
        self._o3_selected = False
        if n < 3 or n > 8:
            if n > 8:
                o3 = self._o3_order(n, bindings, where, extra_conditions)
                if o3 is not None:
                    self._o3_selected = True
                    return o3, 1, []
            return None, 0, []
        schemas = [schema for _node, schema in bindings]
        edges = self._join_edges(where, schemas, extra_conditions)
        if not edges:
            return None, 0, []
        lb, ub, _key = self._xbound_pool_bounds(bindings, where, extra_conditions)

        # mask -> (估算, 顺序, 该顺序拼接出的 schema)
        best: dict[int, tuple[CostEstimate, tuple[int, ...], Schema]] = {}
        for i, (node, schema) in enumerate(bindings):
            est = self._node_estimate(node)
            best[1 << i] = (est, (i,), schema)

        for mask in range(1, 1 << n):
            if mask & (mask - 1) == 0:
                continue
            for last in range(n):
                bit = 1 << last
                if not (mask & bit):
                    continue
                previous = mask ^ bit
                if previous not in best:
                    continue
                prev_est, prev_order, prev_schema = best[previous]
                right_schema = schemas[last]
                merged = prev_schema.concat(right_schema)
                on_expr = self._cross_equalities(
                    where, prev_schema, right_schema
                )
                keys: tuple[tuple[int, int], ...] = ()
                if on_expr is not None:
                    keys, _labels = self._equi_keys(
                        on_expr, merged, len(prev_schema)
                    )
                right_est = self._node_estimate(bindings[last][0])
                est = _ndv_join_estimate(
                    self.catalog,
                    prev_est,
                    right_est,
                    left_schema=prev_schema,
                    right_schema=right_schema,
                    keys=keys,
                    build_side=choose_build_side(prev_est, right_est),
                )
                if mask == (1 << n) - 1:
                    est = _clip_join_estimate(est, lb, ub or None)
                order = prev_order + (last,)
                rank = (est.total, est.rows, est.cpu, order)
                current = best.get(mask)
                if current is None:
                    best[mask] = (est, order, merged)
                else:
                    current_rank = (
                        current[0].total,
                        current[0].rows,
                        current[0].cpu,
                        current[1],
                    )
                    if rank < current_rank:
                        best[mask] = (est, order, merged)
        final = best[(1 << n) - 1]
        trace = self._trace_join_candidates(
            bindings, where, extra_conditions, best, final[1], lb, ub or None
        )
        return list(final[1]), len(best), trace

    def _xbound_pool_lower_bound(
        self, bindings, where, extra_conditions=()
    ) -> tuple[int, str]:
        """同键等值连接池的 xBound 可证明下界；统计不全时返回 (0, '')。"""
        return self._xbound_pool_bounds(bindings, where, extra_conditions)[:2]

    def _xbound_pool_bounds(
        self, bindings, where, extra_conditions=()
    ) -> tuple[int, int, str]:
        """同键等值连接池的 (xBound 下界, PartBound 上界, 键名)。"""
        schemas = [schema for _node, schema in bindings]
        edges = self._join_edges(where, schemas, extra_conditions)
        if len(edges) < len(bindings) - 1 or where is None:
            return 0, 0, ""
        candidates: set[str] = set()
        for term in _conjuncts(where):
            if (
                isinstance(term, BinaryOp) and term.op == "="
                and isinstance(term.left, ColumnRef)
                and isinstance(term.right, ColumnRef)
                and term.left.name.lower() == term.right.name.lower()
            ):
                candidates.add(term.left.name.lower())
        for key in sorted(candidates):
            stats_list = []
            for schema in schemas:
                col = next(
                    (c for c in schema.columns if c.name == key and c.source_table),
                    None,
                )
                if col is None:
                    break
                try:
                    table = self.catalog.get_table(col.source_table)
                except Exception:
                    break
                # 只有抽样行数=0 且自 ANALYZE 以来未被修改的统计才具备
                # 严格下界保证；否则保守跳过。
                if table.stats_sample_rows or table.rows_modified_since_analyze:
                    break
                st = table.column_stats.get(key)
                if st is None:
                    break
                stats_list.append(st)
            if len(stats_list) != len(schemas):
                continue
            # 确认每条连接边确实都在这同一个键上
            ok = True
            for i, j in edges:
                merged = schemas[i].concat(schemas[j])
                on_expr = self._cross_equalities(where, schemas[i], schemas[j])
                if on_expr is None:
                    ok = False
                    break
                keys, _ = self._equi_keys(on_expr, merged, len(schemas[i]))
                if not keys or any(
                    merged.columns[l].name != key or merged.columns[r].name != key
                    for l, r in keys
                ):
                    ok = False
                    break
            if ok:
                lb = join_size_lower_bound(stats_list, integer_keys=True)
                ub = partbound_join_upper_bound(stats_list, integer_keys=True)
                if lb > 0 or ub is not None:
                    return lb, (ub if ub is not None else 0), key
        return 0, 0, ""

    def _trace_join_candidates(
        self,
        bindings: list[tuple[PlanNode, Schema]],
        where,
        extra_conditions,
        best: dict[int, tuple[CostEstimate, tuple[int, ...], Schema]],
        chosen: tuple[int, ...],
        lower_bound: int = 0,
        upper_bound: int | None = None,
    ) -> list[tuple[str, float, float]]:
        """把「完整集合」上每个可行收尾顺序的代价整理成可展示的候选列表。

        DP 只保留每个子集的最优解，所以这里重放最后一层：对每个末位源，把
        ``全集合 - 该源`` 的最优前缀接上它，算出这条完整顺序的代价。这与
        DP 内部比较的是同一个量（``rows + cpu``），只是把落选者留下来给人看。
        胜出者（``chosen``）固定排第一，其余按代价升序，最多 5 条。

        标签用逗号连接表名，不用 ``⋈``：EXPLAIN 文本会流到 Windows cp936
        控制台，那里编不出这个符号。
        """
        n = len(bindings)
        full = (1 << n) - 1
        labels = [_source_label(bindings[index][0]) for index in range(n)]
        rows: list[tuple[tuple[int, ...], str, float, float]] = []
        for last in range(n):
            previous = full ^ (1 << last)
            entry = best.get(previous)
            if entry is None:
                continue
            prev_est, prev_order, prev_schema = entry
            right_schema = bindings[last][1]
            merged = prev_schema.concat(right_schema)
            on_expr = self._cross_equalities(where, prev_schema, right_schema)
            keys: tuple[tuple[int, int], ...] = ()
            if on_expr is not None:
                keys, _labels = self._equi_keys(on_expr, merged, len(prev_schema))
            right_est = self._node_estimate(bindings[last][0])
            est = _ndv_join_estimate(
                self.catalog,
                prev_est,
                right_est,
                left_schema=prev_schema,
                right_schema=right_schema,
                keys=keys,
                build_side=choose_build_side(prev_est, right_est),
            )
            est = _clip_join_estimate(est, lower_bound, upper_bound)
            order = prev_order + (last,)
            label = ", ".join(labels[index] for index in order)
            rows.append((order, label, est.rows, est.cpu))
        rows.sort(
            key=lambda item: (
                item[0] != tuple(chosen),
                item[2] + item[3],
                item[2],
                item[3],
                item[0],
            )
        )
        return [(label, est_rows, est_cpu) for _o, label, est_rows, est_cpu in rows[:5]]

    def _restore_output_order(
        self,
        node: PlanNode,
        bindings: list[tuple[PlanNode, Schema]],
        order: list[int],
    ) -> tuple[PlanNode, Schema]:
        """把按连接顺序排列的行投影回 SQL 书写顺序。"""
        original = bindings[0][1]
        for _node, schema in bindings[1:]:
            original = original.concat(schema)

        ordered_offsets: dict[int, int] = {}
        offset = 0
        for source in order:
            ordered_offsets[source] = offset
            offset += len(bindings[source][1])

        exprs: list[Callable[[EvalContext], Any]] = []
        for source, (_node, source_schema) in enumerate(bindings):
            new_offset = ordered_offsets[source]
            for local in range(len(source_schema)):
                new_index = new_offset + local
                exprs.append(lambda ctx, i=new_index: ctx.row[i])

        columns = [
            OutputColumn(col.name, col.type) for col in original.columns
        ]
        return (
            Project(
                child=node,
                exprs=exprs,
                columns=columns,
                estimated=project_estimate(
                    self._node_estimate(node), width=len(columns)
                ),
            ),
            original,
        )

    def _bind_from(self, refs, where=None) -> tuple[PlanNode, Schema]:
        if not refs:
            return Values(rows=[()], columns=[]), Schema([])

        # 第 0 个数据源是独立 UNNEST / LATERAL 时没有左侧累积列，
        # 交给常规 _bind_table_ref 路径以保留它自己的 JOIN 链。
        first_dependent = next(
            (
                i for i, r in enumerate(refs)
                if i > 0
                and (
                    getattr(r, "unnest_expr", None) is not None
                    or getattr(r, "generate_series", None) is not None
                    or getattr(r, "lateral", False)
                )
            ),
            None,
        )
        if first_dependent is not None:
            base_refs = refs[:first_dependent]
            if base_refs:
                node, schema = self._bind_from(base_refs, where)
            else:
                node, schema = Values(rows=[()], columns=[]), Schema([])
            for ref in refs[first_dependent:]:
                if getattr(ref, "unnest_expr", None) is not None:
                    node, schema = self._bind_correlated_unnest(node, schema, ref)
                elif getattr(ref, "generate_series", None) is not None:
                    node, schema = self._bind_correlated_generate_series(
                        node, schema, ref
                    )
                elif getattr(ref, "lateral", False):
                    node, schema = self._bind_lateral(node, schema, ref)
                else:
                    sub_node, sub_schema = self._bind_table_ref(ref)
                    merged = schema.concat(sub_schema)
                    node = Join(
                        left=node, right=sub_node, kind="INNER",
                        columns=[OutputColumn(c.name, c.type) for c in merged.columns],
                        estimated=join_estimate(self._node_estimate(node), self._node_estimate(sub_node)),
                    )
                    schema = merged
            return node, schema

        explicit_chain = None
        if (
            len(refs) == 1
            and getattr(refs[0], "joins", ())
            and all(
                join.kind == "INNER" and not getattr(join.table, "joins", ())
                for join in refs[0].joins
            )
            and not any(
                getattr(join.table, "lateral", False)
                or getattr(join.table, "unnest_expr", None) is not None
                or getattr(join.table, "generate_series", None) is not None
                for join in refs[0].joins
            )
        ):
            ref = refs[0]
            bindings = [self._bind_relation(ref)] + [
                self._bind_relation(join.table) for join in ref.joins
            ]
            ons = [join.on for join in ref.joins if join.on is not None]
            explicit_chain = (bindings, ons)
            conditions = list(_conjuncts(where)) if where is not None else []
            conditions.extend(ons)
            combined_where = None
            for term in conditions:
                combined_where = term if combined_where is None else BinaryOp(
                    op="AND", left=combined_where, right=term
                )
            chosen, dp_candidates, dp_trace = self._choose_join_order(
                bindings, combined_where
            )
            if chosen is not None and chosen != list(range(len(bindings))):
                order = chosen
                where = combined_where
            else:
                explicit_chain = None
                dp_trace = []
        if explicit_chain is None:
            bindings = [self._bind_table_ref(ref) for ref in refs]
            order = list(range(len(refs)))
            dp_candidates = 0
            dp_trace = []
            if all(not getattr(ref, "joins", ()) for ref in refs):
                chosen, dp_candidates, dp_trace = self._choose_join_order(
                    bindings, where
                )
                if chosen is not None:
                    order = chosen
        reordered = order != list(range(len(bindings)))
        dp_candidates = dp_candidates if reordered else 0
        dp_trace = dp_trace if reordered else []

        # 逗号连接和纯 INNER 链都是内连接，单源谓词下推不改变结果；
        # 显式外连接/混合 JOIN 仍走 _bind_table_ref，不做这一步。
        if len(bindings) > 1 and (
            explicit_chain is not None
            or all(not getattr(ref, "joins", ()) for ref in refs)
        ):
            bindings = self._pushdown_filters(bindings, where)

        node, schema = bindings[order[0]]
        outer_lb, outer_ub = (
            self._xbound_pool_bounds(bindings, where)[:2]
            if len(bindings) >= 3
            else (0, 0)
        )
        for index in order[1:]:
            sub_node, sub_schema = bindings[index]
            merged = schema.concat(sub_schema)
            on_expr = self._cross_equalities(where, schema, sub_schema)
            on_fn = None
            hash_keys, hash_labels = ((), ())
            if on_expr is not None:
                on_fn, _ = self.compile(on_expr, merged, allow_agg=False)
                hash_keys, hash_labels = self._equi_keys(
                    on_expr, merged, len(schema)
                )
            left_est = self._node_estimate(node)
            right_est = self._node_estimate(sub_node)
            build_left = (
                bool(hash_keys)
                and choose_build_side(left_est, right_est) == "left"
            )
            node = Join(
                left=node,
                right=sub_node,
                kind="INNER",
                on=on_fn,
                columns=[OutputColumn(c.name, c.type) for c in merged.columns],
                hash_keys=hash_keys,
                hash_labels=hash_labels,
                build_left=build_left,
                algorithm=self._choose_join_algorithm(node, sub_node, hash_keys),
                join_eqs=_join_eq_pairs(on_expr),
                order_reason=(
                    "o3" if getattr(self, "_o3_selected", False) else "dp"
                ) if reordered else "",
                dp_candidates=dp_candidates,
                # 候选代价只挂在最外层连接上：它代表"整个集合的顺序选择"，
                # 内层 Join 再带一份会让 EXPLAIN 重复打印同一批候选。
                dp_trace=(
                    tuple(dp_trace)
                    if reordered and index == order[-1]
                    else ()
                ),
                estimated=_clip_join_estimate(
                    _ndv_join_estimate(
                        self.catalog,
                        left_est,
                        right_est,
                        left_schema=schema,
                        right_schema=sub_schema,
                        keys=hash_keys,
                        build_side="left" if build_left else "right",
                    ),
                    outer_lb if index == order[-1] else 0,
                    (outer_ub or None) if index == order[-1] else None,
                ),
            )
            schema = merged

        if reordered and explicit_chain is not None:
            ons = explicit_chain[1]
            if ons:
                predicates = []
                for on in ons:
                    fn, _ = self.compile(on, schema, allow_agg=False)
                    predicates.append(fn)
                funcs = tuple(predicates)
                node = Filter(
                    child=node,
                    predicate=lambda ctx: all(fn(ctx) for fn in funcs),
                    columns=node.columns,
                    estimated=self._node_estimate(node),
                )
        if reordered:
            return self._restore_output_order(node, bindings, order)
        return node, schema

    def _pushdown_filters(
        self, bindings: list[tuple[PlanNode, Schema]], where
    ) -> list[tuple[PlanNode, Schema]]:
        """把只引用单个数据源的 WHERE 合取项下推到扫描之上。"""
        if where is None:
            return bindings
        schemas = [schema for _node, schema in bindings]
        by_source: dict[int, list] = {}
        for expr in _conjuncts(where):
            refs = _expr_column_refs(expr)
            if not refs:
                continue
            source: Optional[int] = None
            for ref in refs:
                index = self._source_index(schemas, ref)
                if index is None or (source is not None and source != index):
                    source = None
                    break
                source = index
            if source is not None:
                by_source.setdefault(source, []).append(expr)
        if not by_source:
            return bindings
        result = list(bindings)
        for source, exprs in by_source.items():
            node, schema = result[source]
            if isinstance(node, Scan):
                hints = []
                for expr in exprs:
                    hint = self._like_hint(expr, schema)
                    if hint is not None:
                        hints.append(hint)
                if hints:
                    node.like_hints = tuple(hints)
            combined = exprs[0]
            for expr in exprs[1:]:
                combined = BinaryOp(op="AND", left=combined, right=expr)
            predicate, _ = self.compile(combined, schema, allow_agg=False)
            result[source] = (
                Filter(
                    child=node,
                    predicate=predicate,
                    columns=node.columns,
                    estimated=filter_estimate(
                        self._node_estimate(node),
                        self._predicate_selectivity(combined),
                    ),
                ),
                schema,
            )
        return result

    def _like_hint(self, expr, schema):
        """常量模式的正向 LIKE 合取项 → (column, pattern, escape, ci)。"""
        if not isinstance(expr, Like):
            return None
        if expr.negated or expr.similar:
            return None
        if not isinstance(expr.pattern, Literal) or not isinstance(
            expr.pattern.value, str
        ):
            return None
        escape = None
        if expr.escape is not None:
            if (
                not isinstance(expr.escape, Literal)
                or not isinstance(expr.escape.value, str)
                or len(expr.escape.value) != 1
            ):
                return None
            escape = expr.escape.value
        operand = expr.operand
        if not isinstance(operand, ColumnRef):
            return None
        name = operand.name.lower()
        qualifier = operand.table.lower() if operand.table else None
        for col in schema.columns:
            if col.name.lower() != name:
                continue
            if qualifier is not None and col.qualifier.lower() != qualifier:
                continue
            return (col.name.lower(), expr.pattern.value, escape, expr.case_insensitive)
        return None

    def _range_hints(self, expr, schema) -> list:
        """「列 vs 常量」范围/等值合取项 → [(column, op, bound), ...]。"""
        candidates: list[tuple] = []
        if isinstance(expr, Between) and not expr.negated:
            low, high = expr.low, expr.high
            if (
                isinstance(low, Literal)
                and isinstance(high, Literal)
                and isinstance(expr.operand, ColumnRef)
                and isinstance(low.value, type(high.value))
            ):
                candidates = [
                    (expr.operand, ">=", low.value),
                    (expr.operand, "<=", high.value),
                ]
        elif isinstance(expr, BinaryOp) and expr.op in (">", ">=", "<", "<=", "="):
            if isinstance(expr.left, ColumnRef) and isinstance(expr.right, Literal):
                candidates = [(expr.left, expr.op, expr.right.value)]
            elif isinstance(expr.left, Literal) and isinstance(expr.right, ColumnRef):
                flipped = {">": "<", "<": ">", ">=": "<=", "<=": ">="}
                op = flipped.get(expr.op, expr.op)
                candidates = [(expr.right, op, expr.left.value)]
        hints = []
        for operand, op, bound in candidates:
            if isinstance(bound, bool):
                continue
            column = self._resolve_zone_column(operand, schema)
            if column is None:
                continue
            kind = column.type.kind
            if isinstance(bound, (int, float)):
                if not kind.is_numeric:
                    continue
            elif isinstance(bound, str):
                if not kind.is_string:
                    continue
            else:
                continue
            hints.append((column.name.lower(), op, bound))
        return hints

    def _eq_hints(self, expr, schema) -> list[tuple[str, object]]:
        """「列 = 常量」等值合取项 → [(column, value), ...]（供相关列对剪枝）。"""
        if not isinstance(expr, BinaryOp) or expr.op != "=":
            return []
        pairs = []
        if isinstance(expr.left, ColumnRef) and isinstance(expr.right, Literal):
            pairs = [(expr.left, expr.right.value)]
        elif isinstance(expr.left, Literal) and isinstance(expr.right, ColumnRef):
            pairs = [(expr.right, expr.left.value)]
        hints: list[tuple[str, object]] = []
        for operand, bound in pairs:
            if isinstance(bound, bool):
                continue
            column = self._resolve_zone_column(operand, schema)
            if column is None:
                continue
            kind = column.type.kind
            if isinstance(bound, (int, float)):
                if not kind.is_numeric:
                    continue
            elif isinstance(bound, str):
                if not kind.is_string:
                    continue
            else:
                continue
            hints.append((column.name.lower(), bound))
        return hints

    def _or_range_hints(self, expr, schema) -> list[tuple[str, list[tuple[str, object]]]]:
        """同列 OR-of-ranges（``id > 100 OR id < 50``）→ [(column, [(op, bound), ...])]。

        析取语义：页必须被**所有**分支排除才可剪（任一分支命中就保留）。
        只有全部分支都是同列的范围/等值项才有意义（跨列 OR 无法用单列
        zone）；OR 链任意深度（左深树）都拍平。
        """
        if not isinstance(expr, BinaryOp) or expr.op != "OR":
            return []
        items: list[tuple] = []

        def collect(e) -> None:
            if isinstance(e, BinaryOp) and e.op == "OR":
                collect(e.left)
                collect(e.right)
            else:
                items.extend(self._range_hints(e, schema))

        collect(expr)
        if len(items) < 2:
            return []
        cols = {hint[0] for hint in items}
        if len(cols) != 1:
            return []
        column = items[0][0]
        return [(column, [(op, bound) for _c, op, bound in items])]

    def _in_hints(self, expr, schema) -> list[tuple[str, tuple]]:
        """「列 IN (常量列表)」→ [(column, (v1, v2, ...))]（IN 是析取：页 zone
        不含任何一个值才可剪，与单列合取项「任一不满足即剪」方向相反）。"""
        if not isinstance(expr, InList) or expr.negated:
            return []
        if not isinstance(expr.operand, ColumnRef):
            return []
        if not expr.items or not all(isinstance(it, Literal) for it in expr.items):
            return []
        column = self._resolve_zone_column(expr.operand, schema)
        if column is None:
            return []
        kind = column.type.kind
        values = []
        for it in expr.items[:64]:
            bound = it.value
            if isinstance(bound, bool):
                continue
            if isinstance(bound, (int, float)):
                if not kind.is_numeric:
                    return []
            elif isinstance(bound, str):
                if not kind.is_string:
                    return []
            else:
                continue
            values.append(bound)
        if not values:
            return []
        return [(column.name.lower(), tuple(values))]

    def _is_null_hints(self, expr, schema) -> list[str]:
        """「列 IS NULL」→ [column]：页被证明该列无 NULL 才可剪
        （NULL 不进 zone 但会留痕，只有「有 zone 且没见过 NULL」的页可剪）。"""
        if not isinstance(expr, IsNull) or expr.negated:
            return []
        if not isinstance(expr.operand, ColumnRef):
            return []
        column = self._resolve_zone_column(expr.operand, schema)
        if column is None:
            return []
        return [column.name.lower()]

    def _resolve_zone_column(self, operand, schema):
        if not isinstance(operand, ColumnRef):
            return None
        name = operand.name.lower()
        qualifier = operand.table.lower() if operand.table else None
        for col in schema.columns:
            if col.name.lower() != name:
                continue
            if qualifier is not None and col.qualifier.lower() != qualifier:
                continue
            return col
        return None

    def _source_for(
        self,
        name: str,
        alias: Optional[str],
        as_of_lsn: Optional[int] = None,
    ) -> tuple[PlanNode, Schema, list[OutputColumn]]:
        """解析 ``FROM`` 里的一个数据源：优先查 CTE，再查目录表。"""
        if as_of_lsn is not None and self.view_stack:
            raise NotSupportedError(
                "视图定义里不能使用 AS OF SYSTEM TIME",
                detail="历史目标点必须由最终查询给出，不能藏进视图",
                hint="把 AS OF 写在最外层 SELECT 的基表上",
            )
        if as_of_lsn is not None and (
            name.lower() in self.ctes or self.catalog.has_view(name)
        ):
            raise NotSupportedError(
                "AS OF SYSTEM TIME 只能直接作用于基表",
                detail=f"{name!r} 是 CTE 或视图，历史语义无法沿定义传递",
                hint="先把视图展开为基表查询，或去掉 AS OF 做当前读",
            )
        entry = self.ctes.get(name.lower())
        if entry is not None:
            child, cols = entry
            effective = (alias or name).lower()
            node = CteScan(
                child=child,
                columns=list(cols),
                estimated=child.estimated or unknown_estimate(),
            )
            schema = Schema(
                [SchemaColumn(effective, col.name, col.type) for col in cols]
            )
            return node, schema, list(cols)

        view_key = name.lower()
        if self.catalog.has_view(name):
            if view_key in self.view_stack:
                raise BinderError(
                    f"视图 {name!r} 存在循环引用",
                    hint="视图定义不能直接或间接引用自身",
                )
            tokens = self.catalog.get_view(name)
            view_query = Parser(
                [Token(kind, value, 0, 0) for kind, value in tokens]
                + [Token("eof", "", 0, 0)]
            ).parse_view_expression()
            view_binder = Binder(self.catalog, self.params, clock=self.clock)
            view_binder.subquery_runner = self.subquery_runner
            view_binder.view_stack = self.view_stack | {view_key}
            self.source_dependencies.add(view_key)
            if isinstance(view_query, Query):
                child, cols = view_binder.bind_query(view_query)
            else:
                child, cols = view_binder.bind_select(view_query)
            self.source_dependencies.update(view_binder.source_dependencies)
            aliases = self.catalog.get_view_columns(name)
            if aliases:
                if len(aliases) != len(cols):
                    raise BinderError(
                        f"视图 {name!r} 的列清单有 {len(aliases)} 列，"
                        f"但查询输出 {len(cols)} 列",
                        hint="视图列名数量必须与查询输出的列数一致",
                    )
                normalized = [alias.lower() for alias in aliases]
                if len(set(normalized)) != len(normalized):
                    raise BinderError(
                        f"视图 {name!r} 的列名重复",
                        hint="视图列名必须唯一",
                    )
                cols = [
                    OutputColumn(alias, col.type)
                    for alias, col in zip(normalized, cols)
                ]
            effective = (alias or name).lower()
            node = CteScan(
                child=child,
                columns=list(cols),
                estimated=child.estimated or unknown_estimate(),
            )
            schema = Schema(
                [SchemaColumn(effective, col.name, col.type) for col in cols]
            )
            return node, schema, list(cols)

        table = self.catalog.get_table(name)
        self.source_dependencies.add(table.name)
        if as_of_lsn is not None:
            self.as_of_targets.add(int(as_of_lsn))
            if self.history is None:
                raise NotSupportedError(
                    "当前执行器没有接入历史读窗口",
                    detail="AS OF 需要 checkpoint / VACUUM / DDL 水位",
                    hint="通过 Database 打开数据库后再使用 AS OF",
                )
            floor = self.history.floor_lsn
            if as_of_lsn < floor:
                raise BinderError(
                    "AS OF 目标早于可用的历史窗口",
                    detail=(
                        f"目标 LSN={as_of_lsn}，历史下界 LSN={floor}；"
                        "checkpoint/VACUUM/DDL 之后更早的版本不再保证可读"
                    ),
                    hint="用 SHOW HISTORY WINDOW 查看下界，换一个不早于下界的目标点",
                )
        effective = (alias or table.name).lower()
        columns = [OutputColumn(col.name, col.type) for col in table.columns]
        node = Scan(
            columns=columns,
            table=table.name,
            alias=effective,
            as_of_lsn=as_of_lsn,
            estimated=scan_estimate(
                table.row_count_hint,
                reason=(
                    (
                        "顺序扫描基表；有索引，但当前 WHERE 没有可用的单列等值/范围条件"
                        if table.indexes
                        else "顺序扫描基表；表没有索引"
                    )
                    + ("，行数来自 ANALYZE" if table.stats_rows >= 0 else "")
                ),
            ),
        )
        schema = Schema(
            [
                SchemaColumn(
                    effective, col.name, col.type, source_table=table.name
                )
                for col in table.columns
            ]
        )
        return node, schema, columns

    def _bind_relation(self, ref) -> tuple[PlanNode, Schema]:
        """绑定一个 FROM 数据源；派生表复用 CteScan 执行其子计划。"""
        if getattr(ref, "unnest_expr", None) is not None:
            return self._bind_standalone_unnest(ref)
        if getattr(ref, "generate_series", None) is not None:
            return self._bind_standalone_generate_series(ref)
        if getattr(ref, "pivot", None) is not None:
            return self._bind_relation(self._rewrite_pivot(ref))
        if getattr(ref, "unpivot", None) is not None:
            return self._bind_relation(self._rewrite_unpivot(ref))
        as_of_lsn = self._resolve_as_of(ref)
        if ref.query is not None:
            if as_of_lsn is not None:
                raise NotSupportedError(
                    "AS OF SYSTEM TIME 只能直接作用于基表",
                    detail="派生表是一段子查询，历史目标点必须写进它内部的基表",
                    hint="把 AS OF 移到派生表内部的 FROM 基表上",
                )
            node, schema = self._bind_derived(ref)
        elif getattr(ref, "csv_path", None) is not None:
            if as_of_lsn is not None:
                raise NotSupportedError(
                    "AS OF SYSTEM TIME 只能直接作用于基表",
                    detail="read_csv 是外部文件数据源，没有版本历史",
                    hint="把 AS OF 移到查询内的基表上",
                )
            cols, rows = load_csv(ref.csv_path)
            effective = (ref.alias or ref.name).lower()
            schema = Schema(
                [SchemaColumn(effective, name, typ) for name, typ in cols]
            )
            node = Values(
                rows=rows,
                columns=[OutputColumn(name, typ) for name, typ in cols],
            )
        else:
            node, schema, _cols = self._source_for(
                ref.name, ref.alias, as_of_lsn
            )
        node = self._apply_valid_time(ref, node, schema)
        # 目标时刻只是给人看的诊断信息，挂在计划节点上供 EXPLAIN 展示；
        # 执行用的是已经解析好的 LSN，二者不会分叉。
        if getattr(ref, "as_of_time", None) is not None and not isinstance(
            node, Filter
        ):
            node.as_of_time = str(ref.as_of_time)
        return self._apply_column_aliases(ref, node, schema)

    def _rewrite_pivot(self, ref) -> TableRef:
        spec = ref.pivot
        src = replace(ref, pivot=None, unpivot=None, alias="__pv")
        _node, src_schema = self._bind_relation(src)
        for_col = spec.for_column.lower()
        if for_col not in {c.name for c in src_schema.columns}:
            raise BinderError(f"PIVOT 的 FOR 列 '{spec.for_column}' 不存在")
        agg_cols: set[str] = set()
        for agg in spec.aggregates:
            refs = _expr_column_refs(agg)
            if refs is None:
                raise NotSupportedError("PIVOT 聚合里不支持子查询")
            agg_cols.update(r.name.lower() for r in refs if r.name != "*")
        group_cols = [
            c.name for c in src_schema.columns
            if c.name != for_col and c.name not in agg_cols
        ]
        items = [
            SelectItem(ColumnRef(None, name), None) for name in group_cols
        ]
        for val, alias in spec.values:
            val_name = alias or render_expr(val)
            for agg in spec.aggregates:
                name = val_name if len(spec.aggregates) == 1 else f"{agg.name}_{val_name}"
                cond = BinaryOp("=", ColumnRef(None, for_col), val)
                args = tuple(
                    CaseWhen(None, ((cond, Literal(1) if isinstance(arg, Star) else arg),), None)
                    for arg in agg.args
                )
                wrapped = FunctionCall(
                    agg.name, args, distinct=agg.distinct, filter=agg.filter
                )
                items.append(SelectItem(wrapped, name))
        select = Select(items=items, from_=[src], group_by_all=True)
        return TableRef(name="", query=select)

    def _rewrite_unpivot(self, ref) -> TableRef:
        spec = ref.unpivot
        src = replace(ref, pivot=None, unpivot=None, alias="__upv")
        _node, src_schema = self._bind_relation(src)
        unpivot_names: set[str] = set()
        for col_expr in spec.columns:
            if not isinstance(col_expr, ColumnRef):
                raise NotSupportedError("UNPIVOT IN 列表只支持列名")
            unpivot_names.add(col_expr.name.lower())
        keep = [
            c.name for c in src_schema.columns if c.name not in unpivot_names
        ]
        branches: list[Select] = []
        for col_expr in spec.columns:
            assert isinstance(col_expr, ColumnRef)
            items = [SelectItem(ColumnRef(None, name), None) for name in keep]
            items.append(SelectItem(Literal(col_expr.name.lower()), spec.name_column))
            items.append(SelectItem(col_expr, spec.value_column))
            # DuckDB UNPIVOT 默认丢弃被展开列为 NULL 的行（KEEP NULL VALUES 才保留）。
            branches.append(
                Select(
                    items=items,
                    from_=[src],
                    where=IsNull(col_expr, negated=True),
                )
            )
        n = len(branches) - 1
        compound = CompoundSelect(
            parts=branches,
            all_flags=[True] * n,
            ops=["UNION"] * n,
            by_name=[False] * n,
        )
        return TableRef(name="", query=compound)

    def _resolve_as_of(self, ref) -> Optional[int]:
        """把 ``AS OF`` 的两种写法统一成 LSN；时间字面量在这里解析。

        解析放在绑定阶段而不是执行阶段，是为了让同一查询的多表 JOIN 都拿
        到同一个 LSN：两次独立解析可能跨过一个新提交，拼出“半新半旧”的行。
        """
        as_of_lsn = getattr(ref, "as_of_lsn", None)
        as_of_time = getattr(ref, "as_of_time", None)
        if as_of_lsn is not None and as_of_time is not None:
            raise BinderError(
                "同一个数据源不能同时给出 AS OF 的 LSN 与时间",
                hint="只保留一个目标点：LSN n 或 '时间' 字面量",
            )
        if as_of_time is None:
            return as_of_lsn
        if self.clock is None:
            raise NotSupportedError(
                "当前执行器没有接入提交账本，无法按时间回溯",
                detail="AS OF SYSTEM TIME '<时间>' 需要提交账本里的提交时刻",
                hint="改用 AS OF SYSTEM TIME LSN n，或用 Database 打开的连接执行",
            )
        return int(self.clock(as_of_time))

    def _apply_column_aliases(
        self, ref, node: PlanNode, schema: Schema
    ) -> tuple[PlanNode, Schema]:
        aliases = ref.column_aliases
        if not aliases:
            return node, schema
        if len(aliases) != len(schema):
            raise BinderError(
                f"数据源 {ref.effective_name!r} 的列别名数量不匹配",
                detail=f"提供了 {len(aliases)} 个别名，源有 {len(schema)} 列",
                hint="列别名列表必须覆盖数据源的全部输出列",
            )
        normalized = [alias.lower() for alias in aliases]
        if len(set(normalized)) != len(normalized):
            raise BinderError(
                f"数据源 {ref.effective_name!r} 的列别名重复"
            )
        columns = [
            SchemaColumn(
                col.qualifier,
                alias,
                col.type,
                source_table=col.source_table,
            )
            for col, alias in zip(schema.columns, normalized)
        ]
        node.columns = [
            OutputColumn(alias, col.type)
            for alias, col in zip(normalized, schema.columns)
        ]
        return node, Schema(columns)

    def _bind_derived(self, ref) -> tuple[PlanNode, Schema]:
        # 非 LATERAL 派生表：只能看到外层查询的 schema，不能引用同一
        # FROM 里的兄弟数据源；这与 PostgreSQL 的默认语义一致。
        outer_schemas = list(self.outer_schemas)
        if getattr(ref, "lateral", False) and self._lateral_outer_schema is not None:
            outer_schemas = [self._lateral_outer_schema] + outer_schemas
        binder = Binder(
            self.catalog,
            self.params,
            outer_schemas=outer_schemas,
            history=self.history,
            as_of_targets=self.as_of_targets,
            clock=self.clock,
        )
        binder.subquery_runner = self.subquery_runner
        binder.ctes = dict(self.ctes)
        binder.view_stack = self.view_stack
        if isinstance(ref.query, Query):
            plan, cols = binder.bind_query(ref.query)
        else:
            plan, cols = binder.bind_select(ref.query)
        self.source_dependencies.update(binder.source_dependencies)
        self.column_dependencies.update(binder.column_dependencies)
        effective = (ref.alias or ref.name or "").lower()
        schema = Schema(
            [
                SchemaColumn(effective, col.name, col.type)
                for col in cols
            ]
        )
        node = CteScan(
            child=plan,
            columns=list(cols),
            estimated=plan.estimated or unknown_estimate(confidence="derived"),
            no_materialize=getattr(ref, "lateral", False),
        )
        return node, schema

    def _bind_lateral(self, node: PlanNode, schema: Schema, ref) -> tuple[PlanNode, Schema]:
        """``FROM t, LATERAL (SELECT ...) u``：逐 t 行重算派生表。"""
        prev = getattr(self, "_lateral_outer_schema", None)
        self._lateral_outer_schema = schema
        try:
            right_node, right_schema = self._bind_derived(ref)
        finally:
            self._lateral_outer_schema = prev
        merged = schema.concat(right_schema)
        lateral_node = LateralJoin(
            left=node,
            right=right_node,
            kind="INNER",
            columns=[OutputColumn(c.name, c.type) for c in merged.columns],
            estimated=join_estimate(self._node_estimate(node), self._node_estimate(right_node)),
        )
        return lateral_node, merged

    def _bind_standalone_unnest(self, ref) -> tuple[PlanNode, Schema]:
        """``FROM UNNEST([1,2,3]) AS u(x)``：单个空行作为 child 展开。"""
        fn, _ = self.compile(ref.unnest_expr, Schema([]), allow_agg=False)
        effective = (ref.alias or "unnest").lower()
        col_name = (
            (ref.column_aliases or [ref.alias or "unnest"])[0].lower()
        )
        col_type = self._unnest_element_type(ref.unnest_expr, Schema([]))
        columns = [OutputColumn(col_name, col_type)]
        schema_cols = [SchemaColumn(effective, col_name, col_type)]
        if ref.ordinality:
            ord_name = (
                ref.column_aliases[1].lower()
                if ref.column_aliases and len(ref.column_aliases) > 1
                else "ordinality"
            )
            columns.append(OutputColumn(ord_name, _INT_TYPE))
            schema_cols.append(SchemaColumn(effective, ord_name, _INT_TYPE))
        child = Values(rows=[()], columns=[], estimated=unknown_estimate())
        node = UnnestSource(
            child=child,
            expr_fn=fn,
            columns=columns,
            ordinality=ref.ordinality,
            estimated=unknown_estimate(),
        )
        return node, Schema(schema_cols)

    def _bind_correlated_unnest(
        self, child: PlanNode, schema: Schema, ref
    ) -> tuple[PlanNode, Schema]:
        """``FROM t, UNNEST([t.a, t.b]) AS u(x)``：按已累积左表 schema 编译并逐行展开。"""
        fn, _ = self.compile(ref.unnest_expr, schema, allow_agg=False)
        effective = (ref.alias or "unnest").lower()
        col_name = (
            (ref.column_aliases or [ref.alias or "unnest"])[0].lower()
        )
        col_type = self._unnest_element_type(ref.unnest_expr, schema)
        columns = [OutputColumn(c.name, c.type) for c in schema.columns] + [
            OutputColumn(col_name, col_type)
        ]
        schema_cols = [SchemaColumn(effective, col_name, col_type)]
        if ref.ordinality:
            ord_name = (
                ref.column_aliases[1].lower()
                if ref.column_aliases and len(ref.column_aliases) > 1
                else "ordinality"
            )
            columns.append(OutputColumn(ord_name, _INT_TYPE))
            schema_cols.append(SchemaColumn(effective, ord_name, _INT_TYPE))
        node = UnnestSource(
            child=child,
            expr_fn=fn,
            columns=columns,
            ordinality=ref.ordinality,
            estimated=self._node_estimate(child),
        )
        return node, schema.concat(Schema(schema_cols))

    def _unnest_element_type(self, expr, schema) -> TypeSpec:
        """从 UNNEST 的列表参数推断单列输出类型，避免数值列被当成 TEXT。"""
        items = None
        if isinstance(expr, ListLiteral):
            items = expr.items
        elif isinstance(expr, FunctionCall) and expr.name.lower() in (
            "list_value",
            "array_value",
        ):
            items = expr.args
        if not items:
            return TypeSpec(DataType.TEXT)
        return _combine_types(
            [self.compile(item, schema, allow_agg=False)[1] for item in items]
        )

    def _series_names(self, ref) -> tuple[str, str, str]:
        effective = (ref.alias or getattr(ref, "series_kind", "generate_series")).lower()
        cols = ref.column_aliases or []
        default_col = (
            "range" if getattr(ref, "series_kind", None) == "range" else effective
        )
        col_name = cols[0].lower() if cols else default_col
        ord_name = cols[1].lower() if len(cols) > 1 else "ordinality"
        return effective, col_name, ord_name

    def _bind_standalone_generate_series(
        self, ref, schema: Optional[Schema] = None
    ) -> tuple[PlanNode, Schema]:
        """``FROM GENERATE_SERIES(a, b[, s])``：单个空行作为 child 展开。"""
        start, end, step = ref.generate_series
        if schema is not None:
            # 侧向 JOIN：左行由 LateralJoin 放进 _CURRENT_OUTER，编译成外层引用。
            prev_outer = self.outer_schemas
            self.outer_schemas = [schema] + list(prev_outer)
            try:
                start_fn = (
                    (lambda ctx: 0)
                    if start is None
                    else self.compile(start, Schema([]), allow_agg=False)[0]
                )
                end_fn, _ = self.compile(end, Schema([]), allow_agg=False)
                step_fn, _ = (
                    self.compile(step, Schema([]), allow_agg=False)
                    if step
                    else (None, None)
                )
            finally:
                self.outer_schemas = prev_outer
        else:
            start_fn = (
                (lambda ctx: 0)
                if start is None
                else self.compile(start, Schema([]), allow_agg=False)[0]
            )
            end_fn, _ = self.compile(end, Schema([]), allow_agg=False)
            step_fn, _ = (
                self.compile(step, Schema([]), allow_agg=False) if step else (None, None)
            )
        effective, col_name, ord_name = self._series_names(ref)
        out_cols = [OutputColumn(col_name, _INT_TYPE)]
        schema_cols = [SchemaColumn(effective, col_name, _INT_TYPE)]
        if ref.ordinality:
            out_cols.append(OutputColumn(ord_name, _INT_TYPE))
            schema_cols.append(SchemaColumn(effective, ord_name, _INT_TYPE))
        child = Values(rows=[()], columns=[], estimated=unknown_estimate())
        node = GenerateSeries(
            child=child,
            start_fn=start_fn,
            end_fn=end_fn,
            step_fn=step_fn,
            columns=out_cols,
            ordinality=ref.ordinality,
            exclusive_end=getattr(ref, "series_kind", None) == "range",
            estimated=unknown_estimate(),
        )
        return node, Schema(schema_cols)

    def _bind_correlated_generate_series(
        self, child: PlanNode, schema: Schema, ref
    ) -> tuple[PlanNode, Schema]:
        """``FROM t, GENERATE_SERIES(1, t.id)``：按已累积左表 schema 逐行展开。"""
        start, end, step = ref.generate_series
        start_fn = (
            (lambda ctx: 0)
            if start is None
            else self.compile(start, schema, allow_agg=False)[0]
        )
        end_fn, _ = self.compile(end, schema, allow_agg=False)
        step_fn, _ = (
            self.compile(step, schema, allow_agg=False) if step else (None, None)
        )
        effective, col_name, ord_name = self._series_names(ref)
        extra_cols = [OutputColumn(col_name, _INT_TYPE)]
        extra_schema = [SchemaColumn(effective, col_name, _INT_TYPE)]
        if ref.ordinality:
            extra_cols.append(OutputColumn(ord_name, _INT_TYPE))
            extra_schema.append(SchemaColumn(effective, ord_name, _INT_TYPE))
        columns = [OutputColumn(c.name, c.type) for c in schema.columns] + [
            *extra_cols
        ]
        node = GenerateSeries(
            child=child,
            start_fn=start_fn,
            end_fn=end_fn,
            step_fn=step_fn,
            columns=columns,
            ordinality=ref.ordinality,
            exclusive_end=getattr(ref, "series_kind", None) == "range",
            estimated=self._node_estimate(child),
        )
        return node, schema.concat(Schema(extra_schema))

    def _bind_table_ref(self, ref) -> tuple[PlanNode, Schema]:
        node, schema = self._bind_relation(ref)

        for join in ref.joins:
            if getattr(join.table, "generate_series", None) is not None:
                right_node, right_schema = self._bind_standalone_generate_series(
                    join.table, schema
                )
                merged = schema.concat(right_schema)
                on_fn = None
                if join.on is not None:
                    on_fn, _ = self.compile(join.on, merged, allow_agg=False)
                node = LateralJoin(
                    left=node,
                    right=right_node,
                    kind=join.kind,
                    on=on_fn,
                    columns=[OutputColumn(c.name, c.type) for c in merged.columns],
                    estimated=join_estimate(
                        self._node_estimate(node), self._node_estimate(right_node)
                    ),
                )
                schema = merged
                continue
            if getattr(join.table, "unnest_expr", None) is not None:
                node, schema = self._bind_correlated_unnest(node, schema, join.table)
                continue
            if getattr(join.table, "lateral", False):
                prev = getattr(self, "_lateral_outer_schema", None)
                self._lateral_outer_schema = schema
                try:
                    right_node, right_schema = self._bind_derived(join.table)
                finally:
                    self._lateral_outer_schema = prev
                merged = schema.concat(right_schema)
                on_fn = None
                if join.on is not None:
                    on_fn, _ = self.compile(join.on, merged, allow_agg=False)
                node = LateralJoin(
                    left=node,
                    right=right_node,
                    kind=join.kind,
                    on=on_fn,
                    columns=[OutputColumn(c.name, c.type) for c in merged.columns],
                    estimated=join_estimate(
                        self._node_estimate(node), self._node_estimate(right_node)
                    ),
                )
                schema = merged
                continue
            right_node, right_schema = self._bind_relation(join.table)
            merged = schema.concat(right_schema)
            merged_on = merged
            on_ast = join.on
            if join.kind in ("ASOF", "ASOF LEFT"):
                def _flatten_and(e):
                    if isinstance(e, BinaryOp) and e.op == "AND":
                        return _flatten_and(e.left) + _flatten_and(e.right)
                    return [e]

                ineq = None
                eqs = []
                for cond in _flatten_and(on_ast) if on_ast is not None else []:
                    if isinstance(cond, BinaryOp) and cond.op in (">=", "<=", ">", "<"):
                        if ineq is not None:
                            raise BinderError("ASOF JOIN 的 ON 只能包含一个不等式条件")
                        ineq = cond
                    else:
                        eqs.append(cond)
                if ineq is None:
                    raise BinderError("ASOF JOIN 的 ON 必须包含 >= / <= / > / < 条件")
                left_fn, _ = self.compile(ineq.left, merged, allow_agg=False)
                right_fn, _ = self.compile(ineq.right, merged, allow_agg=False)
                eq_fns = tuple(
                    self.compile(e, merged, allow_agg=False)[0] for e in eqs
                )
                node = AsofJoin(
                    left=node,
                    right=right_node,
                    kind=join.kind,
                    left_key_fn=left_fn,
                    right_key_fn=right_fn,
                    cmp_op=ineq.op,
                    eq_fns=eq_fns,
                    columns=[OutputColumn(c.name, c.type) for c in merged.columns],
                    estimated=join_estimate(
                        self._node_estimate(node), self._node_estimate(right_node)
                    ),
                )
                schema = merged
                continue
            coalesce_cols: list[tuple[int, int, str]] = []
            if join.using_cols is not None or join.natural:
                left_names = {c.name: i for i, c in enumerate(schema.columns)}
                right_names = {c.name: i for i, c in enumerate(right_schema.columns)}
                if join.natural:
                    join_cols = [n for n in left_names if n in right_names]
                else:
                    join_cols = []
                    for raw in join.using_cols or ():
                        n = raw.lower()
                        if n not in left_names or n not in right_names:
                            raise BinderError(f"USING 列 '{raw}' 在两侧都存在才能连接")
                        if n not in join_cols:
                            join_cols.append(n)
                conds = []
                for n in join_cols:
                    li, ri = left_names[n], right_names[n]
                    lq, rq = schema.columns[li].qualifier, right_schema.columns[ri].qualifier
                    conds.append(
                        BinaryOp("=", ColumnRef(lq or None, n), ColumnRef(rq or None, n))
                    )
                    coalesce_cols.append(
                        (li, len(schema.columns) + ri, merged.columns[li].type)
                    )
                # 串联 USING 时左表未限定名指向其 COALESCE 列；右表连接列
                # 在编译 ON 时不能与之歧义，但限定名 l2.id 仍需可解析。
                merged_on = Schema(
                    merged.columns,
                    hidden_unqualified=merged.hidden_unqualified
                    | frozenset(
                        len(schema.columns) + right_names[n] for n in join_cols
                    ),
                    star_order=merged.star_order,
                )
                if conds:
                    on_ast = conds[0]
                    for cond in conds[1:]:
                        on_ast = BinaryOp("AND", on_ast, cond)
            on_fn = None
            if on_ast is not None:
                on_fn, _ = self.compile(on_ast, merged_on if coalesce_cols else merged, allow_agg=False)
            if join.kind in ("SEMI", "ANTI"):
                # SEMI/ANTI 只输出左表列，ON/USING 仍可引用两侧列。
                coalesce_cols = []
                merged = schema
            hash_keys, hash_labels = ((), ())
            if join.kind in ("INNER", "LEFT"):
                hash_keys, hash_labels = self._equi_keys(
                    on_ast, merged_on if coalesce_cols else merged, len(schema)
                )
            join_eqs = _join_eq_pairs(on_ast)
            left_est = self._node_estimate(node)
            right_est = self._node_estimate(right_node)
            build_left = (
                join.kind == "INNER"
                and bool(hash_keys)
                and choose_build_side(left_est, right_est) == "left"
            )
            node = Join(
                left=node,
                right=right_node,
                kind=join.kind,
                on=on_fn,
                columns=[OutputColumn(c.name, c.type) for c in merged.columns],
                hash_keys=hash_keys,
                hash_labels=hash_labels,
                build_left=build_left,
                algorithm=self._choose_join_algorithm(node, right_node, hash_keys),
                join_eqs=join_eqs,
                estimated=_ndv_join_estimate(
                    self.catalog,
                    left_est,
                    right_est,
                    left_schema=schema,
                    right_schema=right_schema,
                    keys=hash_keys,
                    build_side="left" if build_left else "right",
                ),
            )
            if coalesce_cols:
                exprs: list[Callable[[EvalContext], Any]] = [
                    (lambda ctx, i=i: ctx.row[i]) for i in range(len(merged.columns))
                ]
                proj_cols = list(merged.columns)
                coalesce_at: dict[int, int] = {}
                skip = {ri for _, ri, _ in coalesce_cols}
                base_star = list(
                    merged.star_order
                    if merged.star_order is not None
                    else range(len(merged.columns))
                )
                hidden = set()
                for li, ri, typ in coalesce_cols:
                    ci = len(proj_cols)
                    proj_cols.append(SchemaColumn("", merged.columns[li].name, typ))
                    exprs.append(
                        lambda ctx, li=li, ri=ri: (
                            ctx.row[ri] if ctx.row[li] is None else ctx.row[li]
                        )
                    )
                    coalesce_at[li] = ci
                    hidden.add(li)
                    hidden.add(ri)
                star_order = tuple(
                    coalesce_at.get(i, i) for i in base_star if i not in skip
                )
                node = Project(
                    child=node,
                    exprs=exprs,
                    columns=[OutputColumn(c.name, c.type) for c in proj_cols],
                    estimated=self._node_estimate(node),
                )
                schema = Schema(
                    proj_cols,
                    hidden_unqualified=merged.hidden_unqualified | frozenset(hidden),
                    star_order=star_order,
                )
            else:
                schema = merged
        return node, schema

    def _bind_aggregate(
        self, child: PlanNode, schema: Schema, select, having_expr=None
    ) -> tuple[PlanNode, Schema, tuple[dict[int, str], dict[str, str]]]:
        group_fns: list[Callable[[EvalContext], Any]] = []
        group_cols: list[SchemaColumn] = []
        group_labels: list[str] = []
        #: 分组键的源列名（小写）；表达式分组记空串，供顺序能力推导使用。
        group_src: list[str] = []
        # 分组的列 -> 聚合输出行里的物理下标；表达式 -> 合成列名。
        # SELECT/HAVING/ORDER BY 里的同形表达式会被改写成对合成列的引用。
        column_group: dict[int, str] = {}
        expr_group: dict[str, str] = {}
        # SQL 标准的 GROUP BY 列序号指向 SELECT 输出项（从 1 开始）。
        group_exprs: list[Expr] = []
        # DuckDB / PostgreSQL 允许 GROUP BY 引用 SELECT 输出别名。
        select_aliases = {
            item.alias.lower(): item.expr
            for item in select.items
            if item.alias
        }

        def _resolve_ordinal_alias(gexpr: Expr) -> Expr:
            if (
                isinstance(gexpr, Literal)
                and isinstance(gexpr.value, int)
                and not isinstance(gexpr.value, bool)
            ):
                ordinal = gexpr.value
                if not 1 <= ordinal <= len(select.items):
                    raise NotSupportedError(
                        f"GROUP BY 列序号 {ordinal} 超出输出列范围 1..{len(select.items)}",
                        hint="列序号从 1 开始，且不能超过 SELECT 输出列数",
                    )
                return select.items[ordinal - 1].expr
            if (
                isinstance(gexpr, ColumnRef)
                and gexpr.table is None
                and gexpr.name.lower() in select_aliases
            ):
                return select_aliases[gexpr.name.lower()]
            return gexpr

        # GROUPING SETS / ROLLUP / CUBE 展开成若干个分组集，每个集合里的表达式
        # 按 render 去重后成为规范 group_exprs；行数与集合成员由 executor 按
        # 下标合成，GROUPING() 位掩码随行输出在 $grouping 列。
        from itertools import combinations

        def _expand(elements) -> list[list[Expr]]:
            sets: list[list[Expr]] = [[]]
            for el in elements:
                if isinstance(el, GroupingElement):
                    if el.kind == "sets":
                        choices = [list(s) for s in el.items]
                    elif el.kind == "rollup":
                        exprs = [s[0] for s in el.items]
                        choices = [exprs[:k] for k in range(len(exprs), -1, -1)]
                    else:  # cube
                        exprs = [s[0] for s in el.items]
                        choices = [
                            list(c)
                            for k in range(len(exprs), -1, -1)
                            for c in combinations(exprs, k)
                        ]
                    sets = [base + ch for base in sets for ch in choices]
                else:
                    sets = [base + [el] for base in sets]
            return sets

        canonical: dict[str, int] = {}
        set_indices: list[tuple[int, ...]] = []
        group_elements = select.group_by
        if select.group_by_all:
            group_elements = []
            for item in select.items:
                if isinstance(item.expr, Star):
                    indices = (
                        schema.star_order
                        if schema.star_order is not None
                        else range(len(schema.columns))
                    )
                    for index in indices:
                        group_elements.append(ColumnRef(None, schema.columns[index].name))
                elif not _contains_aggregate(item.expr) and _expr_column_refs(item.expr):
                    group_elements.append(item.expr)
        for group_set in _expand(group_elements):
            idx: list[int] = []
            for gexpr in group_set:
                gexpr = _resolve_ordinal_alias(gexpr)
                key = render_expr(gexpr).lower()
                if key not in canonical:
                    canonical[key] = len(group_exprs)
                    group_exprs.append(gexpr)
                idx.append(canonical[key])
            set_indices.append(tuple(idx))
        grouping_sets = (
            None
            if len(set_indices) == 1 and len(set_indices[0]) == len(group_exprs)
            else tuple(set_indices)
        )
        for i, gexpr in enumerate(group_exprs):
            synthetic = f"$g{i}"
            if isinstance(gexpr, ColumnRef):
                index = schema.resolve(gexpr.table, gexpr.name)
                col = schema.columns[index]
                group_cols.append(SchemaColumn(None, synthetic, col.type))
                group_fns.append(lambda ctx, i=index: ctx.row[i])
                group_labels.append(col.name)
                group_src.append(col.name.lower())
                column_group[index] = synthetic
                expr_group.setdefault(col.name.lower(), synthetic)
                expr_group.setdefault(render_expr(gexpr).lower(), synthetic)
                continue
            with self._windows_disallowed():
                fn, spec = self.compile(gexpr, schema, allow_agg=False)
            group_cols.append(SchemaColumn(None, synthetic, spec))
            group_fns.append(fn)
            group_labels.append(render_expr(gexpr))
            group_src.append("")
            expr_group[render_expr(gexpr).lower()] = synthetic

        # 第一遍：用原 schema 编译，触发聚合函数注册（结果丢弃）。
        # ORDER BY 里如果是 SELECT 的输出别名，在这里解析会失败（输入 schema
        # 里没有这一列），留给输出层处理即可。
        expr_grouping = expr_group if grouping_sets is not None else {}
        self._group_indicator = expr_grouping
        self._grouping_count = len(group_exprs)
        aliases = {item.alias.lower() for item in select.items if item.alias}
        suppress_prev = self._suppress_window_passes
        self._suppress_window_passes = True
        try:
            for item in select.items:
                if not isinstance(item.expr, Star):
                    self.compile(
                        self._rewrite_grouping_calls(
                            item.expr, schema, column_group, expr_group, expr_grouping
                        ),
                        schema,
                        allow_agg=True,
                    )
            if having_expr is not None:
                self.compile(
                    self._rewrite_grouping_calls(
                        having_expr, schema, column_group, expr_group, expr_grouping
                    ),
                    schema,
                    allow_agg=True,
                )
            for item in select.order_by:
                expr = item.expr
                if (
                    isinstance(expr, ColumnRef)
                    and expr.table is None
                    and expr.name.lower() in aliases
                ):
                    continue
                self.compile(
                    self._rewrite_grouping_calls(
                        expr, schema, column_group, expr_group, expr_grouping
                    ),
                    schema,
                    allow_agg=True,
                )
        finally:
            self._suppress_window_passes = suppress_prev

        extra_cols = (
            [SchemaColumn(None, "$grouping", TypeSpec(DataType.INT))]
            if grouping_sets is not None
            else []
        )
        agg_schema = Schema(
            group_cols
            + extra_cols
            + [
                SchemaColumn("$agg", f"$agg{i}", spec.result_type)
                for i, spec in enumerate(self.agg_specs)
            ]
        )
        self._agg_base = len(group_cols) + len(extra_cols)
        agg_node = Aggregate(
            child=child,
            group_exprs=group_fns,
            group_labels=group_labels,
            group_columns=tuple(group_src),
            grouping_sets=grouping_sets,
            aggs=list(self.agg_specs),
            columns=[OutputColumn(c.name, c.type) for c in group_cols]
            + [OutputColumn(c.name, c.type) for c in extra_cols]
            + [OutputColumn(f"$agg{i}", s.result_type) for i, s in enumerate(self.agg_specs)],
            estimated=aggregate_estimate(
                self._node_estimate(child), groups=len(group_cols)
            ),
        )
        # 分组集产出多个每组独立聚合，不再保持「组序=子节点行序」的顺序能力。
        if grouping_sets is not None:
            agg_node.group_columns = ()
        return agg_node, agg_schema, (column_group, expr_group)

    def _rewrite_grouping_calls(
        self,
        expr: Expr,
        base_schema: Schema,
        column_group: dict[int, str],
        expr_group: dict[str, str],
        group_indicator: dict[str, str],
    ) -> Expr:
        """把 GROUPING()/GROUPING_ID() 改写成位掩码节点，并递归改写子节点。"""
        if (
            isinstance(expr, FunctionCall)
            and expr.over is None
            and expr.name.upper() in ("GROUPING", "GROUPING_ID")
        ):
            name = expr.name.upper()
            args = tuple(
                self._rewrite_grouping_calls(
                    a, base_schema, column_group, expr_group, group_indicator
                )
                for a in expr.args
            )
            if name == "GROUPING_ID" and not args:
                return GroupingIndicator(all_groups=True)
            if not args:
                raise BinderError("GROUPING 至少需要一个参数")
            indices: list[int] = []
            for arg in args:
                key = render_expr(arg).lower()
                synthetic = group_indicator.get(key)
                if synthetic is None and isinstance(arg, ColumnRef):
                    try:
                        index = base_schema.resolve(arg.table, arg.name)
                    except (ColumnNotFoundError, AmbiguousColumnError):
                        index = None
                    synthetic = column_group.get(index) if index is not None else None
                if synthetic is None or not synthetic.startswith("$g"):
                    raise BinderError(
                        f"GROUPING 的参数 {render_expr(arg)} 必须出现在 GROUP BY 中"
                    )
                indices.append(int(synthetic[2:]))
            return GroupingIndicator(indices=tuple(indices))
        return self._map_expr_children(
            expr,
            lambda k: self._rewrite_grouping_calls(
                k, base_schema, column_group, expr_group, group_indicator
            ),
        )

    def _map_expr_children(self, expr: Expr, fn) -> Expr:
        """递归替换表达式子节点；无变化时返回原对象。"""
        kids = _children(expr)
        if not kids:
            return expr
        new = [fn(k) for k in kids]
        if all(a is b for a, b in zip(kids, new)):
            return expr
        if isinstance(expr, UnaryOp):
            return replace(expr, operand=new[0])
        if isinstance(expr, BinaryOp):
            return replace(expr, left=new[0], right=new[1])
        if isinstance(expr, (IsNull, IsTruth, Cast)):
            return replace(expr, operand=new[0])
        if isinstance(expr, IsDistinct):
            return replace(expr, left=new[0], right=new[1])
        if isinstance(expr, InList):
            return replace(expr, operand=new[0], items=tuple(new[1:]))
        if isinstance(expr, QuantifiedComparison):
            return replace(expr, operand=new[0])
        if isinstance(expr, RowValue):
            return replace(expr, items=tuple(new))
        if isinstance(expr, Between):
            return replace(expr, operand=new[0], low=new[1], high=new[2])
        if isinstance(expr, Like):
            return replace(expr, operand=new[0], pattern=new[1])
        if isinstance(expr, FunctionCall):
            return replace(expr, args=tuple(new))
        if isinstance(expr, CaseWhen):
            i = 1 if expr.operand is not None else 0
            branches = tuple((new[i + 2 * j], new[i + 2 * j + 1]) for j in range(len(expr.branches)))
            tail = i + 2 * len(expr.branches)
            return replace(
                expr,
                branches=branches,
                otherwise=new[tail] if expr.otherwise is not None else None,
            )
        return expr

    def _expand_macro(self, expr: Expr, binds: dict) -> Expr:
        """把宏定义体中的参数 ColumnRef 替换为调用处的实参表达式。"""
        if (
            isinstance(expr, ColumnRef)
            and expr.table is None
            and expr.name.lower() in binds
        ):
            return binds[expr.name.lower()]
        return self._map_expr_children(
            expr, lambda child: self._expand_macro(child, binds)
        )

    def _rewrite_group_refs(
        self,
        expr: Expr,
        base_schema: Schema,
        column_group: dict[int, str],
        expr_group: dict[str, str],
    ) -> Expr:
        """把 SELECT/HAVING/ORDER BY 里与 GROUP BY 同形的表达式换成合成列。

        分组集模式下先把 GROUPING()/GROUPING_ID() 改写成位掩码节点。
        聚合输出行里只有分组键和聚合结果，原表的列已经不存在了；这一步
        让 ``SELECT a % 2 ... GROUP BY a % 2`` 这类查询能按分组键读结果。
        没有发生替换的子树原样返回，保证聚合函数对象还是同一个（聚合槽位
        是按对象身份登记的）。
        """
        if getattr(self, "_group_indicator", None):
            expr = self._rewrite_grouping_calls(
                expr, base_schema, column_group, expr_group, self._group_indicator
            )
        # 聚合函数的参数作用在分组前的基表行上（如 SUM(a) 里的 a 是原表列，
        # 不是分组输出行里的 $g0）；而且改写会生成新的 FunctionCall 对象，
        # 破坏"按对象身份复用聚合槽位"的约定，导致第二遍又登记一个新槽位、
        # 读越界的聚合输出列。整棵聚合调用保持原样。
        if (
            isinstance(expr, FunctionCall)
            and expr.over is None
            and expr.name.upper() in AGGREGATE_FUNCTIONS
        ):
            return expr

        if isinstance(expr, Expr):
            # 聚合函数的参数在基表行上求值，不能换成聚合输出行的合成分组列；
            # 否则 SUM(a % 2) 在 GROUP BY a % 2 时会读不存在的 $g0。
            if (
                isinstance(expr, FunctionCall)
                and expr.over is None
                and expr.name.upper() in AGGREGATE_FUNCTIONS
            ):
                return expr
            if isinstance(expr, ColumnRef):
                try:
                    index = base_schema.resolve(expr.table, expr.name)
                except (ColumnNotFoundError, AmbiguousColumnError):
                    index = None
                if index is not None and index in column_group:
                    return ColumnRef(None, column_group[index])
            key = render_expr(expr).lower()
            if key in expr_group:
                return ColumnRef(None, expr_group[key])
        if not dataclasses.is_dataclass(expr):
            return expr

        changed = False
        updates: dict[str, Any] = {}
        for field in dataclasses.fields(expr):
            value = getattr(expr, field.name)
            if isinstance(value, Expr) or dataclasses.is_dataclass(value):
                new = self._rewrite_group_refs(
                    value, base_schema, column_group, expr_group
                )
                if new is not value:
                    updates[field.name] = new
                    changed = True
            elif isinstance(value, (list, tuple)):
                items = []
                for item in value:
                    if isinstance(item, Expr) or dataclasses.is_dataclass(item):
                        new_item = self._rewrite_group_refs(
                            item, base_schema, column_group, expr_group
                        )
                        if new_item is not item:
                            changed = True
                        items.append(new_item)
                    else:
                        items.append(item)
                if changed:
                    updates[field.name] = (
                        tuple(items) if isinstance(value, tuple) else items
                    )
        if not changed:
            return expr
        return dataclasses.replace(expr, **updates)

    def _rewrite_select_aliases(
        self, expr: Expr, aliases: dict[str, Expr]
    ) -> Expr:
        """把 HAVING 里引用 SELECT 输出别名的列替换成对应输出表达式。

        替换后沿用的是 SELECT 列表里同一个 AST 对象，聚合槽位按对象身份复用，
        因此 HAVING 不会额外登记一份重复聚合。
        """
        if isinstance(expr, ColumnRef) and expr.table is None:
            replaced = aliases.get(expr.name.lower())
            if replaced is not None:
                return replaced
        if not dataclasses.is_dataclass(expr):
            return expr
        updates: dict[str, Any] = {}
        for field in dataclasses.fields(expr):
            value = getattr(expr, field.name)
            if isinstance(value, Expr) or dataclasses.is_dataclass(value):
                new = self._rewrite_select_aliases(value, aliases)
                if new is not value:
                    updates[field.name] = new
            elif isinstance(value, (list, tuple)):
                items = []
                for item in value:
                    if isinstance(item, Expr) or dataclasses.is_dataclass(item):
                        new = self._rewrite_select_aliases(item, aliases)
                        items.append(new)
                    else:
                        items.append(item)
                if any(a is not b for a, b in zip(items, value)):
                    updates[field.name] = tuple(items) if isinstance(value, tuple) else items
        if not updates:
            return expr
        return dataclasses.replace(expr, **updates)


# ---------------------------------------------------------------------------
# 辅助
# ---------------------------------------------------------------------------


def _bool_test(fn: Callable[[Any], Any]) -> Callable[[Any], bool]:
    """把"可能返回 NULL 的表达式"包装成严格布尔判断：NULL 视为假。"""

    def _test(ctx):
        value = fn(ctx)
        return False if value is None else bool(value)

    return _test


def _equality_test(left_fn, right_fn):
    """简单式 CASE 的比较：``CASE x WHEN v`` 等价于 ``x = v``，NULL 不匹配。"""

    def _test(ctx):
        a = left_fn(ctx)
        b = right_fn(ctx)
        if a is None or b is None:
            return False
        return a == b

    return _test


def _merge_branch_types(current, candidate):
    if current is None:
        return candidate
    if current.unknown:
        return candidate
    if candidate.unknown:
        return current
    if current.kind == candidate.kind:
        return current
    if current.is_numeric and candidate.is_numeric:
        return TypeSpec(DataType.FLOAT)
    raise TypeMismatchError(
        "CASE 各分支的返回类型必须一致",
        detail=f"{current.sql} 与 {candidate.sql}",
        hint="用 CAST 把各分支统一到同一个类型",
    )


def _source_label(node: PlanNode) -> str:
    """连接顺序候选里给一个源起的短名：表名优先，其余退回节点类型。"""
    table = getattr(node, "table", None)
    if table:
        alias = getattr(node, "alias", "") or ""
        return f"{table} AS {alias}" if alias and alias != table else str(table)
    name = getattr(node, "name", None)
    if name:
        return str(name)
    return type(node).__name__


def _conjuncts(expr: Expr) -> Iterator[Expr]:
    """展开顶层 ``AND``；不进入 ``OR`` / ``NOT`` 内部。"""
    if isinstance(expr, BinaryOp) and expr.op == "AND":
        yield from _conjuncts(expr.left)
        yield from _conjuncts(expr.right)
    else:
        yield expr


def _join_eq_pairs(on) -> tuple[tuple[str, str], ...]:
    """ON 里的等值连接列对 → ``((表, 列), (表, 列))``（workload 统计用）。

    表名按书写形式取（可能是别名）：别名场景统计会落在别名下，顾问只是
    不建议该列，不是错误。OR/NOT 内的等值不当作连接键（与哈希连接同语义）。
    """
    pairs: list[tuple[tuple[str, str], tuple[str, str]]] = []
    if on is None:
        return ()
    for expr in _conjuncts(on):
        if not isinstance(expr, BinaryOp) or expr.op != "=":
            continue
        left, right = expr.left, expr.right
        if not isinstance(left, ColumnRef) or not isinstance(right, ColumnRef):
            continue
        pairs.append(
            (
                (left.table.lower() if left.table else "", left.name.lower()),
                (right.table.lower() if right.table else "", right.name.lower()),
            )
        )
    return tuple(pairs)


def _contains_aggregate(expr: Expr) -> bool:
    if isinstance(expr, FunctionCall):
        # 带 OVER 的调用是窗口函数，不是分组聚合：SUM(x) OVER (...) 必须
        # 走窗口路径，不能让 has_agg 把它当成分组查询。
        if expr.over is not None:
            return False
        if expr.name.upper() in AGGREGATE_FUNCTIONS:
            return True
    return any(_contains_aggregate(c) for c in _children(expr))


def _contains_window(expr: Expr) -> bool:
    """判断表达式里是否出现窗口调用。"""
    if isinstance(expr, FunctionCall) and expr.over is not None:
        return True
    return any(_contains_window(c) for c in _children(expr))


def _contains_interval(expr: Expr) -> bool:
    if isinstance(expr, IntervalLiteral):
        return True
    return any(_contains_interval(child) for child in _children(expr))


def _children(expr: Expr) -> list[Expr]:
    if isinstance(expr, Lambda):
        return [expr.body]
    if isinstance(expr, UnaryOp):
        return [expr.operand]
    if isinstance(expr, BinaryOp):
        return [expr.left, expr.right]
    if isinstance(expr, IsNull):
        return [expr.operand]
    if isinstance(expr, IsTruth):
        return [expr.operand]
    if isinstance(expr, IsDistinct):
        return [expr.left, expr.right]
    if isinstance(expr, InList):
        return [expr.operand, *expr.items]
    if isinstance(expr, QuantifiedComparison):
        return [expr.operand]
    if isinstance(expr, RowValue):
        return list(expr.items)
    if isinstance(expr, ListLiteral):
        return list(expr.items)
    if isinstance(expr, Subscript):
        return [expr.value, expr.index]
    if isinstance(expr, Slice):
        return [e for e in (expr.value, expr.low, expr.high) if e is not None]
    if isinstance(expr, Unnest):
        return [expr.expr]
    if isinstance(expr, Between):
        return [expr.operand, expr.low, expr.high]
    if isinstance(expr, Like):
        return [expr.operand, expr.pattern]
    if isinstance(expr, FunctionCall):
        return list(expr.args)
    if isinstance(expr, Cast):
        return [expr.operand]
    if isinstance(expr, CaseWhen):
        kids: list[Expr] = []
        if expr.operand is not None:
            kids.append(expr.operand)
        for cond, value in expr.branches:
            kids.append(cond)
            kids.append(value)
        if expr.otherwise is not None:
            kids.append(expr.otherwise)
        return kids
    return []


def _like_to_regex(pattern: str, escape: Optional[str] = None) -> str:
    out = []
    i = 0
    while i < len(pattern):
        ch = pattern[i]
        if escape is not None and ch == escape:
            i += 1
            if i >= len(pattern):
                raise BinderError(
                    "LIKE 模式不能以转义字符结尾",
                    hint="转义字符后面必须跟一个待转义字符",
                )
            out.append(re_escape(pattern[i]))
            i += 1
            continue
        if ch == "%":
            out.append(".*")
        elif ch == "_":
            out.append(".")
        else:
            out.append(re_escape(ch))
        i += 1
    return "".join(out)


def re_escape(ch: str) -> str:
    import re

    return re.escape(ch)


_NUMERIC_KINDS = frozenset({DataType.INT, DataType.BIGINT, DataType.FLOAT})
_TEXT_KINDS = frozenset({DataType.TEXT, DataType.VARCHAR})


@dataclass(frozen=True)
class _RowType:
    """行值类型（内部使用，不进入列类型系统）。"""

    fields: tuple[TypeSpec, ...]

    @property
    def sql(self) -> str:
        return "(" + ", ".join(f.sql for f in self.fields) + ")"


def _comparable_types(left, right) -> bool:
    """比较运算两侧的类型是否兼容。

    数值之间可以互比（INT/BIGINT/FLOAT）；TEXT 与 VARCHAR 可以互比；
    ``unknown``（SQL NULL）与任何类型兼容。其它情况要求类型完全相同。
    ``WHERE id = 'oops'`` 这类错误应该在绑定阶段报出来，而不是等执行到某一行
    才抛异常或者悄悄返回 False。
    """
    if isinstance(left, _RowType) or isinstance(right, _RowType):
        return (
            isinstance(left, _RowType)
            and isinstance(right, _RowType)
            and len(left.fields) == len(right.fields)
            and all(_comparable_types(a, b) for a, b in zip(left.fields, right.fields))
        )
    if left.unknown or right.unknown:
        return True
    if left.kind is DataType.ANY or right.kind is DataType.ANY:
        return True
    if left.kind is right.kind:
        return True
    if left.kind in _NUMERIC_KINDS and right.kind in _NUMERIC_KINDS:
        return True
    if left.kind in _TEXT_KINDS and right.kind in _TEXT_KINDS:
        return True
    return False


def _in_three_valued(value, candidates) -> Optional[bool]:
    """``value IN (candidates...)`` 的 SQL 三值求值。

    ``IN`` 是 ``value = c1 OR value = c2 OR ...`` 的语法糖，因此必须按 OR 的
    三值真值表求值，不能用 Python 的 ``in`` / ``any(==)``——后者只返回 bool，
    会把"比较结果是 UNKNOWN"和"比较结果是 FALSE"混为一谈：

    - 命中任一候选 → TRUE（即使后面还有 NULL 候选，OR 已被 TRUE 短路）
    - 未命中但存在 NULL 候选 → UNKNOWN（``x = NULL`` 是 NULL，OR 传播 NULL）
    - 未命中且没有 NULL 候选 → FALSE

    ``value`` 为 NULL 时结果总是 UNKNOWN（除非候选为空，那是另一条路径）。
    这个函数不处理 ``NOT IN`` 取反——取反由调用方在 UNKNOWN 检查之后做，
    因为 ``NOT UNKNOWN`` 仍是 UNKNOWN。
    """
    if value is None:
        return None
    saw_null = False
    for candidate in candidates:
        if candidate is None:
            saw_null = True
            continue
        if candidate == value:
            return True
    return None if saw_null else False


def _row_equal_3vl(a: tuple, b: tuple, lt: _RowType, rt: _RowType) -> Optional[bool]:
    """行值的三值相等（供 IN 子查询 / ANY / ALL）；任一分量 NULL 且无不等即为 UNKNOWN。"""
    saw_null = False
    for x, y in zip(a, b):
        if x is None or y is None:
            saw_null = True
            continue
        try:
            if x != y:
                return False
        except TypeError as exc:
            raise TypeMismatchError(
                f"无法比较 {lt.sql} 与 {rt.sql}",
                detail=str(exc),
                hint="用 CAST 显式转换后再比较",
            ) from exc
    return None if saw_null else True


def _row_compare(op: str, a: tuple, b: tuple, lt: _RowType, rt: _RowType) -> bool:
    """二元行值比较：DuckDB 使用 NULLS LAST 全序，NULL=NULL 为真。"""
    try:
        if op in ("=", "<>"):
            equal = True
            for x, y in zip(a, b):
                if x is None or y is None:
                    if not (x is None and y is None):
                        equal = False
                        break
                elif x != y:
                    equal = False
                    break
            return equal if op == "=" else not equal
        for x, y in zip(a, b):
            if x is None and y is None:
                continue
            if x is None:
                return op in (">", ">=")
            if y is None:
                return op in ("<", "<=")
            if x == y:
                continue
            return (x < y) if op in ("<", "<=") else (x > y)
        return op in ("<=", ">=")
    except TypeError as exc:
        raise TypeMismatchError(
            f"无法比较 {lt.sql} 与 {rt.sql}",
            detail=str(exc),
            hint="用 CAST 显式转换后再比较",
        ) from exc


def _make_comparison(op: str, left_fn, right_fn, lt, rt):
    if isinstance(lt, _RowType):
        def _row_cmp(ctx):
            a, b = left_fn(ctx), right_fn(ctx)
            if a is None or b is None:
                return None
            return _row_compare(op, a, b, lt, rt)

        return _row_cmp

    def _cmp(a, b):
        if op == "=":
            return a == b
        if op == "<>":
            return a != b
        if op == "<":
            return a < b
        if op == "<=":
            return a <= b
        if op == ">":
            return a > b
        return a >= b

    def _compare(ctx):
        a, b = left_fn(ctx), right_fn(ctx)
        if a is None or b is None:
            return None
        try:
            return _cmp(a, b)
        except TypeError as exc:
            raise TypeMismatchError(
                f"无法比较 {lt.sql} 与 {rt.sql}",
                detail=str(exc),
                hint="用 CAST 显式转换后再比较",
            ) from exc

    return _compare


def _compare_pair(op: str, a, b, lt, rt) -> Optional[bool]:
    """单对值的 SQL 比较（三值逻辑）；供量化比较复用。"""
    if a is None or b is None:
        return None
    if isinstance(lt, _RowType):
        if op == "=":
            return _row_equal_3vl(a, b, lt, rt)
        if op == "<>":
            eq = _row_equal_3vl(a, b, lt, rt)
            return None if eq is None else not eq
        return _row_compare(op, a, b, lt, rt)
    try:
        if op == "=":
            return a == b
        if op == "<>":
            return a != b
        if op == "<":
            return a < b
        if op == "<=":
            return a <= b
        if op == ">":
            return a > b
        return a >= b
    except TypeError as exc:
        raise TypeMismatchError(
            f"无法比较 {lt.sql} 与 {rt.sql}",
            detail=str(exc),
            hint="用 CAST 显式转换后再比较",
        ) from exc


def _one_arg(name: str, fn, result_type: TypeSpec, *, require_str: bool = False, require_num: bool = False):
    def build(args):
        if len(args) != 1:
            raise TypeMismatchError(f"{name} 需要 1 个参数")
        arg_fn, arg_type = args[0]
        if require_str and arg_type.kind not in (DataType.TEXT, DataType.VARCHAR):
            raise TypeMismatchError(f"{name} 需要字符串参数", detail=f"实际 {arg_type.sql}")
        if require_num and not arg_type.is_numeric:
            raise TypeMismatchError(f"{name} 需要数值参数", detail=f"实际 {arg_type.sql}")

        def _call(ctx):
            value = arg_fn(ctx)
            if value is None:
                return None
            return fn(value)

        return _call, result_type

    return build


_SCALAR_FUNCTIONS = {
    "LENGTH": _one_arg("LENGTH", lambda v: len(str(v)), TypeSpec(DataType.INT), require_str=True),
    "UPPER": _one_arg("UPPER", lambda v: str(v).upper(), TypeSpec(DataType.TEXT), require_str=True),
    "LOWER": _one_arg("LOWER", lambda v: str(v).lower(), TypeSpec(DataType.TEXT), require_str=True),
    "ABS": _one_arg("ABS", abs, TypeSpec(DataType.INT), require_num=True),
}


def _coalesce(args):
    if not args:
        raise TypeMismatchError("COALESCE 至少需要 1 个参数")
    fns = [a[0] for a in args]
    result_type = args[0][1]
    for _, candidate_type in args[1:]:
        try:
            result_type = common_type(result_type, candidate_type)
        except TypeMismatchError as exc:
            raise TypeMismatchError(
                "COALESCE 各参数的类型必须兼容",
                detail=f"{result_type.sql} 与 {candidate_type.sql}",
                hint="用 CAST 把参数统一到同一个类型",
            ) from exc

    def _call(ctx):
        for fn in fns:
            value = fn(ctx)
            if value is not None:
                return value
        return None

    return _call, result_type


_SCALAR_FUNCTIONS["COALESCE"] = _coalesce


def _numeric(name: str, fn, result_type: TypeSpec, nargs: int = 1, *, min_args: int | None = None):
    """构建数值标量函数：参数全为数值，任一 NULL 则返回 NULL。"""
    lo = min_args if min_args is not None else nargs

    def build(args):
        if not (lo <= len(args) <= nargs):
            raise TypeMismatchError(f"{name} 需要 {lo if lo == nargs else f'{lo}-{nargs}'} 个参数")
        fns = []
        for fn_arg, spec in args:
            if not spec.is_numeric:
                raise TypeMismatchError(f"{name} 需要数值参数", detail=f"实际 {spec.sql}")
            fns.append(fn_arg)

        def _call(ctx):
            values = [f(ctx) for f in fns]
            if any(v is None for v in values):
                return None
            try:
                return fn(*values)
            except (ValueError, OverflowError, ZeroDivisionError, TypeError) as exc:
                raise TypeMismatchError(f"{name} 参数超出定义域", detail=str(exc)) from exc

        return _call, result_type

    return build


_FLOAT_TYPE = TypeSpec(DataType.FLOAT)
_INT_TYPE = TypeSpec(DataType.INT)
_TEXT_TYPE = TypeSpec(DataType.TEXT)


def _round_half_up(value, digits=0) -> float:
    from decimal import Decimal, ROUND_HALF_UP

    if digits != int(digits):
        raise ValueError("ROUND 的小数位数必须是整数")
    quantum = Decimal(1).scaleb(-int(digits))
    return float(Decimal(str(value)).quantize(quantum, rounding=ROUND_HALF_UP))


def _sql_mod(a, b):
    """SQL 取余：结果符号与被除数一致（区别于 Python % 跟随除数）。"""
    if b == 0:
        raise ZeroDivisionError("除数不能为 0")
    return a - int(a / b) * b


def _substr(args):
    if not (2 <= len(args) <= 3):
        raise TypeMismatchError("SUBSTR 需要 2-3 个参数 (s, start[, length])")
    str_fn, str_spec = args[0]
    start_fn, start_spec = args[1]
    if str_spec.kind not in (DataType.TEXT, DataType.VARCHAR):
        raise TypeMismatchError("SUBSTR 需要字符串参数", detail=f"实际 {str_spec.sql}")
    if not start_spec.is_numeric or start_spec.kind is DataType.FLOAT:
        raise TypeMismatchError("SUBSTR 的 start 需要整数参数", detail=f"实际 {start_spec.sql}")
    len_fn = None
    if len(args) == 3:
        len_fn, len_spec = args[2]
        if not len_spec.is_numeric or len_spec.kind is DataType.FLOAT:
            raise TypeMismatchError("SUBSTR 的 length 需要整数参数", detail=f"实际 {len_spec.sql}")

    def _call(ctx):
        s = str_fn(ctx)
        start = start_fn(ctx)
        length = len_fn(ctx) if len_fn is not None else None
        if s is None or start is None or (len_fn is not None and length is None):
            return None
        # 对齐 DuckDB / PostgreSQL：负 start 从末尾计数，start=0 视为 1-based 起点 0；
        # 负 length 等价于把终点向前收缩，起点/终点都允许落在字符串首尾之外。
        if start < 0:
            begin = len(s) + start
        elif start > 0:
            begin = start - 1
        else:
            begin = -1
        if length is None:
            return s[max(0, begin):]
        if length >= 0:
            lo = max(0, begin)
            hi = max(lo, begin + length)
        else:
            lo = max(0, begin + length)
            hi = max(0, begin)
        return s[lo:hi]

    return _call, _TEXT_TYPE


def _replace(args):
    if len(args) != 3:
        raise TypeMismatchError("REPLACE 需要 3 个参数 (s, old, new)")
    fns = []
    for (fn, spec), label in zip(args, ("s", "old", "new")):
        if spec.kind not in (DataType.TEXT, DataType.VARCHAR):
            raise TypeMismatchError(f"REPLACE 的 {label} 需要字符串参数", detail=f"实际 {spec.sql}")
        fns.append(fn)

    def _call(ctx):
        values = [f(ctx) for f in fns]
        if any(v is None for v in values):
            return None
        # SQL 标准：空模式串不插入，直接返回原串（避免 Python str.replace 的逐字符插入）。
        if values[1] == "":
            return values[0]
        return values[0].replace(values[1], values[2])

    return _call, _TEXT_TYPE


def _trim(args, side: str = "both"):
    if len(args) not in (1, 2):
        raise TypeMismatchError(f"{side.upper()} 需要 1 或 2 个参数")
    fn, spec = args[0]
    if spec.kind not in (DataType.TEXT, DataType.VARCHAR):
        raise TypeMismatchError(f"{side.upper()} 需要字符串参数", detail=f"实际 {spec.sql}")
    chars_fn = args[1][0] if len(args) == 2 else None

    def _call(ctx):
        value = fn(ctx)
        if value is None:
            return None
        chars = None
        if chars_fn is not None:
            chars_val = chars_fn(ctx)
            if chars_val is None:
                return None
            chars = _text_arg(chars_val, side.upper())
        text = _text_arg(value, side.upper())
        if side == "left":
            return text.lstrip(chars)
        if side == "right":
            return text.rstrip(chars)
        return text.strip(chars)

    return _call, _TEXT_TYPE


def _concat(args):
    if len(args) < 2:
        raise TypeMismatchError("CONCAT 至少需要 2 个参数")
    fns = [fn for fn, _ in args]

    def _call(ctx):
        # SQL 标准 CONCAT 忽略 NULL 参数（当作空串）；NULL 传播由 || 运算符负责。
        parts = []
        for fn in fns:
            v = fn(ctx)
            parts.append("" if v is None else str(v))
        return "".join(parts)

    return _call, _TEXT_TYPE


def _concat_ws(args):
    if len(args) < 2:
        raise TypeMismatchError("CONCAT_WS 至少需要 2 个参数")
    sep_fn, _ = args[0]
    fns = [fn for fn, _ in args[1:]]

    def _call(ctx):
        sep = sep_fn(ctx)
        if sep is None:
            return None
        sep = _text_arg(sep, "CONCAT_WS")
        return sep.join(str(v) for fn in fns if (v := fn(ctx)) is not None)

    return _call, _TEXT_TYPE


def _scalar_generate_series(args):
    if len(args) not in (1, 2, 3):
        _scalar_error("GENERATE_SERIES", len(args), "1 至 3")
    if len(args) == 1:
        start_fn = lambda ctx: 0
        end_fn = args[0][0]
        step_fn = None
    else:
        start_fn, _ = args[0]
        end_fn, _ = args[1]
        step_fn = args[2][0] if len(args) == 3 else None

    def _call(ctx):
        start, end = start_fn(ctx), end_fn(ctx)
        step = step_fn(ctx) if step_fn is not None else 1
        if start is None or end is None or step is None:
            return None
        if any(isinstance(x, bool) or not isinstance(x, int) for x in (start, end, step)):
            raise BinderError("GENERATE_SERIES 的参数必须是整数")
        if step == 0:
            return []
        stop = end + 1 if step > 0 else end - 1
        return list(range(start, stop, step))

    return _call, TypeSpec(DataType.TEXT, element=_INT_TYPE)


def _translate(args):
    if len(args) != 3:
        _scalar_error("TRANSLATE", len(args), 3)
    fns = [fn for fn, _ in args]

    def _call(ctx):
        s, src, dst = (fn(ctx) for fn in fns)
        if s is None or src is None or dst is None:
            return None
        mapping = {c: dst[i] if i < len(dst) else "" for i, c in enumerate(src)}
        return "".join(mapping.get(c, c) for c in s)

    return _call, _TEXT_TYPE


def _constant_or_null(args):
    if len(args) != 2:
        _scalar_error("CONSTANT_OR_NULL", len(args), 2)
    (val_fn, val_type), (cond_fn, _) = args

    def _call(ctx):
        cond = cond_fn(ctx)
        return None if cond is None else val_fn(ctx)

    return _call, val_type


def _row(args):
    fns = [fn for fn, _ in args]
    return (lambda ctx: tuple(fn(ctx) for fn in fns)), TypeSpec(
        DataType.TEXT, element=TypeSpec(DataType.ANY)
    )


def _map(args):
    if len(args) != 2:
        _scalar_error("MAP", len(args), 2)
    keys_fn, _ = args[0]
    vals_fn, _ = args[1]

    def _call(ctx):
        keys, vals = keys_fn(ctx), vals_fn(ctx)
        if keys is None or vals is None:
            return None
        if not isinstance(keys, (list, tuple)) or not isinstance(vals, (list, tuple)):
            raise BinderError("MAP 的两个参数必须是列表")
        if len(keys) != len(vals):
            raise BinderError("MAP 的键列表与值列表长度必须一致")
        return dict(zip(keys, vals))

    return _call, TypeSpec(DataType.ANY)


def _map_dict(ctx, fn, name):
    obj = fn(ctx)
    if obj is None:
        return None
    if not isinstance(obj, dict):
        raise BinderError(f"{name} 的第一个参数必须是 MAP")
    return obj


def _map_keys(args):
    if len(args) != 1:
        _scalar_error("MAP_KEYS", len(args), 1)
    fn, _ = args[0]

    def _call(ctx):
        d = _map_dict(ctx, fn, "MAP_KEYS")
        return None if d is None else list(d.keys())

    return _call, TypeSpec(DataType.TEXT, element=TypeSpec(DataType.ANY))


def _map_values(args):
    if len(args) != 1:
        _scalar_error("MAP_VALUES", len(args), 1)
    fn, _ = args[0]

    def _call(ctx):
        d = _map_dict(ctx, fn, "MAP_VALUES")
        return None if d is None else list(d.values())

    return _call, TypeSpec(DataType.TEXT, element=TypeSpec(DataType.ANY))


def _map_entries(args):
    if len(args) != 1:
        _scalar_error("MAP_ENTRIES", len(args), 1)
    fn, _ = args[0]

    def _call(ctx):
        d = _map_dict(ctx, fn, "MAP_ENTRIES")
        if d is None:
            return None
        return [
            {"key": k, "value": v}
            for k, v in d.items()
        ]

    return _call, TypeSpec(DataType.TEXT, element=TypeSpec(DataType.ANY))


def _struct_extract(args):
    if len(args) != 2:
        _scalar_error("STRUCT_EXTRACT", len(args), 2)
    struct_fn, _ = args[0]
    key_fn, _ = args[1]

    def _call(ctx):
        obj, key = struct_fn(ctx), key_fn(ctx)
        if obj is None or key is None:
            return None
        if not isinstance(obj, dict):
            raise BinderError("STRUCT_EXTRACT 的第一个参数必须是 STRUCT/MAP")
        if key not in obj:
            raise BinderError(f'STRUCT 中不存在键 "{key}"')
        return obj[key]

    return _call, TypeSpec(DataType.ANY)


@dataclass(frozen=True)
class IntervalValue:
    """按月的 INTERVAL（月数不能换算成固定 timedelta）。"""

    months: int = 0
    seconds: float = 0.0


_INTERVAL_UNITS = {
    "YEAR": 12 * 30 * 86400,
    "YEARS": 12 * 30 * 86400,
    "MONTH": 30 * 86400,
    "MONTHS": 30 * 86400,
    "WEEK": 7 * 86400,
    "WEEKS": 7 * 86400,
    "DAY": 86400,
    "DAYS": 86400,
    "HOUR": 3600,
    "HOURS": 3600,
    "MINUTE": 60,
    "MINUTES": 60,
    "SECOND": 1,
    "SECONDS": 1,
}


def _parse_interval(expr: IntervalLiteral):
    """返回 (months, seconds, has_month_unit)。"""
    months = 0
    seconds = 0.0
    has_month = False
    if expr.unit is not None:
        amount = float(expr.raw)
        if expr.negative:
            amount = -abs(amount)
        unit = expr.unit.upper()
        if unit not in _INTERVAL_UNITS:
            raise BinderError(f"不支持的 INTERVAL 单位 {expr.unit!r}")
        if unit in ("YEAR", "YEARS"):
            months += int(amount * 12)
            has_month = True
        elif unit in ("MONTH", "MONTHS"):
            months += int(amount)
            has_month = True
        elif unit in ("WEEK", "WEEKS"):
            seconds += amount * 7 * 86400
        else:
            seconds += amount * _INTERVAL_UNITS[unit]
        return months, seconds, has_month

    text = expr.raw.strip().lower()
    pattern = re.compile(r"(-?\d+(?:\.\d+)?)\s*(years?|months?|weeks?|days?|hours?|minutes?|seconds?)")
    parts = pattern.findall(text)
    if not parts or re.sub(r"\s+", "", pattern.sub("", text)):
        raise BinderError(f"非法的 INTERVAL 字面量 {expr.raw!r}")
    for num, unit in parts:
        amount = float(num)
        u = unit.upper()
        if u.startswith("YEAR"):
            months += int(amount * 12)
            has_month = True
        elif u.startswith("MONTH"):
            months += int(amount)
            has_month = True
        else:
            seconds += amount * _INTERVAL_UNITS.get(u, _INTERVAL_UNITS.get(u + "S", 0))
    return months, seconds, has_month


def _interval_value(expr: IntervalLiteral):
    months, seconds, has_month = _parse_interval(expr)
    if not has_month:
        return datetime.timedelta(seconds=seconds)
    return IntervalValue(months=months, seconds=seconds)


def _as_interval(value):
    if isinstance(value, datetime.timedelta):
        return IntervalValue(0, value.total_seconds())
    if isinstance(value, IntervalValue):
        return value
    return None


def _apply_interval(dt: datetime.datetime, iv: IntervalValue, sign: int = 1):
    if iv.months:
        total = dt.year * 12 + dt.month - 1 + sign * iv.months
        year, month = divmod(total, 12)
        dt = dt.replace(year=year, month=month + 1)
    if iv.seconds:
        dt = dt + datetime.timedelta(seconds=sign * iv.seconds)
    return dt


def _interval_arith(op, left_fn, right_fn):
    def _call(ctx):
        a, b = left_fn(ctx), right_fn(ctx)
        if a is None or b is None:
            return None
        ia, ib = _as_interval(a), _as_interval(b)
        if op in ("+", "-") and ia is not None and _as_interval(b) is None and isinstance(b, (datetime.date, datetime.datetime)):
            if op == "-":
                raise BinderError("不能从 INTERVAL 减去日期")
            return _apply_interval(_to_datetime(b), ia)
        if op in ("+", "-") and ib is not None and ia is None and isinstance(a, (datetime.date, datetime.datetime)):
            return _apply_interval(_to_datetime(a), ib, 1 if op == "+" else -1)
        if op in ("+", "-") and ia is not None and ib is not None:
            sign = 1 if op == "+" else -1
            return datetime.timedelta(
                days=(ia.months + sign * ib.months) * 30
                + (ia.seconds + sign * ib.seconds) / 86400,
            )
        if op == "*":
            if ia is not None and isinstance(b, (int, float)) and not isinstance(b, bool):
                return datetime.timedelta(
                    days=int(ia.months * b) * 30 + ia.seconds * b / 86400
                )
            if ib is not None and isinstance(a, (int, float)) and not isinstance(a, bool):
                return datetime.timedelta(
                    days=int(ib.months * a) * 30 + ib.seconds * a / 86400
                )
        raise TypeMismatchError(f"运算符 {op} 不支持 INTERVAL 与这些操作数")

    return _call


def _to_datetime(value, name="日期函数"):
    if value is None:
        return None
    if isinstance(value, datetime.datetime):
        return value
    if isinstance(value, datetime.date):
        return datetime.datetime(value.year, value.month, value.day)
    if isinstance(value, str):
        try:
            return datetime.datetime.fromisoformat(value)
        except ValueError:
            pass
    raise BinderError(f"{name} 的参数必须是日期或时间戳")


def _date_field_value(field: str, value, name="DATE_PART"):
    dt = _to_datetime(value, name)
    if dt is None:
        return None
    field = field.lower()
    mapped = {
        "year": dt.year,
        "month": dt.month,
        "day": dt.day,
        "quarter": (dt.month - 1) // 3 + 1,
        "dayofweek": dt.isoweekday(),
        "isodow": dt.isoweekday(),
        "dayofyear": dt.timetuple().tm_yday,
        "week": dt.isocalendar()[1],
        "hour": dt.hour,
        "minute": dt.minute,
        "second": dt.second,
        "epoch": float(calendar.timegm(dt.timetuple())),
    }
    if field not in mapped:
        raise BinderError(f"不支持的日期字段 {field!r}")
    return mapped[field]


def _date_part(args):
    if len(args) != 2:
        _scalar_error("DATE_PART", len(args), 2)
    field_fn, _ = args[0]
    val_fn, _ = args[1]

    def _call(ctx):
        field, value = field_fn(ctx), val_fn(ctx)
        if field is None or value is None:
            return None
        if not isinstance(value, (datetime.date, datetime.datetime)):
            legacy_fn, _ = DATE_FUNCTIONS["EXTRACT"](args)
            return legacy_fn(ctx)
        return _date_field_value(str(field), value)

    return _call, _INT_TYPE


def _date_field(name: str):
    def _make(args):
        if len(args) != 1:
            _scalar_error(name, len(args), 1)
        val_fn, _ = args[0]

        def _call(ctx):
            return _date_field_value(name.lower(), val_fn(ctx), name)

        return _call, _FLOAT_TYPE if name == "EPOCH" else _INT_TYPE

    return _make


def _date_trunc_dt(args):
    if len(args) != 2:
        _scalar_error("DATE_TRUNC", len(args), 2)
    unit_fn, _ = args[0]
    val_fn, _ = args[1]

    def _call(ctx):
        unit, value = unit_fn(ctx), val_fn(ctx)
        if unit is None or value is None:
            return None
        if not isinstance(value, (datetime.date, datetime.datetime)):
            legacy_fn, _ = DATE_FUNCTIONS["DATE_TRUNC"](args)
            return legacy_fn(ctx)
        dt = _to_datetime(value, "DATE_TRUNC")
        u = str(unit).lower()
        base = dt.replace(minute=0, second=0, microsecond=0)
        if u == "year":
            return base.replace(month=1, day=1, hour=0)
        if u == "quarter":
            return base.replace(month=((dt.month - 1) // 3) * 3 + 1, day=1, hour=0)
        if u == "month":
            return base.replace(day=1, hour=0)
        if u == "week":
            return (base - datetime.timedelta(days=dt.weekday())).replace(hour=0)
        if u == "day":
            return base.replace(hour=0)
        if u == "hour":
            return base
        if u == "minute":
            return dt.replace(second=0, microsecond=0)
        if u == "second":
            return dt.replace(microsecond=0)
        raise BinderError(f"DATE_TRUNC 不支持的粒度 {unit!r}")

    return _call, TypeSpec(DataType.TIMESTAMP)


def _date_diff_dt(args):
    if len(args) != 3:
        _scalar_error("DATE_DIFF", len(args), 3)
    unit_fn, _ = args[0]
    a_fn, _ = args[1]
    b_fn, _ = args[2]

    def _call(ctx):
        unit, a, b = unit_fn(ctx), a_fn(ctx), b_fn(ctx)
        if unit is None or a is None or b is None:
            return None
        if not isinstance(a, (datetime.date, datetime.datetime)) or not isinstance(
            b, (datetime.date, datetime.datetime)
        ):
            legacy_fn, _ = DATE_FUNCTIONS["DATE_DIFF"](args)
            return legacy_fn(ctx)
        a, b = _to_datetime(a, "DATE_DIFF"), _to_datetime(b, "DATE_DIFF")
        u = str(unit).lower()
        if u == "day":
            return (b - a).days
        if u == "week":
            return (b - a).days // 7
        if u == "month":
            return (b.year - a.year) * 12 + (b.month - a.month)
        if u == "year":
            return b.year - a.year
        if u == "hour":
            return int((b - a).total_seconds() // 3600)
        if u == "minute":
            return int((b - a).total_seconds() // 60)
        if u == "second":
            return int((b - a).total_seconds())
        raise BinderError(f"DATE_DIFF 不支持的粒度 {unit!r}")

    return _call, _INT_TYPE


def _date_add_dt(args):
    if len(args) == 2:
        val_fn, _ = args[0]
        iv_fn, _ = args[1]

        def _call(ctx):
            value, raw = val_fn(ctx), iv_fn(ctx)
            if value is None or raw is None:
                return None
            iv = _as_interval(raw)
            if iv is None:
                raise BinderError("DATE_ADD 的第二个参数必须是 INTERVAL")
            return _apply_interval(_to_datetime(value, "DATE_ADD"), iv)

        return _call, TypeSpec(DataType.TIMESTAMP)
    if len(args) != 3:
        _scalar_error("DATE_ADD", len(args), 3)
    unit_fn, _ = args[0]
    n_fn, _ = args[1]
    val_fn, _ = args[2]

    def _call(ctx):
        unit, n, value = unit_fn(ctx), n_fn(ctx), val_fn(ctx)
        if unit is None or n is None or value is None:
            return None
        if not isinstance(value, (datetime.date, datetime.datetime)):
            legacy_fn, _ = DATE_FUNCTIONS["DATE_ADD"](args)
            return legacy_fn(ctx)
        n = _int_arg(n, "DATE_ADD")
        dt = _to_datetime(value, "DATE_ADD")
        u = str(unit).lower()
        if u == "day":
            return dt + datetime.timedelta(days=n)
        if u == "week":
            return dt + datetime.timedelta(weeks=n)
        if u == "hour":
            return dt + datetime.timedelta(hours=n)
        if u == "minute":
            return dt + datetime.timedelta(minutes=n)
        if u == "second":
            return dt + datetime.timedelta(seconds=n)
        if u == "month":
            total = (dt.year * 12 + dt.month - 1) + n
            year, month = divmod(total, 12)
            return dt.replace(year=year, month=month + 1)
        if u == "year":
            return dt.replace(year=dt.year + n)
        raise BinderError(f"DATE_ADD 不支持的粒度 {unit!r}")

    return _call, TypeSpec(DataType.TIMESTAMP)


def _strptime(args):
    if len(args) != 2:
        _scalar_error("STRPTIME", len(args), 2)
    s_fn, _ = args[0]
    fmt_fn, _ = args[1]

    def _call(ctx):
        s, fmt = s_fn(ctx), fmt_fn(ctx)
        if s is None or fmt is None:
            return None
        return datetime.datetime.strptime(str(s), str(fmt))

    return _call, TypeSpec(DataType.TIMESTAMP)


def _strftime(args):
    if len(args) != 2:
        _scalar_error("STRFTIME", len(args), 2)
    val_fn, _ = args[0]
    fmt_fn, _ = args[1]

    def _call(ctx):
        value, fmt = val_fn(ctx), fmt_fn(ctx)
        if value is None or fmt is None:
            return None
        return _to_datetime(value, "STRFTIME").strftime(str(fmt))

    return _call, _TEXT_TYPE


def _make_date(args):
    if len(args) != 3:
        _scalar_error("MAKE_DATE", len(args), 3)
    fns = [fn for fn, _ in args]

    def _call(ctx):
        vals = [fn(ctx) for fn in fns]
        if any(v is None for v in vals):
            return None
        return datetime.date(*(_int_arg(v, "MAKE_DATE") for v in vals))

    return _call, TypeSpec(DataType.DATE)


def _make_timestamp(args):
    if len(args) != 6:
        _scalar_error("MAKE_TIMESTAMP", len(args), 6)
    fns = [fn for fn, _ in args]

    def _call(ctx):
        vals = [fn(ctx) for fn in fns]
        if any(v is None for v in vals):
            return None
        return datetime.datetime(*(_int_arg(v, "MAKE_TIMESTAMP") for v in vals))

    return _call, TypeSpec(DataType.TIMESTAMP)


def _array_value(args):
    fns = [fn for fn, _ in args]
    return (lambda ctx: tuple(fn(ctx) for fn in fns)), TypeSpec(
        DataType.TEXT, element=_combine_types([t for _, t in args])
    )


def _typeof(args):
    if len(args) != 1:
        _scalar_error("TYPEOF", len(args), 1)
    val_fn, _ = args[0]

    def _call(ctx):
        v = val_fn(ctx)
        if v is None:
            return "SQLNULL"
        if isinstance(v, bool):
            return "BOOLEAN"
        if isinstance(v, int):
            return "INTEGER"
        if isinstance(v, float):
            return "DOUBLE"
        if isinstance(v, (list, tuple)):
            return "INTEGER[]"
        return "VARCHAR"

    return _call, _TEXT_TYPE


def _array_reverse_sort(args):
    if len(args) not in (1, 2):
        _scalar_error("ARRAY_REVERSE_SORT", len(args), "1 或 2")
    seq_fn, _ = args[0]

    def _call(ctx):
        seq = seq_fn(ctx)
        if seq is None:
            return None
        seq = _require_list(seq, "ARRAY_REVERSE_SORT")
        return sorted(
            seq,
            key=lambda v: (v is None, v if v is not None else 0),
            reverse=True,
        )

    return _call, TypeSpec(DataType.TEXT, element=TypeSpec(DataType.TEXT))


def _list_zip(args):
    if len(args) < 2:
        _scalar_error("LIST_ZIP", len(args), "至少 2")
    fns = [fn for fn, _ in args]

    def _call(ctx):
        seqs = [fn(ctx) for fn in fns]
        if any(seq is None for seq in seqs):
            return None
        seqs = [_require_list(seq, "LIST_ZIP") for seq in seqs]
        return [tuple(row) for row in zip(*seqs)]

    return _call, TypeSpec(DataType.TEXT, element=TypeSpec(DataType.TEXT))


def _nullif(args):
    if len(args) != 2:
        raise TypeMismatchError("NULLIF 需要 2 个参数")
    (a_fn, a_type), (b_fn, b_type) = args
    try:
        result_type = common_type(a_type, b_type)
    except TypeMismatchError as exc:
        raise TypeMismatchError("NULLIF 的参数类型必须兼容",
                                detail=f"{a_type.sql} 与 {b_type.sql}") from exc

    def _call(ctx):
        a, b = a_fn(ctx), b_fn(ctx)
        if a is None or b is None:
            return a
        return None if a == b else a

    return _call, result_type


def _if(args):
    if len(args) != 3:
        _scalar_error("IF", len(args), 3)
    cond_fn, cond_type = args[0]
    if cond_type.kind != DataType.BOOLEAN and not cond_type.unknown:
        if cond_type.kind in (DataType.INT, DataType.BIGINT):
            test = lambda ctx: _int_arg(cond_fn(ctx), "IF") != 0
        else:
            raise TypeMismatchError("IF 的条件必须是布尔值")
    else:
        test = _bool_test(cond_fn)
    true_fn, true_type = args[1]
    false_fn, false_type = args[2]
    result_type = _merge_branch_types(true_type, false_type) or TypeSpec(DataType.TEXT)

    def _call(ctx):
        return true_fn(ctx) if test(ctx) else false_fn(ctx)

    return _call, result_type


def _extremum(name: str, pick):
    def build(args):
        if len(args) < 2:
            raise TypeMismatchError(f"{name} 至少需要 2 个参数")
        fns = []
        result_type = args[0][1]
        for fn, spec in args:
            try:
                result_type = common_type(result_type, spec)
            except TypeMismatchError as exc:
                raise TypeMismatchError(
                    f"{name} 的参数类型必须兼容",
                    detail=f"{result_type.sql} 与 {spec.sql}",
                ) from exc
            fns.append(fn)

        def _call(ctx):
            values = [v for v in (f(ctx) for f in fns) if v is not None]
            return pick(values) if values else None

        return _call, result_type

    return build


def _log(args):
    """LOG(x) 为常用对数；LOG(base, x) 为指定底对数（对齐 DuckDB/PostgreSQL）。"""
    if not (1 <= len(args) <= 2):
        raise TypeMismatchError("LOG 需要 1-2 个参数 (x 或 base, x)")
    for _, spec in args:
        if not spec.is_numeric:
            raise TypeMismatchError("LOG 需要数值参数")
    fns = [fn for fn, _ in args]

    def _call(ctx):
        values = [fn(ctx) for fn in fns]
        if any(v is None for v in values):
            return None
        try:
            if len(values) == 1:
                return math.log10(values[0])
            base, value = values
            if base <= 0 or base == 1 or value <= 0:
                raise ValueError("对数的底必须 > 0 且 != 1，真数必须 > 0")
            return math.log(value) / math.log(base)
        except (ValueError, OverflowError, ZeroDivisionError, TypeError) as exc:
            raise TypeMismatchError("LOG 参数超出定义域", detail=str(exc)) from exc

    return _call, _FLOAT_TYPE


def _trunc(args):
    """TRUNC(x[, digits])：向零方向截断到指定小数位（对齐 DuckDB）。"""
    if not (1 <= len(args) <= 2):
        raise TypeMismatchError("TRUNC 需要 1-2 个参数 (x[, digits])")
    for _, spec in args:
        if not spec.is_numeric:
            raise TypeMismatchError("TRUNC 需要数值参数")
    fns = [fn for fn, _ in args]

    def _call(ctx):
        from decimal import Decimal, ROUND_DOWN

        values = [fn(ctx) for fn in fns]
        if any(v is None for v in values):
            return None
        value = values[0]
        digits = values[1] if len(values) == 2 else 0
        try:
            if digits != int(digits):
                raise ValueError("TRUNC 的小数位数必须是整数")
            quantum = Decimal(1).scaleb(-int(digits))
            return float(Decimal(str(value)).quantize(quantum, rounding=ROUND_DOWN))
        except (ValueError, OverflowError, TypeError) as exc:
            raise TypeMismatchError("TRUNC 参数超出定义域", detail=str(exc)) from exc

    return _call, _FLOAT_TYPE


def _scalar_error(name: str, actual: int, expected: int):
    raise TypeMismatchError(f"{name} 需要 {expected} 个参数", detail=f"实际 {actual} 个")


def _list_length(args):
    if len(args) != 1:
        _scalar_error("LENGTH/CARDINALITY", len(args), 1)
    fn, _ = args[0]

    def _call(ctx):
        v = fn(ctx)
        if v is None:
            return None
        if isinstance(v, (list, tuple)):
            return len(v)
        return len(str(v))

    return _call, _INT_TYPE


class _LambdaValue:
    """编译后的 lambda：参数名 + 已编译表达式体。"""

    def __init__(self, params, body_fn, body_type):
        self.params = tuple(p.lower() for p in params)
        self.body_fn = body_fn
        self.body_type = body_type


def _lambda_context(ctx, params, values):
    return EvalContext(ctx.row, ctx.aggs, ctx.parent, locals=dict(zip(params, values)))


def _list_lambda(name: str, *, arity, reduce: bool = False, filter_: bool = False):
    def _make(args):
        if arity == "2or3":
            if len(args) not in (2, 3):
                _scalar_error(name, len(args), "2 或 3")
        elif len(args) != arity:
            _scalar_error(name, len(args), arity)
        seq_fn, _ = args[0]
        lmb, _ = args[1]
        if not isinstance(lmb, _LambdaValue):
            raise TypeMismatchError(f"{name} 的第二个参数必须是 lambda")
        if reduce:
            if len(lmb.params) != 2:
                raise BinderError(f"{name} 的 lambda 需要 2 个参数")
        elif len(lmb.params) not in (1, 2):
            raise BinderError(f"{name} 的 lambda 需要 1 或 2 个参数")
        init_fn = args[2][0] if len(args) == 3 else None

        def _call(ctx):
            seq = seq_fn(ctx)
            if seq is None:
                return None
            if not isinstance(seq, (list, tuple)):
                raise TypeMismatchError(f"{name} 的第一个参数必须是列表")
            if reduce:
                if init_fn is not None:
                    acc, items = init_fn(ctx), seq
                else:
                    if not seq:
                        raise BinderError("LIST_REDUCE 不能对空列表归约")
                    acc, items = seq[0], seq[1:]
                for item in items:
                    acc = lmb.body_fn(_lambda_context(ctx, lmb.params, (acc, item)))
                return acc
            out = []
            for idx, item in enumerate(seq, 1):
                values = (item, idx) if len(lmb.params) == 2 else (item,)
                val = lmb.body_fn(_lambda_context(ctx, lmb.params, values))
                if filter_:
                    if val is not None and bool(val):
                        out.append(item)
                else:
                    out.append(val)
            return out

        return _call, TypeSpec(DataType.TEXT, element=_TEXT_TYPE)

    return _make


def _combine_types(types) -> TypeSpec:
    """把列表元素的编译期类型合并为一个：忽略未知 NULL，数值按宽度提升，冲突退回 TEXT。"""
    result: Optional[TypeSpec] = None
    for typ in types:
        if typ.unknown:
            continue
        if result is None:
            result = typ
        elif result.kind == typ.kind:
            if result.kind == DataType.VARCHAR:
                result = TypeSpec(
                    DataType.VARCHAR,
                    max(result.length or 0, typ.length or 0),
                )
        elif result.kind.is_numeric and typ.kind.is_numeric:
            rank = {DataType.INT: 0, DataType.BIGINT: 1, DataType.FLOAT: 2}
            winner = result if rank[result.kind] >= rank[typ.kind] else typ
            result = TypeSpec(winner.kind)
        else:
            return TypeSpec(DataType.TEXT)
    return result or TypeSpec(DataType.TEXT)


def _list_value(args):
    fns = [fn for fn, _ in args]
    return (lambda ctx: [fn(ctx) for fn in fns]), TypeSpec(
        DataType.TEXT, element=_combine_types([t for _, t in args])
    )


def _list_contains(args):
    if len(args) != 2:
        _scalar_error("LIST_CONTAINS", len(args), 2)
    seq_fn, _ = args[0]
    item_fn, _ = args[1]

    def _call(ctx):
        seq, item = seq_fn(ctx), item_fn(ctx)
        if seq is None:
            return None
        if not isinstance(seq, (list, tuple)):
            raise TypeMismatchError("LIST_CONTAINS 的第一个参数必须是列表")
        if item is None:
            return False if not seq else None
        for v in seq:
            if v is not None and v == item:
                return True
        return False

    return _call, TypeSpec(DataType.BOOLEAN)


def _list_extract(args):
    if len(args) != 2:
        _scalar_error("LIST_EXTRACT", len(args), 2)
    seq_fn, seq_type = args[0]
    idx_fn, _ = args[1]

    def _call(ctx):
        seq, idx = seq_fn(ctx), idx_fn(ctx)
        if seq is None or idx is None:
            return None
        if isinstance(idx, bool) or not isinstance(idx, (int, float)):
            raise TypeMismatchError("LIST_EXTRACT 的下标必须是整数")
        if not isinstance(seq, (list, tuple)):
            raise TypeMismatchError("LIST_EXTRACT 的第一个参数必须是列表")
        i = int(idx)
        if i == 0:
            return None
        pos = i - 1 if i > 0 else i
        return seq[pos] if -len(seq) <= pos < len(seq) else None

    return _call, seq_type.element or TypeSpec(DataType.TEXT)


def _list_endpoint(name: str, index: int):
    def _make(args):
        if len(args) != 1:
            _scalar_error(name, len(args), 1)
        seq_fn, seq_type = args[0]

        def _call(ctx):
            seq = seq_fn(ctx)
            if seq is None:
                return None
            if not isinstance(seq, (list, tuple)):
                raise TypeMismatchError(f"{name} 的参数必须是列表")
            return seq[index] if -len(seq) <= index < len(seq) else None

        return _call, seq_type.element or TypeSpec(DataType.TEXT)

    return _make


def _list_concat(args):
    fns = [fn for fn, _ in args]
    elem = _combine_types([t.element for _, t in args if t.element is not None])

    def _call(ctx):
        out = []
        seen = False
        for fn in fns:
            v = fn(ctx)
            if v is None:
                continue
            if not isinstance(v, (list, tuple)):
                raise TypeMismatchError("LIST_CONCAT 的参数必须是列表")
            seen = True
            out.extend(v)
        return out if seen else None

    return _call, TypeSpec(DataType.TEXT, element=elem)


def _require_list(value, name):
    if not isinstance(value, (list, tuple)):
        raise TypeMismatchError(f"{name} 的第一个参数必须是列表")
    return value


def _list_sort(args):
    if len(args) not in (1, 2):
        _scalar_error("LIST_SORT", len(args), 1)
    seq_fn, seq_type = args[0]
    direction_fn = args[1][0] if len(args) == 2 else None

    def _call(ctx):
        seq = seq_fn(ctx)
        if seq is None:
            return None
        order = "ASC" if direction_fn is None else _text_arg(direction_fn(ctx), "LIST_SORT").upper()
        if order not in ("ASC", "DESC"):
            raise TypeMismatchError("LIST_SORT 的第二参数必须是 ASC 或 DESC")
        result = sorted(
            _require_list(seq, "LIST_SORT"),
            key=lambda v: (
                v is None,
                0 if isinstance(v, (int, float)) and not isinstance(v, bool) else 1,
                v if isinstance(v, (int, float)) and not isinstance(v, bool) else str(v),
            ),
            reverse=order == "DESC",
        )
        if order == "DESC":
            # NULL 永远排在最后，DESC 时不能随 reverse 翻到最前
            non_null = [v for v in result if v is not None]
            result = non_null + [None] * (len(result) - len(non_null))
        return result

    return _call, TypeSpec(DataType.TEXT, element=seq_type.element)


def _list_reverse(args):
    if len(args) != 1:
        _scalar_error("LIST_REVERSE", len(args), 1)
    seq_fn, seq_type = args[0]

    def _call(ctx):
        seq = seq_fn(ctx)
        if seq is None:
            return None
        return list(reversed(_require_list(seq, "LIST_REVERSE")))

    return _call, TypeSpec(DataType.TEXT, element=seq_type.element)


def _list_distinct(args):
    if len(args) != 1:
        _scalar_error("LIST_DISTINCT", len(args), 1)
    seq_fn, seq_type = args[0]

    def _call(ctx):
        seq = seq_fn(ctx)
        if seq is None:
            return None
        out = []
        for v in _require_list(seq, "LIST_DISTINCT"):
            if v is not None and not any(v == seen for seen in out):
                out.append(v)
        return out

    return _call, TypeSpec(DataType.TEXT, element=seq_type.element)


def _list_slice(args):
    if len(args) != 3:
        _scalar_error("LIST_SLICE", len(args), 3)
    seq_fn, seq_type = args[0]
    start_fn, _ = args[1]
    end_fn, _ = args[2]

    def _call(ctx):
        seq, start, end = seq_fn(ctx), start_fn(ctx), end_fn(ctx)
        if seq is None or start is None or end is None:
            return None
        seq = _require_list(seq, "LIST_SLICE")
        if any(isinstance(x, bool) or not isinstance(x, int) for x in (start, end)):
            raise TypeMismatchError("LIST_SLICE 的边界必须是整数")
        n = len(seq)
        low = n + start + 1 if start < 0 else start
        high = n + end + 1 if end < 0 else end
        low, high = max(1, low), min(n, high)
        return list(seq[low - 1 : high]) if low <= high else []

    return _call, TypeSpec(DataType.TEXT, element=seq_type.element)


def _list_append(args):
    if len(args) != 2:
        _scalar_error("LIST_APPEND", len(args), 2)
    seq_fn, seq_type = args[0]
    item_fn, item_type = args[1]
    elem = _combine_types([t for t in (seq_type.element, item_type) if t is not None])

    def _call(ctx):
        seq, item = seq_fn(ctx), item_fn(ctx)
        if seq is None:
            return [item]
        return [*seq, item]

    return _call, TypeSpec(DataType.TEXT, element=elem)


def _list_prepend(args):
    if len(args) != 2:
        _scalar_error("LIST_PREPEND", len(args), 2)
    item_fn, item_type = args[0]
    seq_fn, seq_type = args[1]
    elem = _combine_types([t for t in (item_type, seq_type.element) if t is not None])

    def _call(ctx):
        item, seq = item_fn(ctx), seq_fn(ctx)
        if seq is None:
            return [item]
        return [item, *seq]

    return _call, TypeSpec(DataType.TEXT, element=elem)


def _list_position(args):
    if len(args) != 2:
        _scalar_error("LIST_POSITION", len(args), 2)
    seq_fn, _ = args[0]
    item_fn, _ = args[1]

    def _call(ctx):
        seq, item = seq_fn(ctx), item_fn(ctx)
        if seq is None:
            return None
        seq = _require_list(seq, "LIST_POSITION")
        for pos, value in enumerate(seq, 1):
            if value == item and isinstance(value, bool) == isinstance(item, bool):
                return pos
        return None

    return _call, _INT_TYPE


def _array_pop(args, from_front: bool):
    name = "ARRAY_POP_FRONT" if from_front else "ARRAY_POP_BACK"
    if len(args) != 1:
        _scalar_error(name, len(args), 1)
    seq_fn, seq_type = args[0]

    def _call(ctx):
        seq = seq_fn(ctx)
        if seq is None:
            return None
        seq = _require_list(seq, name)
        return list(seq[1:]) if from_front else list(seq[:-1])

    return _call, TypeSpec(DataType.TEXT, element=seq_type.element)


def _array_push_front(args):
    if len(args) != 2:
        _scalar_error("ARRAY_PUSH_FRONT", len(args), 2)
    seq_fn, seq_type = args[0]
    item_fn, item_type = args[1]
    elem = _combine_types([t for t in (seq_type.element, item_type) if t is not None])

    def _call(ctx):
        seq, item = seq_fn(ctx), item_fn(ctx)
        if seq is None:
            return [item]
        return [item, *_require_list(seq, "ARRAY_PUSH_FRONT")]

    return _call, TypeSpec(DataType.TEXT, element=elem)


def _regex_compile(pattern: str, name: str, options: str = ""):
    flags = 0
    for ch in options:
        if ch == "i":
            flags |= re.IGNORECASE
        elif ch == "s":
            flags |= re.DOTALL
        elif ch == "m":
            flags |= re.MULTILINE
        elif ch == "g":
            continue
        else:
            raise BinderError(f"{name} 不支持正则选项 '{ch}'")
    try:
        return re.compile(pattern, flags)
    except re.error as exc:
        raise BinderError(f"{name} 的正则模式无效: {exc}") from exc


def _regex_matches(args, full: bool):
    name = "REGEXP_FULL_MATCH" if full else "REGEXP_MATCHES"
    if len(args) != 2:
        _scalar_error(name, len(args), 2)
    str_fn, _ = args[0]
    pat_fn, _ = args[1]

    def _call(ctx):
        s, pattern = str_fn(ctx), pat_fn(ctx)
        if s is None or pattern is None:
            return None
        rx = _regex_compile(str(pattern), name)
        return bool(rx.fullmatch(str(s))) if full else bool(rx.search(str(s)))

    return _call, TypeSpec(DataType.BOOLEAN)


def _regex_extract(args):
    if len(args) not in (2, 3):
        _scalar_error("REGEXP_EXTRACT", len(args), "2 或 3")
    str_fn, _ = args[0]
    pat_fn, _ = args[1]
    group_fn = args[2][0] if len(args) == 3 else None

    def _call(ctx):
        s, pattern = str_fn(ctx), pat_fn(ctx)
        if s is None or pattern is None:
            return None
        group = 0 if group_fn is None else group_fn(ctx)
        if group is None:
            return None
        if isinstance(group, bool) or not isinstance(group, int) or group < 0:
            raise TypeMismatchError("REGEXP_EXTRACT 的分组编号必须是非负整数")
        rx = _regex_compile(str(pattern), "REGEXP_EXTRACT")
        m = rx.search(str(s))
        if m is None or group > rx.groups:
            return ""
        return m.group(group) or ""

    return _call, TypeSpec(DataType.TEXT)


def _regex_replace(args):
    if len(args) not in (3, 4):
        _scalar_error("REGEXP_REPLACE", len(args), "3 或 4")
    str_fn, _ = args[0]
    pat_fn, _ = args[1]
    repl_fn, _ = args[2]
    opt_fn = args[3][0] if len(args) == 4 else None

    def _call(ctx):
        s, pattern, repl = str_fn(ctx), pat_fn(ctx), repl_fn(ctx)
        if s is None or pattern is None or repl is None:
            return None
        options = "" if opt_fn is None else opt_fn(ctx)
        if options is None:
            return None
        rx = _regex_compile(str(pattern), "REGEXP_REPLACE", str(options))
        count = 0 if "g" in str(options) else 1
        try:
            return rx.sub(str(repl), str(s), count=count)
        except re.error as exc:
            raise BinderError(f"REGEXP_REPLACE 的替换串无效: {exc}") from exc

    return _call, TypeSpec(DataType.TEXT)


def _regex_extract_all(args):
    if len(args) != 2:
        _scalar_error("REGEXP_EXTRACT_ALL", len(args), 2)
    str_fn, _ = args[0]
    pat_fn, _ = args[1]

    def _call(ctx):
        s, pattern = str_fn(ctx), pat_fn(ctx)
        if s is None or pattern is None:
            return None
        rx = _regex_compile(str(pattern), "REGEXP_EXTRACT_ALL")
        return [m.group(0) or "" for m in rx.finditer(str(s))]

    return _call, TypeSpec(DataType.TEXT, element=TypeSpec(DataType.TEXT))


def _regex_split(args, literal: bool):
    name = "STRING_SPLIT" if literal else "REGEXP_SPLIT_TO_ARRAY"
    if len(args) != 2:
        _scalar_error(name, len(args), 2)
    str_fn, _ = args[0]
    sep_fn, _ = args[1]

    def _call(ctx):
        s, sep = str_fn(ctx), sep_fn(ctx)
        if s is None or sep is None:
            return None
        if literal:
            return str(s).split(str(sep))
        return _regex_compile(str(sep), name).split(str(s))

    return _call, TypeSpec(DataType.TEXT, element=TypeSpec(DataType.TEXT))


def _array_to_string(args):
    if len(args) != 2:
        _scalar_error("ARRAY_TO_STRING", len(args), 2)
    seq_fn, seq_type = args[0]
    sep_fn, _ = args[1]

    def _call(ctx):
        seq, sep = seq_fn(ctx), sep_fn(ctx)
        if seq is None or sep is None:
            return None
        if not isinstance(seq, (list, tuple)):
            raise TypeMismatchError("ARRAY_TO_STRING 的第一个参数必须是列表")
        return str(sep).join("" if v is None else str(v) for v in seq if v is not None)

    return _call, TypeSpec(DataType.TEXT)


def _list_aggregate(args):
    if len(args) != 2:
        _scalar_error("LIST_AGGREGATE", len(args), 2)
    seq_fn, seq_type = args[0]
    name_fn, _ = args[1]
    elem = seq_type.element or TypeSpec(DataType.TEXT)

    def _call(ctx):
        seq, op = seq_fn(ctx), name_fn(ctx)
        if seq is None or op is None:
            return None
        if not isinstance(seq, (list, tuple)):
            raise TypeMismatchError("LIST_AGGREGATE 的第一个参数必须是列表")
        values = [v for v in seq if v is not None]
        name = str(op).lower()
        if name == "count":
            return len(values)
        if name == "sum":
            return sum(values) if values else None
        if name == "avg":
            return sum(values) / len(values) if values else None
        if name == "min":
            return min(values) if values else None
        if name == "max":
            return max(values) if values else None
        raise BinderError(f"LIST_AGGREGATE 不支持聚合函数 {op}")

    return _call, elem


_SCALAR_FUNCTIONS.update({
    "SQRT": _numeric("SQRT", math.sqrt, _FLOAT_TYPE),
    "LN": _numeric("LN", math.log, _FLOAT_TYPE),
    "LOG": _log,
    "LOG10": _numeric("LOG10", math.log10, _FLOAT_TYPE),
    "EXP": _numeric("EXP", math.exp, _FLOAT_TYPE),
    "FLOOR": _numeric("FLOOR", lambda v: float(math.floor(v)), _FLOAT_TYPE),
    "CEIL": _numeric("CEIL", lambda v: float(math.ceil(v)), _FLOAT_TYPE),
    "CEILING": _numeric("CEILING", lambda v: float(math.ceil(v)), _FLOAT_TYPE),
    "SIGN": _numeric("SIGN", lambda v: (v > 0) - (v < 0), _INT_TYPE),
    "ROUND": _numeric("ROUND", _round_half_up, _FLOAT_TYPE, nargs=2, min_args=1),
    "TRUNC": _trunc,
    "MOD": _numeric("MOD", _sql_mod, _FLOAT_TYPE, nargs=2),
    "POWER": _numeric("POWER", lambda a, b: float(a ** b), _FLOAT_TYPE, nargs=2),
    "SUBSTR": _substr,
    "SUBSTRING": _substr,
    "REPLACE": _replace,
    "TRIM": _trim,
    "LTRIM": lambda args: _trim(args, "left"),
    "RTRIM": lambda args: _trim(args, "right"),
    "CONCAT": _concat,
    "CONCAT_WS": _concat_ws,
    "GENERATE_SERIES": _scalar_generate_series,
    "NULLIF": _nullif,
    "IF": _if,
    "GREATEST": _extremum("GREATEST", max),
    "LEAST": _extremum("LEAST", min),
    "LENGTH": lambda args: _list_length(args) if len(args) == 1 else _scalar_error(
        "LENGTH", len(args), 1
    ),
    "CARDINALITY": _list_length,
    "ARRAY_LENGTH": _list_length,
    "LEN": _list_length,
    "CURRENT_SCHEMA": lambda args: (lambda ctx: "main", _TEXT_TYPE),
    "LIST_TRANSFORM": _list_lambda("LIST_TRANSFORM", arity=2),
    "LIST_APPLY": _list_lambda("LIST_APPLY", arity=2),
    "LIST_FILTER": _list_lambda("LIST_FILTER", arity=2, filter_=True),
    "LIST_REDUCE": _list_lambda("LIST_REDUCE", arity="2or3", reduce=True),
    "LIST_VALUE": _list_value,
    "LIST_CONTAINS": _list_contains,
    "LIST_EXTRACT": _list_extract,
    "LIST_FIRST": _list_endpoint("LIST_FIRST", 0),
    "LIST_LAST": _list_endpoint("LIST_LAST", -1),
    "LIST_CONCAT": _list_concat,
    "LIST_SORT": _list_sort,
    "LIST_REVERSE": _list_reverse,
    "LIST_DISTINCT": _list_distinct,
    "LIST_SLICE": _list_slice,
    "LIST_APPEND": _list_append,
    "LIST_PREPEND": _list_prepend,
    "LIST_POSITION": _list_position,
    "ARRAY_POP_BACK": lambda args: _array_pop(args, from_front=False),
    "ARRAY_POP_FRONT": lambda args: _array_pop(args, from_front=True),
    "ARRAY_PUSH_BACK": _list_append,
    "ARRAY_PUSH_FRONT": _array_push_front,
    "ARRAY_SLICE": _list_slice,
    "ARRAY_DISTINCT": _list_distinct,
    "REGEXP_MATCHES": lambda args: _regex_matches(args, full=False),
    "REGEXP_FULL_MATCH": lambda args: _regex_matches(args, full=True),
    "REGEXP_EXTRACT": _regex_extract,
    "REGEXP_REPLACE": _regex_replace,
    "REGEXP_EXTRACT_ALL": _regex_extract_all,
    "REGEXP_SPLIT_TO_ARRAY": lambda args: _regex_split(args, literal=False),
    "STRING_SPLIT": lambda args: _regex_split(args, literal=True),
    "ARRAY_TO_STRING": _array_to_string,
    "LIST_AGGREGATE": _list_aggregate,
})


def _text_arg(value, name: str) -> str:
    if not isinstance(value, str):
        raise TypeMismatchError(f"{name} 需要字符串参数")
    return value


def _int_arg(value, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeMismatchError(f"{name} 的索引/次数参数必须是整数")
    return value


def _split_part(args):
    if len(args) != 3:
        _scalar_error("SPLIT_PART", len(args), 3)
    s_fn, sep_fn, idx_fn = (a[0] for a in args)

    def _call(ctx):
        s, sep, idx = s_fn(ctx), sep_fn(ctx), idx_fn(ctx)
        if s is None or sep is None or idx is None:
            return None
        s, sep, idx = _text_arg(s, "SPLIT_PART"), _text_arg(sep, "SPLIT_PART"), _int_arg(idx, "SPLIT_PART")
        parts = list(s) if sep == "" else s.split(sep)
        if idx > 0:
            return parts[idx - 1] if idx <= len(parts) else ""
        if idx < 0:
            return parts[idx] if idx >= -len(parts) else ""
        return ""

    return _call, _TEXT_TYPE


def _string_split_regex(args):
    if len(args) != 2:
        _scalar_error("STRING_SPLIT_REGEX", len(args), 2)
    s_fn, pat_fn = (a[0] for a in args)

    def _call(ctx):
        s, pat = s_fn(ctx), pat_fn(ctx)
        if s is None:
            return None
        s = _text_arg(s, "STRING_SPLIT_REGEX")
        if pat is None:
            return [s]
        rx = _regex_compile(_text_arg(pat, "STRING_SPLIT_REGEX"), "STRING_SPLIT_REGEX")
        return rx.split(s)

    return _call, TypeSpec(DataType.TEXT, element=_TEXT_TYPE)


def _string_predicate(name: str, fn):
    def _make(args):
        if len(args) != 2:
            _scalar_error(name, len(args), 2)
        a_fn, b_fn = (a[0] for a in args)

        def _call(ctx):
            a, b = a_fn(ctx), b_fn(ctx)
            if a is None or b is None:
                return None
            return fn(_text_arg(a, name), _text_arg(b, name))

        return _call, TypeSpec(DataType.BOOLEAN)

    return _make


def _str_slice_fun(name: str, is_left: bool):
    def _make(args):
        if len(args) != 2:
            _scalar_error(name, len(args), 2)
        s_fn, n_fn = (a[0] for a in args)

        def _call(ctx):
            s, n = s_fn(ctx), n_fn(ctx)
            if s is None or n is None:
                return None
            s, n = _text_arg(s, name), _int_arg(n, name)
            size = len(s)
            if is_left:
                return "" if n <= -size else s[:max(0, min(size, size + n if n < 0 else n))]
            if n == 0:
                return ""
            return s[-n:] if n > 0 else s[min(size, -n):]

        return _call, _TEXT_TYPE

    return _make


def _repeat(args):
    if len(args) != 2:
        _scalar_error("REPEAT", len(args), 2)
    s_fn, n_fn = (a[0] for a in args)

    def _call(ctx):
        s, n = s_fn(ctx), n_fn(ctx)
        if s is None or n is None:
            return None
        s, n = _text_arg(s, "REPEAT"), _int_arg(n, "REPEAT")
        return s * n if n > 0 else ""

    return _call, _TEXT_TYPE


def _pad(args, left: bool):
    name = "LPAD" if left else "RPAD"
    if len(args) not in (2, 3):
        _scalar_error(name, len(args), 2)
    s_fn, n_fn = (a[0] for a in args[:2])
    fill_fn = args[2][0] if len(args) == 3 else None

    def _call(ctx):
        s, n = s_fn(ctx), n_fn(ctx)
        if s is None or n is None:
            return None
        s = _text_arg(s, name)
        n = _int_arg(n, name)
        if n <= 0:
            return ""
        if n <= len(s):
            return s[:n]
        fill = " " if fill_fn is None else _text_arg(fill_fn(ctx), name)
        need = n - len(s)
        if not fill:
            raise TypeMismatchError(f"Insufficient padding in {name}")
        pad = (fill * ((need + len(fill) - 1) // len(fill)))[:need]
        return pad + s if left else s + pad

    return _call, _TEXT_TYPE


def _reverse(args):
    if len(args) != 1:
        _scalar_error("REVERSE", len(args), 1)
    s_fn = args[0][0]

    def _call(ctx):
        s = s_fn(ctx)
        return None if s is None else _text_arg(s, "REVERSE")[::-1]

    return _call, _TEXT_TYPE


def _instr(args):
    if len(args) != 2:
        _scalar_error("INSTR", len(args), 2)
    s_fn, sub_fn = (a[0] for a in args)

    def _call(ctx):
        s, sub = s_fn(ctx), sub_fn(ctx)
        if s is None or sub is None:
            return None
        s, sub = _text_arg(s, "INSTR"), _text_arg(sub, "INSTR")
        return 1 if sub == "" else s.find(sub) + 1

    return _call, _INT_TYPE


def _hash(name: str, algo: str):
    def _make(args):
        if len(args) != 1:
            _scalar_error(name, len(args), 1)
        s_fn = args[0][0]

        def _call(ctx):
            s = s_fn(ctx)
            if s is None:
                return None
            return hashlib.new(algo, _text_arg(s, name).encode("utf-8")).hexdigest()

        return _call, _TEXT_TYPE

    return _make


def _list_agg_shortcut(name: str, fn, result_type: TypeSpec | None = None):
    def _make(args):
        if len(args) != 1:
            _scalar_error(name, len(args), 1)
        seq_fn, seq_type = args[0]
        elem = seq_type.element or TypeSpec(DataType.TEXT)
        out_type = result_type or elem

        def _call(ctx):
            seq = seq_fn(ctx)
            if seq is None:
                return None
            if not isinstance(seq, (list, tuple)):
                raise TypeMismatchError(f"{name} 的参数必须是列表")
            values = [v for v in seq if v is not None]
            if not values:
                return None
            if name in ("LIST_SUM", "LIST_AVG"):
                if any(isinstance(v, bool) or not isinstance(v, (int, float)) for v in values):
                    raise TypeMismatchError(f"{name} 需要数值列表")
            try:
                return fn(values)
            except TypeError as exc:
                raise TypeMismatchError(f"{name} 的元素类型不兼容") from exc

        return _call, out_type

    return _make


def _ifnull(args):
    if len(args) != 2:
        _scalar_error("IFNULL", len(args), 2)
    return _coalesce(args)


_SCALAR_FUNCTIONS.update({
    "SPLIT_PART": _split_part,
    "STRING_SPLIT_REGEX": _string_split_regex,
    "CONTAINS": _string_predicate("CONTAINS", lambda a, b: b in a),
    "STARTS_WITH": _string_predicate("STARTS_WITH", lambda a, b: a.startswith(b)),
    "ENDS_WITH": _string_predicate("ENDS_WITH", lambda a, b: a.endswith(b)),
    "LEFT": _str_slice_fun("LEFT", is_left=True),
    "RIGHT": _str_slice_fun("RIGHT", is_left=False),
    "REPEAT": _repeat,
    "LPAD": lambda args: _pad(args, True),
    "RPAD": lambda args: _pad(args, False),
    "REVERSE": _reverse,
    "INSTR": _instr,
    "STRPOS": _instr,
    "MD5": _hash("MD5", "md5"),
    "SHA256": _hash("SHA256", "sha256"),
    "SHA1": _hash("SHA1", "sha1"),
    "LIST_SUM": _list_agg_shortcut("LIST_SUM", sum),
    "LIST_ANY_VALUE": _list_agg_shortcut("LIST_ANY_VALUE", lambda v: v[0]),
    "LIST_AVG": _list_agg_shortcut("LIST_AVG", lambda v: sum(v) / len(v), _FLOAT_TYPE),
    "LIST_MIN": _list_agg_shortcut("LIST_MIN", min),
    "LIST_MAX": _list_agg_shortcut("LIST_MAX", max),
    "IFNULL": _ifnull,
    "ARRAY_CAT": _list_concat,
    "ARRAY_CONCAT": _list_concat,
    "LIST_CAT": _list_concat,
    "ARRAY_CONTAINS": _list_contains,
    "ARRAY_HAS": _list_contains,
    "LIST_HAS": _list_contains,
    "ARRAY_EXTRACT": _list_extract,
    "LIST_ELEMENT": _list_extract,
    "ARRAY_POSITION": _list_position,
    "LIST_INDEXOF": _list_position,
    "ARRAY_REVERSE": _list_reverse,
    "ARRAY_SORT": _list_sort,
    "ARRAY_REVERSE_SORT": _array_reverse_sort,
    "ARRAY_UNIQUE": _list_distinct,
    "LIST_UNIQUE": _list_distinct,
    "ARRAY_VALUE": _array_value,
    "MAP": _map,
    "ROW": _row,
    "STRUCT_EXTRACT": _struct_extract,
    "MAP_KEYS": _map_keys,
    "MAP_VALUES": _map_values,
    "MAP_ENTRIES": _map_entries,
    "DATE_PART": _date_part,
    "STRPTIME": _strptime,
    "STRFTIME": _strftime,
    "MAKE_DATE": _make_date,
    "MAKE_TIMESTAMP": _make_timestamp,
    "YEAR": _date_field("YEAR"),
    "MONTH": _date_field("MONTH"),
    "DAY": _date_field("DAY"),
    "QUARTER": _date_field("QUARTER"),
    "DAYOFWEEK": _date_field("DAYOFWEEK"),
    "DAYOFYEAR": _date_field("DAYOFYEAR"),
    "WEEK": _date_field("WEEK"),
    "EPOCH": _date_field("EPOCH"),
    "TYPEOF": _typeof,
    "LIST_PACK": _list_value,
    "STR_SPLIT": lambda args: _regex_split(args, literal=True),
    "SPLIT": lambda args: _regex_split(args, literal=True),
    "STRING_TO_ARRAY": lambda args: _regex_split(args, literal=True),
    "STR_SPLIT_REGEX": _string_split_regex,
    "CHAR_LENGTH": _one_arg("CHAR_LENGTH", lambda v: len(str(v)), _INT_TYPE, require_str=True),
    "CHARACTER_LENGTH": _one_arg("CHARACTER_LENGTH", lambda v: len(str(v)), _INT_TYPE, require_str=True),
    "POW": _numeric("POW", lambda a, b: float(a ** b), _FLOAT_TYPE, nargs=2),
    "ASCII": _one_arg("ASCII", lambda v: ord(v[0]) if v else None, _INT_TYPE, require_str=True),
    "CHR": _one_arg("CHR", chr, _TEXT_TYPE),
    "TRANSLATE": _translate,
    "REGEXP_ESCAPE": _one_arg(
        "REGEXP_ESCAPE", lambda v: re.sub(r"([.\\+*?\[\]^$(){}|])", r"\\\1", v), _TEXT_TYPE
    ),
    "PI": lambda args: (lambda ctx: math.pi, _FLOAT_TYPE) if not args else _scalar_error("PI", len(args), 0),
    "DEGREES": _one_arg("DEGREES", math.degrees, _FLOAT_TYPE, require_num=True),
    "RADIANS": _one_arg("RADIANS", math.radians, _FLOAT_TYPE, require_num=True),
    "SIGNBIT": _one_arg("SIGNBIT", lambda v: math.copysign(1.0, float(v)) < 0, TypeSpec(DataType.BOOLEAN), require_num=True),
    "BIT_LENGTH": _one_arg("BIT_LENGTH", lambda v: len(v.encode("utf-8")) * 8, _INT_TYPE, require_str=True),
    "TO_BASE64": _one_arg("TO_BASE64", lambda v: base64.b64encode(v.encode("utf-8")).decode(), _TEXT_TYPE, require_str=True),
    "BASE64": _one_arg("BASE64", lambda v: base64.b64encode(v.encode("utf-8")).decode(), _TEXT_TYPE, require_str=True),
    "TO_HEX": _one_arg("TO_HEX", lambda v: v.encode("utf-8").hex(), _TEXT_TYPE, require_str=True),
    "HEX": _one_arg("HEX", lambda v: v.encode("utf-8").hex(), _TEXT_TYPE, require_str=True),
    "URL_ENCODE": _one_arg("URL_ENCODE", lambda v: urllib.parse.quote(v, safe=""), _TEXT_TYPE, require_str=True),
    "CONSTANT_OR_NULL": _constant_or_null,
    "LIST_ZIP": _list_zip,
    "ARRAY_ZIP": _list_zip,
})


# Allen 区间谓词：四个参数 (a_from, a_to, b_from, b_to) 表示半开区间
# [a_from, a_to) 与 [b_from, b_to)，对齐 SQL:2011 / Stratum 的 4-arg 形式。
# 任一参数为 NULL 时按三值逻辑返回 NULL。
_ALLEN_PREDICATES = {
    "OVERLAPS": lambda af, at, bf, bt: af < bt and bf < at,
    "EQUALS_PERIOD": lambda af, at, bf, bt: af == bf and at == bt,
    "CONTAINS_PERIOD": lambda af, at, bf, bt: af <= bf and at >= bt,
    "PRECEDES": lambda af, at, bf, bt: at <= bf,
    "STRICTLY_PRECEDES": lambda af, at, bf, bt: at < bf,
    "IMMEDIATELY_PRECEDES": lambda af, at, bf, bt: at == bf,
    "SUCCEEDS": lambda af, at, bf, bt: af >= bt,
    "STRICTLY_SUCCEEDS": lambda af, at, bf, bt: af > bt,
    "IMMEDIATELY_SUCCEEDS": lambda af, at, bf, bt: af == bt,
    "MEETS": lambda af, at, bf, bt: at == bf,
}


def _allen(name: str, pred):
    def build(args):
        if len(args) != 4:
            raise TypeMismatchError(f"{name} 需要 4 个参数 (a_from, a_to, b_from, b_to)")
        fns = []
        for fn, spec in args:
            if not spec.is_numeric:
                raise TypeMismatchError(f"{name} 需要数值参数", detail=f"实际 {spec.sql}")
            fns.append(fn)

        def _call(ctx):
            values = [fn(ctx) for fn in fns]
            if any(v is None for v in values):
                return None
            return pred(*values)

        return _call, TypeSpec(DataType.BOOLEAN)

    return build


for _allen_name, _allen_pred in _ALLEN_PREDICATES.items():
    _SCALAR_FUNCTIONS[_allen_name] = _allen(_allen_name, _allen_pred)

_SCALAR_FUNCTIONS.update(DATE_FUNCTIONS)
# date/datetime 对象（DATE/TIMESTAMP 字面量）优先走 DuckDB 语义，旧微秒/字符串路径继续委托给 DATE_FUNCTIONS。
_SCALAR_FUNCTIONS.update(
    {
        "DATE_TRUNC": _date_trunc_dt,
        "DATE_DIFF": _date_diff_dt,
        "DATE_ADD": _date_add_dt,
    }
)


_DISPATCH = {
    RowValue: Binder._row_value,
    ListLiteral: Binder._list_literal,
    StructLiteral: Binder._struct_literal,
    TypedLiteral: Binder._typed_literal,
    IntervalLiteral: Binder._interval_literal,
    Subscript: Binder._subscript,
    Slice: Binder._slice,
    Unnest: Binder._unnest,
    GroupingIndicator: Binder._grouping_indicator,
    Literal: Binder._literal,
    ParamRef: Binder._param,
    ColumnRef: Binder._column,
    Star: Binder._star,
    UnaryOp: Binder._unary,
    BinaryOp: Binder._binary,
    IsNull: Binder._is_null,
    IsTruth: Binder._is_truth,
    IsDistinct: Binder._is_distinct,
    InList: Binder._in_list,
    InSubquery: Binder._in_subquery,
    QuantifiedComparison: Binder._quantified_comparison,
    Between: Binder._between,
    Like: Binder._like,
    FunctionCall: Binder._function,
    Lambda: Binder._lambda,
    Cast: Binder._cast,
    CaseWhen: Binder._case,
    ScalarSubquery: Binder._scalar_subquery,
    Exists: Binder._exists,
}


__all__ = [
    "Binder",
    "Schema",
    "SchemaColumn",
    "AggSpec",
    "AggregateAccumulatorGroup",
    "AGGREGATE_FUNCTIONS",
    "WINDOW_FUNCTIONS",
]


def _parse_window_frame(text: Optional[str], order_types: list) -> Optional[tuple]:
    """把 parser 规范化的 ``ROWS|RANGE BETWEEN <a> AND <b>`` 拆成边界元组。"""
    if text is None:
        return None
    if text.startswith("ROWS BETWEEN "):
        mode = "ROWS"
    elif text.startswith("RANGE BETWEEN "):
        mode = "RANGE"
    else:
        raise NotSupportedError(f"不支持的窗口帧: {text}")
    exclude = None
    if " EXCLUDE " in text:
        text, exclude_clause = text.rsplit(" EXCLUDE ", 1)
        exclude = {
            "CURRENT ROW": "current_row",
            "GROUP": "group",
            "TIES": "ties",
            "NO OTHERS": "no_others",
        }.get(exclude_clause)
        if exclude is None:
            raise NotSupportedError(f"不支持的窗口帧 EXCLUDE: {exclude_clause}")
    parts = text.split(" BETWEEN ", 1)[1].split(" AND ")
    if len(parts) != 2:
        raise NotSupportedError(f"不支持的窗口帧: {text}")
    bounds = []
    for part in parts:
        words = part.split()
        if words[:2] == ["UNBOUNDED", "PRECEDING"]:
            bounds.append(("unbounded_preceding", 0))
        elif words[:2] == ["UNBOUNDED", "FOLLOWING"]:
            bounds.append(("unbounded_following", 0))
        elif words[:2] == ["CURRENT", "ROW"]:
            bounds.append(("current", 0))
        elif len(words) == 2 and words[1] in ("PRECEDING", "FOLLOWING"):
            try:
                n = int(words[0]) if mode == "ROWS" else float(words[0])
            except ValueError:
                raise NotSupportedError(f"不支持的窗口帧: {text}") from None
            bounds.append((words[1].lower(), n))
        else:
            raise NotSupportedError(f"不支持的窗口帧: {text}")
    if mode == "RANGE":
        if any(kind in ("preceding", "following") for kind, _ in bounds):
            if len(order_types) != 1:
                raise NotSupportedError(
                    "RANGE <n> PRECEDING/FOLLOWING 要求 ORDER BY 恰好一列"
                )
            order_type = order_types[0]
            if not order_type.unknown and order_type.kind not in (DataType.INT, DataType.FLOAT):
                raise NotSupportedError("RANGE <n> PRECEDING/FOLLOWING 仅支持数值 ORDER BY 列")
    frame = (mode, bounds[0][0], bounds[0][1], bounds[1][0], bounds[1][1])
    if exclude is not None and exclude != "no_others":
        return (*frame, exclude)
    return frame


def _describe_window_call(call: WindowCall) -> str:
    """EXPLAIN 里一行窗口调用的摘要，例如 ``row_number()``。"""
    kind = call.kind.lower()
    if call.kind in WINDOW_RANKING:
        return f"{kind}()"
    if call.kind == "NTILE":
        return "ntile(?)"
    if call.kind in ("LAG", "LEAD"):
        return f"{kind}(?, {call.offset})"
    if call.kind in ("FIRST_VALUE", "LAST_VALUE"):
        return f"{kind}(?)"
    if call.kind == "NTH_VALUE":
        return f"{kind}(?, {call.offset})"
    return f"{kind}({'distinct ' if call.distinct else ''}?)"


def _hbo_node_label(node: PlanNode) -> str:
    """计划节点稳定标签：算子形状 + 表名/连接键，剥离 hash build 方向。"""
    desc = node.describe().split(" [build=")[0].split(" [sort=")[0]
    return desc[:160]
