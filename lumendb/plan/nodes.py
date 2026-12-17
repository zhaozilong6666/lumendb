"""执行计划节点。

采用最简单的火山模型节点定义：每个节点声明自己的"输出 schema"（列名 +
类型）+ 子节点，执行器按行迭代。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from contextvars import ContextVar
from typing import Any, Callable, Optional

from ..datatypes import TypeSpec
from .cost import CostEstimate


#: 当前正在执行的相关子查询的外层行。``_run_subquery`` 在求值一个子查询
#: 计划时设置它，计划里所有 ``EvalContext(row)`` 会通过 ``__post_init__``
#: 自动挂到同一个外层行上，从而让子查询里的外层列引用可以沿 parent 链取值。
_CURRENT_OUTER: ContextVar[Optional["EvalContext"]] = ContextVar(
    "lumendb_current_outer", default=None
)


@dataclass
class EvalContext:
    """表达式求值上下文：一行数据 + 该行所属分组的聚合结果 + 外层行。"""

    row: tuple
    aggs: tuple = ()
    parent: Optional["EvalContext"] = None

    def __post_init__(self) -> None:
        if self.parent is None:
            self.parent = _CURRENT_OUTER.get()

    def with_row(self, row: tuple) -> "EvalContext":
        return EvalContext(row, self.aggs, self.parent)


EvalFn = Callable[[EvalContext], Any]


@dataclass(frozen=True)
class OutputColumn:
    name: str
    type: TypeSpec


@dataclass
class PlanNode:
    columns: list[OutputColumn] = field(default_factory=list)
    #: 代价模型给出的估算；EXPLAIN 用它标注 rows≈/cpu≈。
    estimated: Optional[CostEstimate] = None

    def children(self) -> list["PlanNode"]:
        return []

    def describe(self) -> str:  # 每个节点覆写
        return type(self).__name__

    def explain_details(self) -> list[str]:
        """跟在 EXPLAIN 本节点行下面的附加说明，默认没有。"""
        return []


def _as_of_suffix(lsn: int, when: Optional[str]) -> str:
    """EXPLAIN 里的历史读标注：按时间回溯时把解析到的 LSN 一并给人看。"""
    if when:
        return f" [AS OF {when} -> LSN {lsn}]"
    return f" [AS OF LSN {lsn}]"


@dataclass
class Scan(PlanNode):
    table: str = ""
    alias: str = ""
    #: 历史读目标提交 LSN；None 表示当前快照。
    as_of_lsn: Optional[int] = None
    #: 用户写的目标时刻（仅在按时间回溯时非空，EXPLAIN 用）
    as_of_time: Optional[str] = None
    #: 堆表上的过滤谓词（谓词下推后可能为空）
    filter: Optional[EvalFn] = None
    #: 是否走索引（EXPLAIN 用）
    index_name: Optional[str] = None
    index_columns: tuple = ()

    def describe(self) -> str:
        text = f"SeqScan {self.table}"
        if self.alias and self.alias != self.table:
            text += f" AS {self.alias}"
        if self.as_of_lsn is not None:
            text += _as_of_suffix(self.as_of_lsn, self.as_of_time)
        if self.index_name:
            text += f" [index {self.index_name}({', '.join(self.index_columns)})]"
        return text


@dataclass
class IndexLookup(PlanNode):
    """等值条件命中索引时走这条路径，而不是全表扫描。"""

    table: str = ""
    alias: str = ""
    index_name: str = ""
    index_columns: tuple = ()
    key: tuple = ()
    #: 非 None 时按历史目标点回堆解析版本；索引项只提供候选根 RID。
    as_of_lsn: Optional[int] = None
    #: 用户写的目标时刻（仅在按时间回溯时非空，EXPLAIN 用）
    as_of_time: Optional[str] = None
    #: ORDER BY 的前 N 列已由索引键序保证，Sort 节点被省掉（EXPLAIN 用）。
    order_by_prefix: int = 0

    def describe(self) -> str:
        values = ", ".join(repr(v) for v in self.key)
        text = f"IndexScan {self.table} [{self.index_name}({', '.join(self.index_columns)}) = ({values})]"
        if self.order_by_prefix:
            text += f" [order={self.order_by_prefix}]"
        if self.as_of_lsn is not None:
            text += _as_of_suffix(self.as_of_lsn, self.as_of_time)
        return text


@dataclass
class IndexRange(PlanNode):
    """范围条件（``>`` / ``>=`` / ``<`` / ``<=`` / ``BETWEEN``）命中索引。"""

    table: str = ""
    alias: str = ""
    index_name: str = ""
    index_columns: tuple = ()
    low: Optional[tuple] = None
    high: Optional[tuple] = None
    low_inclusive: bool = True
    high_inclusive: bool = True
    #: 复合索引前缀的等值列值。复合 tuple 边界会放进别的前缀行，执行时
    #: 必须按这几个值复核，否则 ``a=1 AND b>2`` 会把 ``a=2`` 的行也扫进来。
    prefix_equal: tuple = ()
    #: 非 None 时表示这是 ``col LIKE 'prefix%'`` 的路径；上界是前缀的字符串
    #: 后继。执行时按这个字面前缀复核，防御 collation 差异和边界进位误差。
    like_prefix: Optional[str] = None
    #: 非 None 时按历史目标点回堆解析版本；索引项只提供候选根 RID。
    as_of_lsn: Optional[int] = None
    #: 用户写的目标时刻（仅在按时间回溯时非空，EXPLAIN 用）
    as_of_time: Optional[str] = None
    #: ORDER BY 的前 N 列已由索引键序保证，Sort 节点被省掉（EXPLAIN 用）。
    order_by_prefix: int = 0

    def describe(self) -> str:
        lower = ", ".join(repr(v) for v in self.low) if self.low else "-inf"
        upper = ", ".join(repr(v) for v in self.high) if self.high else "+inf"
        left = "[" if self.low_inclusive else "("
        right = "]" if self.high_inclusive else ")"
        prefix_text = (
            f"prefix=({', '.join(repr(v) for v in self.prefix_equal)}) "
            if self.prefix_equal
            else ""
        )
        if self.like_prefix is not None:
            prefix_text += f"LIKE {self.like_prefix!r}% "
        text = (
            f"IndexRangeScan {self.table} "
            f"[{self.index_name}({', '.join(self.index_columns)})] "
            f"{prefix_text}{left}{lower}, {upper}{right}"
        )
        if self.order_by_prefix:
            text += f" [order={self.order_by_prefix}]"
        if self.as_of_lsn is not None:
            text += _as_of_suffix(self.as_of_lsn, self.as_of_time)
        return text


@dataclass
class IndexInLookup(PlanNode):
    """``col IN (v1, v2, ...)`` 命中索引：多次点查后去重输出。"""

    table: str = ""
    alias: str = ""
    index_name: str = ""
    index_columns: tuple = ()
    #: 去重后的点查键，每个都是与 index_columns 等长的 tuple
    keys: tuple[tuple, ...] = ()
    as_of_lsn: Optional[int] = None
    as_of_time: Optional[str] = None
    #: >0 表示这些键已按索引序产出、满足 ORDER BY 前 N 列，执行期不再排序
    order_by_prefix: int = 0
    #: order_by_prefix > 0 时：False=升序，True=降序（内存点查反向即可）
    order_by_reverse: bool = False

    def describe(self) -> str:
        shown = (
            sorted(self.keys, reverse=self.order_by_reverse)
            if self.order_by_prefix
            else self.keys
        )
        values = " | ".join(", ".join(repr(v) for v in key) for key in shown)
        text = (
            f"IndexScan {self.table} "
            f"[{self.index_name}({', '.join(self.index_columns)}) IN {values}]"
        )
        if self.as_of_lsn is not None:
            text += _as_of_suffix(self.as_of_lsn, self.as_of_time)
        if self.order_by_prefix:
            direction = " DESC" if self.order_by_reverse else ""
            text += f" [order={self.order_by_prefix}{direction}]"
        return text


@dataclass
class CteScan(PlanNode):
    """``WITH ...`` 定义的命名子查询；child 是已经绑定好的计划。"""

    child: Optional[PlanNode] = None
    #: 递归 CTE 的工作表引用；执行时从执行器的递归上下文取当前轮的行。
    recursive: bool = False
    name: str = ""

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        return "CteScan"


@dataclass
class RecursiveCte(PlanNode):
    """递归 CTE：先产出 seed，再反复执行 recursive 直到没有新行。"""

    name: str = ""
    seed: Optional[PlanNode] = None
    recursive: Optional[PlanNode] = None
    union_all: bool = False

    def children(self):
        return [c for c in (self.seed, self.recursive) if c is not None]

    def describe(self) -> str:
        return f"RecursiveCte {self.name}"


@dataclass
class SetOp(PlanNode):
    left: Optional[PlanNode] = None
    right: Optional[PlanNode] = None
    op: str = "UNION"
    all: bool = False

    def children(self):
        return [c for c in (self.left, self.right) if c is not None]

    def describe(self) -> str:
        if self.op == "UNION":
            return "UnionAll" if self.all else "Union"
        return self.op.title()


@dataclass
class Values(PlanNode):
    rows: list[tuple] = field(default_factory=list)

    def describe(self) -> str:
        return f"Values ({len(self.rows)} rows)"


@dataclass
class Filter(PlanNode):
    child: Optional[PlanNode] = None
    predicate: Optional[EvalFn] = None

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        return "Filter"


@dataclass
class Join(PlanNode):
    left: Optional[PlanNode] = None
    right: Optional[PlanNode] = None
    kind: str = "INNER"
    on: Optional[EvalFn] = None
    #: (left 列下标, right 列下标) 的等值键；非空时执行器走哈希连接
    hash_keys: tuple[tuple[int, int], ...] = ()
    #: EXPLAIN 用的可读键名，如 ``a.id = b.id``
    hash_labels: tuple[str, ...] = ()
    #: 哈希连接是否构建左表；仅对 INNER 生效，默认构建右表
    build_left: bool = False
    #: 连接顺序的来源；``dp`` 表示绑定阶段重排过，空表示按 SQL 书写顺序
    order_reason: str = ""
    #: 动态规划搜索过的状态数；0 表示没有走连接顺序枚举
    dp_candidates: int = 0
    #: 候选顺序的逐项代价，形如 ``(顺序标签, rows, cpu)``；EXPLAIN 展开用
    dp_trace: tuple = ()

    def children(self):
        return [c for c in (self.left, self.right) if c is not None]

    def describe(self) -> str:
        if self.hash_keys and self.kind in ("INNER", "LEFT"):
            keys = ", ".join(self.hash_labels) or "?"
            build = "left" if self.build_left else "right"
            suffix = f" [build={build}]"
            if self.order_reason:
                suffix += f" [order={self.order_reason}]"
            if self.dp_candidates:
                suffix += f" [candidates={self.dp_candidates}]"
            return f"HashJoin ({self.kind}) on {keys}{suffix}"
        return f"{self.kind} Join"

    def explain_details(self) -> list[str]:
        """把 DP 候选顺序的逐项代价展开到 EXPLAIN 里。

        只在本节点是连接顺序枚举的结果时才有内容：每条候选写成
        ``顺序标签: rows≈N cpu≈N total≈N``，被选中的那条前缀打 ``*``。
        这样看 EXPLAIN 的人不必再猜“为什么这个顺序胜出”。
        """
        if not self.dp_trace:
            return []
        chosen = ""
        lines: list[str] = []
        for index, (label, rows, cpu) in enumerate(self.dp_trace):
            total = float(rows) + float(cpu)
            mark = " "
            if index == 0:
                mark = "*"
                chosen = f"选择 {label}"
            lines.append(
                f"candidate {index + 1}/{len(self.dp_trace)}{mark} "
                f"{label}: rows≈{float(rows):.0f} cpu≈{float(cpu):.0f} "
                f"total≈{total:.0f}"
            )
        if chosen:
            lines.insert(0, chosen)
        return lines


@dataclass
class Aggregate(PlanNode):
    child: Optional[PlanNode] = None
    group_exprs: list[EvalFn] = field(default_factory=list)
    group_labels: list[str] = field(default_factory=list)
    aggs: list[Any] = field(default_factory=list)  # list[AggSpec]

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        kinds = ", ".join(f"{a.kind}" for a in self.aggs)
        return f"Aggregate (group {len(self.group_exprs)}, {kinds or 'no agg'})"


@dataclass
class Project(PlanNode):
    child: Optional[PlanNode] = None
    exprs: list[EvalFn] = field(default_factory=list)

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        return f"Project ({', '.join(c.name for c in self.columns)})"


@dataclass
class Sort(PlanNode):
    child: Optional[PlanNode] = None
    keys: list[tuple[EvalFn, bool]] = field(default_factory=list)  # (fn, descending)
    #: >0 表示 LIMIT+OFFSET 下推：只需保留排序后的前 N 行，用堆代替全排序。
    #: 0 = 无下推，走全量稳定排序。WITH TIES / 无 LIMIT 时保持 0。
    top_n: int = 0

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        suffix = f" top={self.top_n}" if self.top_n else ""
        return f"Sort ({len(self.keys)} keys){suffix}"


@dataclass
class Window(PlanNode):
    """窗口函数求值节点。

    输入行的相对顺序不变——窗口结果是"附加列"，不是重排后的行集。每求完
    一个窗口定义就把结果追加到行尾，SELECT 列表里的窗口调用通过行下标读取。
    多个窗口定义并存时按 ``specs`` 顺序依次追加。
    """

    child: Optional[PlanNode] = None
    #: 每个元素是一个窗口定义（相同 OVER 子句共用一个）。
    specs: list["WindowPass"] = field(default_factory=list)
    #: EXPLAIN 里展示的调用摘要，形如 ``row_number() OVER (ORDER BY a)``。
    describe_parts: list[str] = field(default_factory=list)

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        calls = ", ".join(self.describe_parts) or "no call"
        return f"Window ({calls})"


@dataclass
class WindowCall:
    """窗口里的一个函数调用。

    ``kind`` 是函数名（大写）；``arg_fn`` 为 None 表示无参（``ROW_NUMBER``）
    或 ``COUNT(*)``。``result_index`` 是结果在该窗口段内的偏移，实际行下标
    由执行器加上子节点的宽度得到。
    """

    kind: str
    arg_fn: Optional[EvalFn] = None
    result_index: int = 0
    #: LAG/LEAD 的偏移量；默认 1。
    offset: int = 1
    #: LAG/LEAD 的默认值表达式；None 表示缺省返回 NULL。
    default_fn: Optional[EvalFn] = None
    #: 是否 COUNT(DISTINCT ...) / SUM(DISTINCT ...)。
    distinct: bool = False
    #: 该调用的输出类型（由绑定器在编译参数时确定）。
    result_type: Optional[TypeSpec] = None
    #: 去重键（渲染后的调用文本），用来把行下标回填给绑定器留的格子。
    key: str = ""


@dataclass
class WindowPass:
    """一趟窗口计算：一次 PARTITION BY + ORDER BY + 该窗口下的所有调用。

    相同 OVER 子句的多个调用合并到同一趟，避免重复排序。
    """

    partition_fns: list[EvalFn] = field(default_factory=list)
    #: (fn, descending, nulls_first)，语义与 Sort.keys 一致。
    order_specs: list[tuple[EvalFn, bool, Optional[bool]]] = field(
        default_factory=list
    )
    calls: list[WindowCall] = field(default_factory=list)


@dataclass
class Limit(PlanNode):
    child: Optional[PlanNode] = None
    limit: Optional[int] = None
    offset: int = 0
    with_ties: bool = False
    #: ORDER BY 键求值函数，只用于 WITH TIES 判断并列；空表示所有行互为并列
    tie_keys: list[EvalFn] = field(default_factory=list)

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        suffix = " with ties" if self.with_ties else ""
        return f"Limit {self.limit} offset {self.offset}{suffix}"


@dataclass
class Distinct(PlanNode):
    child: Optional[PlanNode] = None
    #: 参与去重的列数（Project 可能附加了 ORDER BY 用的隐藏列）
    limit_columns: int = 0

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        return "Distinct"


__all__ = [
    "EvalContext",
    "EvalFn",
    "OutputColumn",
    "PlanNode",
    "Scan",
    "Values",
    "Filter",
    "Join",
    "Aggregate",
    "Project",
    "Sort",
    "Limit",
    "Distinct",
]
