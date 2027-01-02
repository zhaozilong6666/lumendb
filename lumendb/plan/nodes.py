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
    locals: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.parent is None:
            self.parent = _CURRENT_OUTER.get()

    def with_row(self, row: tuple) -> "EvalContext":
        return EvalContext(row, self.aggs, self.parent, self.locals)


EvalFn = Callable[[EvalContext], Any]


@dataclass(frozen=True)
class OutputColumn:
    name: str
    type: TypeSpec


#: 输出行已保证的排序前缀：``(列名小写, 是否降序)`` 的序列。空元组表示没有
#: 任何顺序保证。
#:
#: 键一律用**源列名**表达——即 Project 之下的列名空间。Project 只改名，绑定
#: 器在向它下面的节点提顺序要求之前，已经把 ORDER BY 解析成源列名（见
#: ``Binder._bind_select`` 里的 ``order_src_cols``）。这样"能不能省掉排序"就
#: 变成一次能力查询，而不是在绑定器里按节点类型堆形状分支。
OrderKey = tuple[tuple[str, bool], ...]


def match_ordering(delivered: OrderKey, wanted: OrderKey) -> int:
    """``delivered`` 能覆盖 ``wanted`` 的前缀长度。"""
    matched = 0
    for (delivered_col, delivered_desc), (wanted_col, wanted_desc) in zip(
        delivered, wanted
    ):
        if delivered_col != wanted_col or bool(delivered_desc) != bool(wanted_desc):
            break
        matched += 1
    return matched


def _ascending(columns, descending: bool = False) -> OrderKey:
    """索引列序 -> 全同向的 OrderKey。"""
    return tuple((str(col).lower(), descending) for col in columns)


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

    def delivered_ordering(self) -> OrderKey:
        """本节点输出行已保证的排序前缀；默认没有任何保证。

        默认值刻意保守：拿不准的节点（连接、集合运算、CTE、VALUES、Sort）
        一律声明"无序"，绑定器就会补一个 Sort 兜底，不会因为声明错而少排序。
        """
        return ()

    def request_ordering(self, wanted: OrderKey) -> int:
        """请求本节点按 ``wanted`` 顺序产出，返回能保证覆盖的前缀长度。

        契约：只有返回值等于 ``len(wanted)`` 时，实现才真正切换输出顺序；
        返回更短的前缀表示"做不到"，节点必须保持原状——绑定器看到前缀不足
        就会补一个 Sort，此时任何被半途改掉的输出顺序都会变成错误结果。
        """
        return match_ordering(self.delivered_ordering(), wanted)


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
    #: LIKE 页级指纹剪枝提示 (column, pattern, escape, case_insensitive)：
    #: 绑定器只对常量模式、正向 LIKE 且该下推合取项整体为 LIKE 时填入。
    like_hints: tuple = ()
    #: 页级 zone map 剪枝提示 (column, op, bound)：op ∈ {<, <=, >, >=, =}，
    #: 绑定器只对「列 vs 常量」的范围/等值合取项（含 BETWEEN）且字面量
    #: 类型与列类型同族（数值/字符串）时填入。
    range_hints: tuple = ()
    #: 等值谓词列（索引顾问 workload 统计用；与 range_hints 同源推导）
    eq_hints: tuple = ()
    #: 相关列对共现 zone 剪枝提示 (col_a, val_a, col_b, val_b)：两个不同
    #: 列的等值合取项组合，页内共现值不含该 (v1, v2) 组合的页可剪（Pando 式）。
    pair_hints: tuple = ()
    #: IN 列表剪枝提示 (column, (v1, v2, ...))：页 zone 不含任何一个值才可剪
    #: （IN 是析取，与单列合取项的剪枝方向相反，单独成字段）。
    in_hints: tuple = ()
    #: 同列 OR-of-ranges 剪枝提示 (column, [(op, bound), ...])：页必须被
    #: 所有分支排除才可剪（析取语义，任一分支命中就保留）。
    or_range_hints: tuple = ()
    #: IS NULL 剪枝提示 (column,)：页被证明该列无 NULL（无 zone 页/有 NULL
    #: 页都不剪）才可跳过；存纯列名。
    is_null_hints: tuple = ()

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

    def delivered_ordering(self) -> OrderKey:
        # 点查沿 B+ 树叶链前向走，只保证索引键序的升序前缀。
        return _ascending(self.index_columns)

    def request_ordering(self, wanted: OrderKey) -> int:
        # 降序要反向遍历 B+ 树（动 crabbing 并发协议），这里一律不接。
        matched = match_ordering(self.delivered_ordering(), wanted)
        if matched and matched == len(wanted):
            self.order_by_prefix = matched
            return matched
        return 0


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

    def delivered_ordering(self) -> OrderKey:
        # 区间扫描同样只沿叶链前向走：升序前缀有保证，降序没有。
        return _ascending(self.index_columns)

    def request_ordering(self, wanted: OrderKey) -> int:
        matched = match_ordering(self.delivered_ordering(), wanted)
        if matched and matched == len(wanted):
            self.order_by_prefix = matched
            return matched
        return 0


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

    def delivered_ordering(self) -> OrderKey:
        # 未命中消除排序时按书写顺序输出，不声明任何顺序保证。
        if not self.order_by_prefix:
            return ()
        return _ascending(self.index_columns, descending=self.order_by_reverse)

    def request_ordering(self, wanted: OrderKey) -> int:
        """IN 是内存点查：反向只是一次 ``sorted(reverse=True)``，升降都接。

        先试升序（保持既有"书写顺序被规范化成键序"的行为），再试全降序。
        """
        for descending in (False, True):
            delivered = _ascending(self.index_columns, descending=descending)
            matched = match_ordering(delivered, wanted)
            if matched and matched == len(wanted):
                self.order_by_prefix = matched
                self.order_by_reverse = descending
                return matched
        return 0


@dataclass
class CteScan(PlanNode):
    """``WITH ...`` 定义的命名子查询；child 是已经绑定好的计划。"""

    child: Optional[PlanNode] = None
    #: 递归 CTE 的工作表引用；执行时从执行器的递归上下文取当前轮的行。
    recursive: bool = False
    name: str = ""
    #: LATERAL 派生表每次引用都要按当前外层行重算，不能复用 CTE 物化缓存。
    no_materialize: bool = False

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        return "CteScan"

    def delivered_ordering(self) -> OrderKey:
        # 物化 CTE 按 child 产出顺序落表，内联 CTE 直接流式复用，均保序。
        if self.recursive or not self.child:
            return ()
        return self.child.delivered_ordering()

    def request_ordering(self, wanted: OrderKey) -> int:
        if self.recursive or not self.child:
            return 0
        return self.child.request_ordering(wanted)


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
class UnnestSource(PlanNode):
    """FROM UNNEST：对 child 每行求值列表表达式并逐元素展开成多行。"""

    child: Optional[PlanNode] = None
    expr_fn: Optional[Callable[[EvalContext], Any]] = None
    ordinality: bool = False

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        return "UnnestSource"


@dataclass
class GenerateSeries(PlanNode):
    """FROM GENERATE_SERIES：对 child 每行求值整数区间并逐值展开成多行。"""

    child: Optional[PlanNode] = None
    start_fn: Optional[Callable[[EvalContext], Any]] = None
    end_fn: Optional[Callable[[EvalContext], Any]] = None
    step_fn: Optional[Callable[[EvalContext], Any]] = None
    ordinality: bool = False
    exclusive_end: bool = False

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        return "GenerateSeries"


@dataclass
class LateralJoin(PlanNode):
    """逐左行重算右侧计划的 LATERAL 连接（支持 INNER/LEFT）。"""

    left: Optional[PlanNode] = None
    right: Optional[PlanNode] = None
    kind: str = "INNER"
    on: Optional[EvalFn] = None

    def children(self):
        return [n for n in (self.left, self.right) if n is not None]

    def describe(self) -> str:
        return f"{self.kind} LateralJoin"


@dataclass
class AsofJoin(PlanNode):
    """ASOF JOIN：按 ON 中的单个不等式取右表最近匹配行。"""

    left: Optional[PlanNode] = None
    right: Optional[PlanNode] = None
    kind: str = "ASOF"
    left_key_fn: Optional[EvalFn] = None
    right_key_fn: Optional[EvalFn] = None
    cmp_op: str = ">="
    eq_fns: tuple = ()

    def children(self):
        return [n for n in (self.left, self.right) if n is not None]

    def describe(self) -> str:
        return f"{self.kind} Join"


@dataclass
class Filter(PlanNode):
    child: Optional[PlanNode] = None
    predicate: Optional[EvalFn] = None

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        return "Filter"

    def delivered_ordering(self) -> OrderKey:
        # 过滤只删行，剩余行的相对顺序不变（子序列仍有序）。
        return self.child.delivered_ordering() if self.child else ()

    def request_ordering(self, wanted: OrderKey) -> int:
        return self.child.request_ordering(wanted) if self.child else 0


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
    #: ON 等值连接列的 (表, 列) 对（workload 统计用：连接查询的连接列也计入
    #: 索引顾问的反馈信号；表名按书写形式，别名场景可能落空——漏统计只是不
    #: 建议，不是错误）
    join_eqs: tuple[tuple[str, str], ...] = ()
    #: 动态规划搜索过的状态数；0 表示没有走连接顺序枚举
    dp_candidates: int = 0
    #: 候选顺序的逐项代价，形如 ``(顺序标签, rows, cpu)``；EXPLAIN 展开用
    dp_trace: tuple = ()
    #: 物理连接算法：``hash`` 为哈希连接，``merge`` 为有序归并连接
    algorithm: str = "hash"

    def children(self):
        return [c for c in (self.left, self.right) if c is not None]

    def describe(self) -> str:
        if self.hash_keys and self.kind in ("INNER", "LEFT"):
            keys = ", ".join(self.hash_labels) or "?"
            if self.algorithm == "merge":
                suffix = " [merge]"
            else:
                build = "left" if self.build_left else "right"
                suffix = f" [build={build}]"
            if self.order_reason:
                suffix += f" [order={self.order_reason}]"
            if self.dp_candidates:
                suffix += f" [candidates={self.dp_candidates}]"
            name = "MergeJoin" if self.algorithm == "merge" else "HashJoin"
            return f"{name} ({self.kind}) on {keys}{suffix}"
        return f"{self.kind} Join"

    def delivered_ordering(self) -> OrderKey:
        # 归并连接按连接键保序输出：INNER/LEFT 继承左输入的键序。
        if self.algorithm == "merge" and self.kind in ("INNER", "LEFT") and self.left:
            return self.left.delivered_ordering()
        return ()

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
    #: 分组键对应的源列名（小写）；表达式分组记空串。
    #: 执行器按组键**首次出现**的顺序 yield，所以组序等于子节点的行序——
    #: 有序序列取子序列（每组首行）仍然有序，这就是本节点能整段转发顺序
    #: 能力的依据，与分组键有几个、是否含表达式都无关。
    group_columns: tuple[str, ...] = ()
    #: GROUPING SETS / ROLLUP / CUBE 时每个分组集在 group_exprs 里的下标；
    #: 为 None 表示普通 GROUP BY（单分组集，走快速路径）。
    grouping_sets: Optional[tuple[tuple[int, ...], ...]] = None

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        kinds = ", ".join(f"{a.kind}" for a in self.aggs)
        return f"Aggregate (group {len(self.group_exprs)}, {kinds or 'no agg'})"

    def delivered_ordering(self) -> OrderKey:
        if not self.child or not self.group_columns or self.grouping_sets is not None:
            return ()
        return self.child.delivered_ordering()

    def request_ordering(self, wanted: OrderKey) -> int:
        """组序就是子节点行序，所以要求原样转发下去。

        前置条件是分组键与要求的键序列逐一对应：``GROUP BY a, b`` 只
        ``ORDER BY a`` 时虽然理论上也能满足（各组首次出现按 a 递增），但
        DISTINCT/HAVING 叠加后边界不好用测试锁死，先保持"必须逐列对齐"的
        保守口径，把这类放宽留作单独的改动。
        """
        if self.grouping_sets is not None:
            return 0
        if not wanted or self.child is None:
            return 0
        if len(self.group_columns) != len(wanted):
            return 0
        for (name, _desc), group_col in zip(wanted, self.group_columns):
            if not group_col or name != group_col:
                return 0
        if self.child.request_ordering(wanted) != len(wanted):
            return 0
        return len(wanted)


@dataclass
class Project(PlanNode):
    child: Optional[PlanNode] = None
    exprs: list[EvalFn] = field(default_factory=list)

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        return f"Project ({', '.join(c.name for c in self.columns)})"

    def delivered_ordering(self) -> OrderKey:
        # 投影逐行映射、只改名不重排，子节点的顺序原样成立。
        return self.child.delivered_ordering() if self.child else ()

    def request_ordering(self, wanted: OrderKey) -> int:
        return self.child.request_ordering(wanted) if self.child else 0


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
class IncrementalSort(Sort):
    """前缀已由索引/分组保证有序，只需在每个前缀分组内排序（Join&Sort DP）。

    ``presorted_keys`` 是 ``keys`` 前几列已由子节点 ``delivered_ordering``
    保证的升序前缀；执行器按前缀分组、逐组稳定排序，避免全表重排。
    """

    presorted_keys: int = 0

    def describe(self) -> str:
        return (
            f"IncrementalSort (presorted={self.presorted_keys}, "
            f"{len(self.keys)} keys) [order={self.presorted_keys}]"
        )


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

    def delivered_ordering(self) -> OrderKey:
        # 窗口结果只是追加列，行序不变（见类文档）。
        return self.child.delivered_ordering() if self.child else ()

    def request_ordering(self, wanted: OrderKey) -> int:
        return self.child.request_ordering(wanted) if self.child else 0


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
    #: LAG/LEAD 的偏移量、NTH_VALUE 的行号；默认 1。
    offset: int = 1
    #: LAG/LEAD 的默认值表达式；None 表示缺省返回 NULL。
    default_fn: Optional[EvalFn] = None
    #: 是否 COUNT(DISTINCT ...) / SUM(DISTINCT ...)。
    distinct: bool = False
    #: 该调用的输出类型（由绑定器在编译参数时确定）。
    result_type: Optional[TypeSpec] = None
    #: 去重键（渲染后的调用文本），用来把行下标回填给绑定器留的格子。
    key: str = ""
    #: 窗口函数的 IGNORE/RESPECT NULLS；None 为默认 RESPECT NULLS。
    ignore_nulls: Optional[bool] = None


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
    #: 显式帧：(mode, start_kind, start_n, end_kind, end_n)；None 表示默认帧。
    frame: Optional[tuple[str, str, int | float, str, int | float]] = None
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
    #: DISTINCT ON 的键列下标；非空时按这些列去重并保留整行
    on_indices: list[int] = field(default_factory=list)

    def children(self):
        return [self.child] if self.child else []

    def describe(self) -> str:
        return "Distinct ON" if self.on_indices else "Distinct"

    def delivered_ordering(self) -> OrderKey:
        # 流式去重保留每个键的首行：有序序列的子序列仍然有序。
        return self.child.delivered_ordering() if self.child else ()

    def request_ordering(self, wanted: OrderKey) -> int:
        return self.child.request_ordering(wanted) if self.child else 0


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
    "IncrementalSort",
    "Limit",
    "Distinct",
]
