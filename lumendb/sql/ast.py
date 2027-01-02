"""SQL 语法树。

只定义本引擎真正实现的东西：AST 里出现的每个节点都必然有对应的执行路径，
没有"语法上接受但执行不了"的节点。不支持的语法在 parser 阶段就报
``NotSupportedError``。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional, Union

from ..datatypes import TypeSpec


# ---------------------------------------------------------------------------
# 表达式
# ---------------------------------------------------------------------------


class Expr:
    """所有表达式节点的基类（仅用于类型标注）。"""

    __slots__ = ()


@dataclass(frozen=True)
class Literal(Expr):
    value: Any

    def render(self) -> str:
        if self.value is None:
            return "NULL"
        if isinstance(self.value, str):
            return "'" + self.value.replace("'", "''") + "'"
        if isinstance(self.value, bool):
            return "TRUE" if self.value else "FALSE"
        return repr(self.value) if isinstance(self.value, float) else str(self.value)


@dataclass
class TypedLiteral(Expr):
    """``DATE '...'`` / ``TIMESTAMP '...'`` / ``TIME '...'`` 字面量。"""

    kind: str
    value: str

    def render(self) -> str:
        return f"{self.kind} '{self.value}'"


@dataclass
class IntervalLiteral(Expr):
    """``INTERVAL 3 DAY`` / ``INTERVAL '1 day 2 hours'`` 字面量。"""

    raw: str
    unit: Optional[str] = None
    negative: bool = False

    def render(self) -> str:
        return f"INTERVAL '{self.raw}'"


@dataclass(frozen=True)
class DefaultValue(Expr):
    """``SET col = DEFAULT``：执行时取目录里的列默认值，仅用于 DML 赋值。"""

    def render(self) -> str:
        return "DEFAULT"


@dataclass(frozen=True)
class ParamRef(Expr):
    """参数占位符 ``$n``（n 从 1 开始）。

    绑定阶段会被折叠成 ``Literal``：本引擎不做计划缓存，所以"参数"只存在于
    语法树里，执行计划里看到的就是一个常量，不需要参数数组的运行时查找。
    """

    index: int

    def render(self) -> str:
        return f"${self.index}"


@dataclass(frozen=True)
class ColumnRef(Expr):
    table: Optional[str]
    name: str

    def render(self) -> str:
        return f"{self.table}.{self.name}" if self.table else self.name


@dataclass(frozen=True)
class Star(Expr):
    table: Optional[str] = None
    #: ``SELECT * EXCLUDE (...) REPLACE (...) RENAME (...)`` 的修饰器。
    exclude: tuple[str, ...] = ()
    replace: tuple[tuple[Expr, str], ...] = ()
    rename: tuple[tuple[str, str], ...] = ()

    def render(self) -> str:
        text = f"{self.table}.*" if self.table else "*"
        if self.exclude:
            text += " EXCLUDE (" + ", ".join(self.exclude) + ")"
        if self.replace:
            text += " REPLACE (" + ", ".join(
                f"{e.render()} AS {name}" for e, name in self.replace
            ) + ")"
        if self.rename:
            text += " RENAME (" + ", ".join(
                f"{old} AS {new}" for old, new in self.rename
            ) + ")"
        return text


@dataclass(frozen=True)
class UnaryOp(Expr):
    op: str  # "-" 或 "NOT"
    operand: Expr

    def render(self) -> str:
        if self.op == "NOT":
            return f"NOT {self.operand.render()}"
        return f"-{self.operand.render()}"


@dataclass(frozen=True)
class BinaryOp(Expr):
    op: str
    left: Expr
    right: Expr

    def render(self) -> str:
        return f"({self.left.render()} {self.op} {self.right.render()})"


@dataclass(frozen=True)
class IsNull(Expr):
    operand: Expr
    negated: bool = False

    def render(self) -> str:
        return f"{self.operand.render()} IS {'NOT ' if self.negated else ''}NULL"


@dataclass(frozen=True)
class IsDistinct(Expr):
    left: Expr
    right: Expr
    negated: bool = False

    def render(self) -> str:
        return (
            f"({self.left.render()} IS {'NOT ' if self.negated else ''}"
            f"DISTINCT FROM {self.right.render()})"
        )


@dataclass(frozen=True)
class IsTruth(Expr):
    """``x IS [NOT] TRUE / FALSE / UNKNOWN``。

    ``value`` 为 ``True``/``False`` 分别对应 ``IS TRUE``/``IS FALSE``，
    ``None`` 对应 ``IS UNKNOWN``（即"操作数是 NULL"）。

    与 ``x = TRUE`` 的区别是**永不返回 NULL**：操作数为 NULL 时
    ``NULL IS TRUE`` 是 FALSE 而不是 NULL，``NULL IS UNKNOWN`` 是 TRUE。
    这正是它作为 oracle 参照形式的价值——谓词被压成一个确定的 0/1。
    """

    operand: Expr
    value: Optional[bool]
    negated: bool = False

    def render(self) -> str:
        word = "UNKNOWN" if self.value is None else ("TRUE" if self.value else "FALSE")
        return f"{self.operand.render()} IS {'NOT ' if self.negated else ''}{word}"


@dataclass(frozen=True)
class InList(Expr):
    operand: Expr
    items: tuple[Expr, ...]
    negated: bool = False

    def render(self) -> str:
        inner = ", ".join(i.render() for i in self.items)
        return f"{self.operand.render()} {'NOT ' if self.negated else ''}IN ({inner})"


@dataclass(frozen=True)
class InSubquery(Expr):
    operand: Expr
    query: "Select"
    negated: bool = False

    def render(self) -> str:
        return f"{self.operand.render()} {'NOT ' if self.negated else ''}IN (<子查询>)"


@dataclass(frozen=True)
class QuantifiedComparison(Expr):
    """``expr <op> ANY/SOME/ALL (SELECT ...)`` 量化比较。"""

    op: str
    quantifier: str
    operand: Expr
    query: "Select"

    def render(self) -> str:
        return f"{self.operand.render()} {self.op} {self.quantifier} (<子查询>)"


@dataclass(frozen=True)
class RowValue(Expr):
    """行值构造器 ``(a, b, ...)``：用于元组比较、IN 与量化比较。"""

    items: tuple[Expr, ...]

    def render(self) -> str:
        return "(" + ", ".join(item.render() for item in self.items) + ")"


@dataclass(frozen=True)
class ListLiteral(Expr):
    """列表字面量 ``[a, b, ...]``。"""

    items: tuple[Expr, ...]

    def render(self) -> str:
        return "[" + ", ".join(item.render() for item in self.items) + "]"


@dataclass(frozen=True)
class StructLiteral(Expr):
    """DuckDB 的 STRUCT/MAP 字面量 ``{'a': 1, 'b': 2}``。"""

    fields: tuple[tuple[Expr, Expr], ...]

    def render(self) -> str:
        return "{" + ", ".join(f"{k.render()}: {v.render()}" for k, v in self.fields) + "}"


@dataclass(frozen=True)
class Subscript(Expr):
    """下标 ``value[index]``（SQL 列表从 1 开始）。"""

    value: Expr
    index: Expr

    def render(self) -> str:
        return f"{self.value.render()}[{self.index.render()}]"


@dataclass(frozen=True)
class Slice(Expr):
    """切片 ``value[low:high]``（1-based，含两端；任一端可省略）。"""

    value: Expr
    low: Optional[Expr]
    high: Optional[Expr]

    def render(self) -> str:
        lo = self.low.render() if self.low is not None else ""
        hi = self.high.render() if self.high is not None else ""
        return f"{self.value.render()}[{lo}:{hi}]"


@dataclass(frozen=True)
class Unnest(Expr):
    """集合返回表达式 ``UNNEST(list)``：在 SELECT 投影阶段展开为多行。"""

    expr: Expr

    def render(self) -> str:
        return f"UNNEST({self.expr.render()})"


@dataclass(frozen=True)
class Between(Expr):
    operand: Expr
    low: Expr
    high: Expr
    negated: bool = False

    def render(self) -> str:
        neg = "NOT " if self.negated else ""
        return f"{self.operand.render()} {neg}BETWEEN {self.low.render()} AND {self.high.render()}"


@dataclass(frozen=True)
class Like(Expr):
    operand: Expr
    pattern: Expr
    negated: bool = False
    escape: Optional[Expr] = None
    case_insensitive: bool = False
    similar: bool = False

    def render(self) -> str:
        op = (
            "SIMILAR TO"
            if self.similar
            else "ILIKE" if self.case_insensitive else "LIKE"
        )
        text = f"{self.operand.render()} {'NOT ' if self.negated else ''}{op} {self.pattern.render()}"
        if self.escape is not None:
            text += f" ESCAPE {self.escape.render()}"
        return text


@dataclass(frozen=True)
class FunctionCall(Expr):
    name: str
    args: tuple[Expr, ...]
    distinct: bool = False
    #: ``OVER (...)`` 窗口定义；None 表示普通标量/聚合调用。
    over: Optional["WindowSpec"] = None
    #: ``FILTER (WHERE ...)`` 聚合过滤；None 表示不过滤。
    filter: Optional[Expr] = None
    #: 窗口函数的 IGNORE/RESPECT NULLS 选项；None 表示未显式指定。
    ignore_nulls: Optional[bool] = None
    #: 聚合函数内部的 ORDER BY（如 STRING_AGG(s, ',' ORDER BY v)）。
    order_by: tuple["OrderItem", ...] = ()

    def render(self) -> str:
        inner = ", ".join(a.render() for a in self.args)
        if self.order_by:
            inner = (
                f"{inner} ORDER BY "
                + ", ".join(o.expr.render() for o in self.order_by)
            )
        if self.ignore_nulls is not None:
            option = "IGNORE NULLS" if self.ignore_nulls else "RESPECT NULLS"
            inner = f"{inner} {option}" if inner else option
        d = "DISTINCT " if self.distinct else ""
        call = f"{self.name.upper()}({d}{inner})"
        if self.filter is not None:
            call = f"{call} FILTER (WHERE {self.filter.render()})"
        if self.over is None:
            return call
        return f"{call} OVER ({self.over.render()})"


@dataclass(frozen=True)
class WindowSpec:
    """``OVER (PARTITION BY ... ORDER BY ...)`` 的内容。

    ``frame`` 是显式窗口帧子句的原文（``ROWS BETWEEN ...``）；None 表示
    用默认帧。目前只接受默认帧——见 ``Binder._window_spec`` 的说明。

    ``ref`` 是 ``OVER w`` / ``OVER (w ...)`` 里的窗口名：指向 ``WINDOW``
    子句里定义的命名窗口。绑定阶段会把它展开成具体的 ``partition_by`` /
    ``order_by``（见 ``Binder._resolve_named_windows``），因此执行期看到的
    始终是自包含的 spec。
    """

    partition_by: tuple[Expr, ...] = ()
    order_by: tuple["OrderItem", ...] = ()
    frame: Optional[str] = None
    ref: Optional[str] = None

    def render(self) -> str:
        parts: list[str] = []
        if self.ref is not None:
            parts.append(self.ref)
        if self.partition_by:
            inner = ", ".join(e.render() for e in self.partition_by)
            parts.append(f"PARTITION BY {inner}")
        if self.order_by:
            keys = []
            for item in self.order_by:
                text = item.expr.render()
                if item.descending:
                    text += " DESC"
                if item.nulls_first is not None:
                    text += " NULLS FIRST" if item.nulls_first else " NULLS LAST"
                keys.append(text)
            parts.append("ORDER BY " + ", ".join(keys))
        if self.frame is not None:
            parts.append(self.frame)
        return " ".join(parts)


@dataclass(frozen=True)
class NamedWindow:
    """``WINDOW w AS (PARTITION BY ... ORDER BY ...)`` 的一条定义。"""

    name: str
    spec: WindowSpec


@dataclass(frozen=True)
class Cast(Expr):
    operand: Expr
    target: TypeSpec
    try_cast: bool = False

    def render(self) -> str:
        head = "TRY_CAST" if self.try_cast else "CAST"
        return f"{head}({self.operand.render()} AS {self.target.sql})"


@dataclass(frozen=True)
class CaseWhen(Expr):
    """``CASE [operand] WHEN cond THEN value ... [ELSE value] END``。

    ``operand`` 为空时每个 ``WHEN`` 都是布尔条件（搜索式 CASE）；
    不为空时按 ``operand = cond`` 比较（简单式 CASE）。
    """

    operand: Optional[Expr]
    branches: tuple[tuple[Expr, Expr], ...]
    otherwise: Optional[Expr]

    def render(self) -> str:
        parts = ["CASE"]
        if self.operand is not None:
            parts.append(self.operand.render())
        for cond, value in self.branches:
            parts.append(f"WHEN {cond.render()} THEN {value.render()}")
        if self.otherwise is not None:
            parts.append(f"ELSE {self.otherwise.render()}")
        parts.append("END")
        return " ".join(parts)


@dataclass(frozen=True)
class ScalarSubquery(Expr):
    query: "Select"

    def render(self) -> str:
        return "(<标量子查询>)"


@dataclass(frozen=True)
class Exists(Expr):
    query: "Select"
    negated: bool = False

    def render(self) -> str:
        return f"{'NOT ' if self.negated else ''}EXISTS (<子查询>)"


@dataclass(frozen=True)
class GroupingIndicator(Expr):
    """绑定后的 GROUPING / GROUPING_ID：位下标指向规范分组表达式。"""

    indices: tuple[int, ...] = ()
    all_groups: bool = False

    def render(self) -> str:
        return "GROUPING_ID()" if self.all_groups else f"GROUPING({self.indices})"


ExprNode = Union[
    Literal,
    ColumnRef,
    Star,
    UnaryOp,
    BinaryOp,
    IsNull,
    IsTruth,
    InList,
    InSubquery,
    QuantifiedComparison,
    RowValue,
    ListLiteral,
    Subscript,
    Unnest,
    Between,
    Like,
    FunctionCall,
    Cast,
    ScalarSubquery,
    Exists,
    GroupingIndicator,
]


def render_expr(expr: Expr) -> str:
    """把表达式还原成 SQL 文本（EXPLAIN 与错误信息用）。"""
    renderer = getattr(expr, "render", None)
    if renderer is None:
        return repr(expr)
    return renderer()


# ---------------------------------------------------------------------------
# 查询结构
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class OrderItem:
    expr: Expr
    descending: bool = False
    #: None 表示按 PostgreSQL 默认：ASC 时 NULL 最后，DESC 时 NULL 最前。
    nulls_first: Optional[bool] = None


@dataclass(frozen=True)
class SelectItem:
    expr: Expr
    alias: Optional[str] = None


@dataclass
class Join:
    kind: str  # "INNER" / "LEFT"
    table: "TableRef"
    on: Optional[Expr] = None
    #: USING (...) 的连接列名；NATURAL JOIN 时为空元组且 natural=True。
    using_cols: Optional[tuple[str, ...]] = None
    natural: bool = False


@dataclass
class TableRef:
    name: str
    alias: Optional[str] = None
    #: ``FROM read_csv('file.csv')`` 的文件路径；与普通表名互斥。
    csv_path: Optional[str] = None
    #: ``AS OF SYSTEM TIME LSN n`` 的目标提交点；None 表示当前读。
    as_of_lsn: Optional[int] = None
    #: ``AS OF SYSTEM TIME '<时间>'`` 的原始字面量；绑定阶段解析成 LSN。
    #: 与 ``as_of_lsn`` 互斥（同时出现时绑定阶段会报错）。
    as_of_time: Optional[str] = None
    #: ``FOR VALID_TIME AS OF '<时间>'`` 的原始字面量（有效时间 / 业务时间）。
    #: 与 ``as_of_*`` 正交：AS OF 走版本链读取历史提交状态，VALID_TIME 只是
    #: 一个普通谓词（按行的 valid_from/valid_to 过滤），不影响版本可见性。
    #: 绑定阶段解析成微秒并编译成 Filter。
    valid_time_as_of: Optional[str] = None
    #: ``FOR VALID_TIME FROM '<起点>' TO '<终点>'`` 的有效时间窗口（左闭右开）。
    #: 与 ``valid_time_as_of`` 互斥；绑定阶段编译成区间相交谓词，并在多表
    #: 连接上追加 pairwise 重叠对齐，使结果满足 sequenced 语义。
    valid_time_from: Optional[str] = None
    valid_time_to: Optional[str] = None
    #: ``FOR VALID_TIME BETWEEN '<起>' AND '<止>'`` 用闭区间 [起, 止]；
    #: 与 FROM ... TO 的左闭右开 [起, 止) 在绑定阶段走不同的上界比较。
    valid_time_between: bool = False
    joins: list[Join] = field(default_factory=list)
    #: FROM 里的派生表 ``(SELECT ...) AS alias``；普通表为 None。
    query: Optional[Union[Select, CompoundSelect, Query]] = None
    #: ``AS alias(a, b)`` 的列别名列表；None 表示沿用源列名。
    column_aliases: Optional[list[str]] = None
    #: ``PIVOT (agg FOR col IN (val AS name, ...))``；None 表示普通数据源。
    pivot: Optional["PivotSpec"] = None
    #: ``UNPIVOT (value_col FOR name_col IN (col, ...))``；None 表示普通数据源。
    unpivot: Optional["UnpivotSpec"] = None
    #: ``UNNEST(<list_expr>) [AS] alias(col)``；None 表示普通数据源。
    unnest_expr: Optional[Expr] = None
    #: ``GENERATE_SERIES(start, end[, step]) [AS] alias(col)``；None 表示普通数据源。
    generate_series: Optional[tuple[Optional[Expr], Expr, Optional[Expr]]] = None
    #: ``RANGE(...)`` 与 ``GENERATE_SERIES(...)`` 的默认列名不同。
    series_kind: Optional[str] = None
    #: ``LATERAL (SELECT ...)``：派生表可见同 FROM 中先前的数据源。
    lateral: bool = False
    #: ``UNNEST(...) WITH ORDINALITY``：追加 1-based 位置列。
    ordinality: bool = False

    @property
    def effective_name(self) -> str:
        return self.alias or self.name


@dataclass(frozen=True)
class PivotSpec:
    """``PIVOT`` 的聚合表达式、透视列与取值列表。"""

    aggregates: tuple[FunctionCall, ...]
    for_column: str
    values: tuple[tuple[Expr, Optional[str]], ...]

    def render(self) -> str:
        aggs = ", ".join(a.render() for a in self.aggregates)
        vals = ", ".join(
            expr.render() + (f" AS {alias}" if alias else "")
            for expr, alias in self.values
        )
        return f"PIVOT ({aggs} FOR {self.for_column} IN ({vals}))"


@dataclass(frozen=True)
class UnpivotSpec:
    """``UNPIVOT`` 的值列名、名称列与待展开的列。"""

    value_column: str
    name_column: str
    columns: tuple[Expr, ...]

    def render(self) -> str:
        cols = ", ".join(c.render() for c in self.columns)
        return f"UNPIVOT ({self.value_column} FOR {self.name_column} IN ({cols}))"


@dataclass
class Select:
    items: list[SelectItem]
    from_: list[TableRef] = field(default_factory=list)
    where: Optional[Expr] = None
    group_by: list[Union[Expr, "GroupingElement"]] = field(default_factory=list)
    having: Optional[Expr] = None
    order_by: list[OrderItem] = field(default_factory=list)
    limit: Optional[Union[int, ParamRef]] = None
    offset: Optional[Union[int, ParamRef]] = None
    distinct: bool = False
    #: ``SELECT DISTINCT ON (expr, ...)``  retaining the first row per key.
    distinct_on: list[Expr] = field(default_factory=list)
    with_ties: bool = False
    #: ``WINDOW w AS (...)`` 子句里的命名窗口定义；绑定阶段展开到 OVER 引用。
    windows: list[NamedWindow] = field(default_factory=list)
    #: ``QUALIFY`` 在窗口计算后、投影去重前过滤行；可引用 SELECT 输出别名与窗口函数。
    qualify: Optional[Expr] = None
    #: ``GROUP BY ALL``：按 SELECT 中所有非聚合、非常量表达式分组。
    group_by_all: bool = False
    #: ``ORDER BY ALL``：按输出列序号 1..N 升序排序。
    order_by_all: bool = False


@dataclass(frozen=True)
class GroupingElement:
    """``GROUP BY`` 里的 GROUPING SETS / ROLLUP / CUBE 元素。"""

    kind: str  # "sets" | "rollup" | "cube"
    #: sets: 每个分组集；rollup/cube: 每项一个表达式。
    items: list[list[Expr]]

    def render(self) -> str:
        if self.kind == "sets":
            inner = ", ".join(
                "(" + ", ".join(render_expr(e) for e in s) + ")" for s in self.items
            )
            return f"GROUPING SETS ({inner})"
        exprs = ", ".join(render_expr(s[0]) for s in self.items)
        return f"{self.kind.upper()} ({exprs})"


@dataclass
class CompoundSelect:
    """集合运算表达式；``ops`` 与 ``parts[1:]`` 一一对应。

    ``order_by`` / ``limit`` 只出现在最外层。``parts`` 允许嵌套
    ``CompoundSelect``，因此解析器可以按 SQL 优先级把 ``INTERSECT`` 收紧。
    """

    parts: list[Union[Select, "CompoundSelect"]]
    all_flags: list[bool]
    ops: list[str] = field(default_factory=list)
    #: 每个集合运算符是否带 ``BY NAME``（按列名对齐）。
    by_name: list[bool] = field(default_factory=list)
    order_by_all: bool = False
    order_by: list[OrderItem] = field(default_factory=list)
    limit: Optional[Union[int, ParamRef]] = None
    offset: Optional[Union[int, ParamRef]] = None
    with_ties: bool = False


# ---------------------------------------------------------------------------
# 语句
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CheckSpec:
    """一条 ``CHECK`` 约束：AST 用于当前语句，token 切片用于目录持久化。"""

    expr: Expr
    tokens: tuple[tuple[str, str], ...] = ()
    name: Optional[str] = None


@dataclass(frozen=True)
class ForeignKeySpec:
    """REFERENCES / FOREIGN KEY 的解析结果；ref_columns 为空时取被引用表主键。"""

    columns: list[str]
    ref_table: str
    ref_columns: list[str] = field(default_factory=list)
    name: Optional[str] = None
    on_delete: str = "RESTRICT"
    on_update: str = "RESTRICT"
    #: SET NULL / SET DEFAULT 的列级动作；空表示作用于全部外键列。
    on_delete_columns: list[str] = field(default_factory=list)
    on_update_columns: list[str] = field(default_factory=list)
    match_type: str = "SIMPLE"
    deferrable: bool = False
    initially_deferred: bool = False
    #: ALTER TABLE ADD CONSTRAINT ... NOT VALID：只约束新行，存量行暂不校验。
    not_valid: bool = False


@dataclass(frozen=True)
class ColumnDef:
    name: str
    type: TypeSpec
    nullable: bool = True
    primary_key: bool = False
    unique: bool = False
    default: Optional[Expr] = None
    checks: tuple[CheckSpec, ...] = ()
    references: Optional[ForeignKeySpec] = None
    primary_deferrable: bool = False
    primary_initially_deferred: bool = False
    unique_deferrable: bool = False
    unique_initially_deferred: bool = False


@dataclass(frozen=True)
class TableConstraint:
    """表级约束：复合 PRIMARY KEY、UNIQUE、CHECK 或 FOREIGN KEY。"""

    kind: str  # "PRIMARY KEY" / "UNIQUE" / "CHECK" / "FOREIGN KEY"
    columns: list[str]
    name: Optional[str] = None
    #: PRIMARY KEY / UNIQUE 也可声明延迟检查。
    deferrable: bool = False
    initially_deferred: bool = False
    check: Optional[CheckSpec] = None
    ref_table: Optional[str] = None
    ref_columns: list[str] = field(default_factory=list)
    on_delete: str = "RESTRICT"
    on_update: str = "RESTRICT"
    #: SET NULL / SET DEFAULT 的列级动作；空表示作用于全部外键列。
    on_delete_columns: list[str] = field(default_factory=list)
    on_update_columns: list[str] = field(default_factory=list)
    match_type: str = "SIMPLE"
    deferrable: bool = False
    initially_deferred: bool = False
    #: ALTER TABLE ADD CONSTRAINT ... NOT VALID：只约束新行，存量行暂不校验。
    not_valid: bool = False


@dataclass
class Statement:
    pass


@dataclass
class CreateTable(Statement):
    name: str
    columns: list[ColumnDef]
    if_not_exists: bool = False
    or_replace: bool = False
    constraints: list[TableConstraint] = field(default_factory=list)


@dataclass
class CreateView(Statement):
    """只读视图。``tokens`` 是 ``AS`` 之后查询的词法切片，用于持久化。"""

    name: str
    query: Any
    tokens: list[tuple[str, str]]
    columns: list[str] = field(default_factory=list)
    or_replace: bool = False
    #: ``CREATE MATERIALIZED VIEW``：物理表 + 写路径维护的物化视图。
    materialized: bool = False


@dataclass
class CreateMacro(Statement):
    """CREATE [OR REPLACE] MACRO name(params) AS expr。"""

    name: str
    params: tuple[str, ...]
    body: Expr
    or_replace: bool = False


@dataclass
class DropView(Statement):
    name: str
    if_exists: bool = False
    cascade: bool = False
    #: ``DROP MATERIALIZED VIEW``：目标是物化视图（物理表 + 注册表）。
    materialized: bool = False


@dataclass
class DropTable(Statement):
    names: list[str]
    if_exists: bool = False
    cascade: bool = False


@dataclass
class DropMacro(Statement):
    name: str
    if_exists: bool = False


@dataclass
class CreateTableAs(Statement):
    name: str
    query: Union[Select, CompoundSelect]
    if_not_exists: bool = False
    or_replace: bool = False


@dataclass
class CreateIndex(Statement):
    name: str
    table: str
    columns: list[str]
    unique: bool = False
    if_not_exists: bool = False


@dataclass
class AlterTableAddColumn(Statement):
    table: str
    column: ColumnDef
    if_not_exists: bool = False


@dataclass
class AlterTableAddConstraint(Statement):
    table: str
    constraint: TableConstraint


@dataclass
class AlterTableDropConstraint(Statement):
    table: str
    name: str
    if_exists: bool = False
    #: DROP CONSTRAINT ... CASCADE：同时删除依赖该唯一键的外键。
    cascade: bool = False


@dataclass
class AlterTableAlterConstraint(Statement):
    """``ALTER TABLE ... ALTER CONSTRAINT name``：修改外键的延迟属性。"""

    table: str
    name: str
    #: None 表示保持原值；False 表示 NOT DEFERRABLE。
    deferrable: Optional[bool] = None
    #: None 表示保持原值；False 表示 INITIALLY IMMEDIATE。
    initially_deferred: Optional[bool] = None


@dataclass
class AlterTableValidateConstraint(Statement):
    """``ALTER TABLE ... VALIDATE CONSTRAINT name``：校验 NOT VALID 的存量行。"""

    table: str
    name: str


@dataclass
class AlterTableRenameTable(Statement):
    table: str
    new_name: str


@dataclass
class AlterTableRenameColumn(Statement):
    table: str
    column: str
    new_name: str


@dataclass
class AlterTableAlterDefault(Statement):
    table: str
    column: str
    #: None 表示 DROP DEFAULT；否则为 SET DEFAULT 的字面表达式
    default: Optional[Expr] = None


@dataclass
class AlterTableAlterNullability(Statement):
    table: str
    column: str
    #: False 表示 SET NOT NULL，True 表示 DROP NOT NULL
    nullable: bool


@dataclass
class AlterTableAlterType(Statement):
    table: str
    column: str
    type: TypeSpec
    #: 可选的 USING 表达式；为 None 时按目标类型做隐式 coerce。
    using: Optional[Expr] = None
    #: ALTER COLUMN ... TYPE ... CASCADE：同时删除依赖该列的外键。
    cascade: bool = False


@dataclass
class AlterTableDropColumn(Statement):
    table: str
    column: str
    if_exists: bool = False
    #: DROP COLUMN ... CASCADE：同时删除依赖该列的外键、索引与 CHECK。
    cascade: bool = False


@dataclass
class AlterTableRenameConstraint(Statement):
    table: str
    old_name: str
    new_name: str


@dataclass
class DropIndex(Statement):
    name: str
    if_exists: bool = False
    #: DROP INDEX ... CASCADE：同时删除依赖该唯一索引的外键。
    cascade: bool = False


@dataclass
class Insert(Statement):
    table: str
    columns: Optional[list[str]]
    rows: list[list[Expr]]
    #: ``INSERT ... SELECT`` 的来源；为 None 时使用 ``rows``
    query: Optional[Union[Select, CompoundSelect]] = None
    #: ``INSERT ... DEFAULT VALUES``：按每列默认值写入一行
    default_values: bool = False
    #: ``WITH ... INSERT`` 的作用域
    ctes: list["Cte"] = field(default_factory=list)
    #: ``ON CONFLICT DO NOTHING``：唯一键冲突时跳过该行而不是报错
    on_conflict_nothing: bool = False
    #: ``ON CONFLICT (col, ...)`` 的冲突目标；为 None 时匹配任意唯一索引
    conflict_columns: Optional[list[str]] = None
    #: ``ON CONFLICT ON CONSTRAINT name`` 的约束名；与 conflict_columns 二选一
    conflict_constraint: Optional[str] = None
    #: ``ON CONFLICT DO UPDATE SET ...`` 的赋值；为 None 时不是 DO UPDATE
    on_conflict_update: Optional[list[tuple[str, Expr]]] = None
    #: ``ON CONFLICT DO UPDATE ... WHERE condition``；在旧行上求值
    on_conflict_where: Optional[Expr] = None
    #: ``RETURNING`` 表达式及其可选别名；为 None 时不返回行
    returning: Optional[list["SelectItem"]] = None


@dataclass
class Update(Statement):
    table: str
    assignments: list[tuple[str, Expr]]
    where: Optional[Expr] = None
    returning: Optional[list["SelectItem"]] = None
    ctes: list["Cte"] = field(default_factory=list)
    #: PostgreSQL 的 UPDATE ... FROM；目前只支持单个源表，不支持 JOIN/别名。
    from_table: Optional[str] = None


@dataclass
class Delete(Statement):
    table: str
    where: Optional[Expr] = None
    returning: Optional[list["SelectItem"]] = None
    ctes: list["Cte"] = field(default_factory=list)
    #: PostgreSQL 的 DELETE ... USING；目前只支持单个源表，不支持 JOIN/别名。
    using_table: Optional[str] = None


@dataclass
class Query(Statement):
    select: Select
    ctes: list["Cte"] = field(default_factory=list)
    recursive: bool = False


@dataclass
class ValuesQuery(Statement):
    """``VALUES (expr, ...), (...)`` 行构造，可作为顶层查询或 FROM 数据源。"""

    rows: list[list[Expr]] = field(default_factory=list)


@dataclass
class Cte:
    name: str
    query: Union[Select, CompoundSelect]
    #: 可选显式输出列名；空列表表示不覆盖查询自身的列名。
    columns: list[str] = field(default_factory=list)


@dataclass
class Begin(Statement):
    read_only: bool = False


@dataclass
class Commit(Statement):
    pass


@dataclass
class Rollback(Statement):
    pass


@dataclass
class Savepoint(Statement):
    name: str


@dataclass
class ReleaseSavepoint(Statement):
    name: str


@dataclass
class RollbackToSavepoint(Statement):
    name: str


@dataclass
class SetConstraints(Statement):
    """``SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }``。"""

    names: tuple[str, ...] = ()
    all_constraints: bool = False
    deferred: bool = True


@dataclass
class Explain(Statement):
    """``EXPLAIN [ROBUST] [ANALYZE] <query>``。

    ``ROBUST`` 为 PAR²QO 式选择率敏感性探测：在多个选择率扰动点上重绑同一
    查询，报告估计代价、访问路径与最大代价遗憾比，只读、不执行查询。
    """

    statement: Statement
    analyze: bool = False
    robust: bool = False


@dataclass
class ShowTables(Statement):
    catalog_version: Optional[int] = None
    catalog_time: Optional[str] = None


@dataclass
class ShowViews(Statement):
    catalog_version: Optional[int] = None
    catalog_time: Optional[str] = None


@dataclass
class ShowCatalogVersions(Statement):
    """``SHOW CATALOG VERSIONS [LIMIT n | LIMIT ALL]``：目录版本链，最新在前。

    不带 ``LIMIT`` 时只给最近 ``DEFAULT_SHOW_VERSIONS`` 版：每行都要解压那一版
    目录负载才能列出表名，整窗输出的体量是“版本数 × 表数”，1000 版 × 1000 表
    实测要 4 秒。``LIMIT ALL`` 才要全部。
    """

    limit: Optional[int] = None
    #: ``LIMIT ALL``：显式要求整窗（代价与版本数 × 表数成正比）。
    all_versions: bool = False


@dataclass
class ShowCatalogDiff(Statement):
    """``SHOW CATALOG DIFF BETWEEN <a> AND <b> [AS MIGRATION]``：两版 schema 的差异。

    ``None`` 表示 ``HEAD``（当前版本）。只比 DDL 形状：ANALYZE / TRUNCATE /
    REINDEX 改写的页号与统计不算差异。
    """

    base_version: Optional[int] = None
    target_version: Optional[int] = None
    #: ``AS MIGRATION``：输出可执行的迁移语句而不是差异行。
    as_migration: bool = False


@dataclass
class ShowCommitLog(Statement):
    limit: Optional[int] = None
    #: ``BETWEEN '<开始>' AND '<结束>'``：按提交时刻过滤，两端都含。
    #: 绑定阶段把时间解析成 LSN，执行时按 LSN 区间裁剪，不再逐条比时间串。
    from_time: Optional[str] = None
    to_time: Optional[str] = None


@dataclass
class ShowHistoryWindow(Statement):
    pass


@dataclass
class ShowColumns(Statement):
    table: str
    catalog_version: Optional[int] = None
    catalog_time: Optional[str] = None


@dataclass
class Describe(Statement):
    """``DESCRIBE table`` / ``DESCRIBE SELECT ...``：对齐 DuckDB 的 6 列描述。"""

    source: "str | Statement"

    def render(self) -> str:
        if isinstance(self.source, str):
            return f"DESCRIBE {self.source}"
        return f"DESCRIBE ({self.source.render()})"


@dataclass
class Summarize(Statement):
    """``SUMMARIZE table``：DuckDB 的 12 列列统计。"""

    table: str

    def render(self) -> str:
        return f"SUMMARIZE {self.table}"


@dataclass
class MergeWhen:
    """``MERGE INTO`` 的一条 ``WHEN [NOT] MATCHED [AND cond] THEN ...`` 子句。"""

    matched: bool
    action: str
    condition: Optional[Expr] = None
    assignments: Optional[list] = None
    columns: Optional[list[str]] = None
    values: Optional[list] = None
    default_values: bool = False


@dataclass
class MergeInto(Statement):
    """DuckDB 风格的 ``MERGE INTO target USING source ON ...`` 语句。"""

    target: str
    target_alias: Optional[str]
    source: "str | Statement"
    source_alias: Optional[str]
    on: Expr
    whens: list[MergeWhen]

    def render(self) -> str:
        return f"MERGE INTO {self.target} USING ... ({len(self.whens)} WHEN)"


@dataclass
class Copy(Statement):
    """``COPY table TO/FROM 'path' [(HEADER, DELIMITER ',', QUOTE '"')]``。"""

    direction: str
    table: str
    path: str
    header: bool = True
    delimiter: str = ","
    quote: str = '"'

    def render(self) -> str:
        return f"COPY {self.table} {self.direction} '{self.path}'"


@dataclass
class ShowStorage(Statement):
    """``SHOW STORAGE [FROM table]``：文件级空间账，只读。"""

    table: Optional[str] = None


@dataclass
class ShowStatistics(Statement):
    table: Optional[str] = None
    catalog_version: Optional[int] = None
    catalog_time: Optional[str] = None


@dataclass
class ShowColumnPairStatistics(Statement):
    """``SHOW COLUMN PAIR STATISTICS [FOR table]``：列对联合 NDV 只读视图。"""

    table: Optional[str] = None


@dataclass
class ShowQueryFeedback(Statement):
    """``SHOW QUERY FEEDBACK [FOR table]``：查询反馈选择率模型只读视图。"""

    table: Optional[str] = None


@dataclass
class ShowNdvCalibration(Statement):
    """``SHOW NDV CALIBRATION [FOR table]``：AdaNDV 式 NDV 校正因子只读视图。"""

    table: Optional[str] = None


@dataclass
class ShowJoinFeedback(Statement):
    """``SHOW JOIN FEEDBACK [FOR table]``：等值连接基数反馈只读视图。"""

    table: Optional[str] = None


@dataclass
class ShowCostCalibration(Statement):
    """``SHOW COST CALIBRATION [FOR op]``：算子延迟代价校准只读视图。"""

    op: Optional[str] = None


@dataclass
class ShowPlanHistory(Statement):
    """``SHOW PLAN HISTORY``：HBO 模板执行历史只读视图。"""


@dataclass
class FlushFeedback(Statement):
    """``FLUSH [QUERY] FEEDBACK``：把内存查询反馈快照持久化进目录。"""


@dataclass
class ShowTuningHistory(Statement):
    """``SHOW TUNING HISTORY``：代价门控调优决策的只读审计日志。"""


@dataclass
class ShowWorkloadDrift(Statement):
    """``SHOW WORKLOAD DRIFT USING '<baseline>' [FOR table]``：负载漂移检测。

    "Are Learned DBMS Components Robust to Workload Drift?"（PACMMOD 2026）
    指出自适应组件在负载分布变化时旧模型会失效。用 SQL 模板（字面量归一
    化为 ``?``）分布对照基线 workload 与当前执行窗口，Jensen-Shannon 散度
    给出稳定 / 轻度漂移 / 显著漂移判定，供顾问在自动调优前判断信号是否过期。
    """

    baseline_path: str = ""
    table: Optional[str] = None


@dataclass
class ShowIndexBenefit(Statement):
    """``SHOW INDEX BENEFIT [FOR table] USING '<workload>'``：what-if 索引收益。

    AutoIndexer / Anytime 式代价感知索引选择：对 ``SHOW INDEX SUGGESTIONS``
    的候选索引逐个做绑定器 what-if 模拟（不建真实 B+ 树），量出同一只读
    workload 上的估计代价下降，再扣掉 ``churn × 列数 × 写放大单位代价``，
    给出净收益与是否值得建立。只读、不改目录。
    """

    table: Optional[str] = None
    workload_path: str = ""


@dataclass
class ShowIndexWriteCost(Statement):
    """``SHOW INDEX WRITE COST [FOR table]``：实测索引写放大账本。

    Oracle Automatic Indexing（PVLDB 18(12)）式索引生命周期记账：把每个
    索引在 INSERT/UPDATE 路径上的真实维护次数与 ``idx_scan`` 读命中并列，
    让"只写不读"的负收益索引可核查。
    """

    table: Optional[str] = None


@dataclass
class ShowIndexSuggestion(Statement):
    """``SHOW INDEX SUGGESTIONS [FOR table]``：workload 反馈驱动的索引建议。

    执行期统计每张表上各列被等值/范围/IN 谓词命中的次数（AIM 式的
    反馈信号），对"高频谓词列 + 尚无单列索引"的列给出 ``CREATE INDEX``
    建议；已有索引的列不重复建议。
    """

    table: Optional[str] = None


@dataclass
class ShowClusterSuggestion(Statement):
    """``SHOW CLUSTER SUGGESTIONS [FOR table]``：聚集度反馈驱动。

    对被范围谓词高频命中的列检查页级 zone map 的聚集度：页内 zone 平均
    宽度 / 全表值域跨度 > 0.5 说明行在该列上散落（乱序插入/更新打散），
    建议 ``CLUSTER table (col)`` 重排（PACMMOD 2026 workload-aware
    incremental reclustering 的一次性版本）。
    """

    table: Optional[str] = None


@dataclass
class ShowPlanRegressions(Statement):
    """``SHOW PLAN REGRESSIONS``：查询计划回归检测（QPR-detection 式）。

    EXPLAIN ANALYZE 的每次执行按计划形状（节点类型 + 表名的结构签名）记
    样本：同一查询的最新执行时间 > 历史中位数 2×（且历史 ≥3 个样本）时
    报回归——数据增长/统计过期/索引被删都会以"同一查询变慢"的形式暴露。
    内存账，只保留每查询最近 8 个样本。
    """

    table: Optional[str] = None


@dataclass
class CaptureWorkload(Statement):
    """``CAPTURE WORKLOAD TO '<path>'``：把近期执行的查询/DML 存成 workload 文件。

    索引顾问的评估方法论（"Breaking It Down" VLDB 2024 的 advisor benchmark
    用 workload capture/replay 做 A/B 对比）：执行期记录真实的查询/DML
    语句文本，``REPLAY WORKLOAD FROM`` 可以在调优前后重放同一批语句，量化
    TUNE/索引/聚集的真实收益。
    ``HOLDOUT '<path>'`` 按语句文本哈希确定性划出留出集，供
    ``TUNE INDEXES ... VERIFY`` 在不参与调优的未见语句上做 A/B 评估。
    """

    path: str
    holdout_path: Optional[str] = None
    #: ``HOLDOUT '<path>' BY TEMPLATE``：按 SQL 模板哈希划分，避免同形状
    #: 不同字面量的语句跨训练/留出集泄漏，fitness 评估只测未见查询形状。
    holdout_by_template: bool = False


@dataclass
class ReplayWorkload(Statement):
    """``REPLAY WORKLOAD FROM '<path>'``：重放 workload 文件里的语句。

    逐条执行、每条计时，失败不中断（状态列报 ok/error）——调优前后的
    A/B 对比靠它：同一批语句、同一数据快照，只差物理设计。
    ``REPORT '<path>'`` 把逐条耗时落成 JSONL（可作下一次的 ``BASELINE``）；
    ``BASELINE '<path>'`` 与既有报告逐条对比，输出前后耗时与改善/回归判定。
    """

    path: str
    report_path: Optional[str] = None
    baseline_path: Optional[str] = None


@dataclass
class Tune(Statement):
    """``TUNE INDEXES / TUNE CLUSTER / TUNE STATISTICS [FOR table]``：自驱调优动作。

    AutoIndexer 式落地：``SHOW INDEX SUGGESTIONS`` 的建议不只是给人看的
    ——TUNE 把分值足够高（score ≥ 3，即至少一次等值命中或两次范围命中）
    且写放大可控（churn ≤ 行数 10%）的建议真正落成索引，已有索引的列
    不动，事务内拒绝。
    ``TUNE STATISTICS`` 按同一新鲜度门槛只重采过期表的统计（UTune 式
    不确定性感知），把 ``SHOW PLAN REGRESSIONS`` / ``TUNE INDEXES`` 的
    "先 ANALYZE" 诊断落成动作。
    """

    kind: str = "indexes"
    table: Optional[str] = None
    #: ``TUNE INDEXES [FOR t] VERIFY '<workload>' [REPORT '<out>']``：
    #: 只读 workload 的规划代价 A/B 门控；代价退化时回滚本次索引变更。
    verify_path: Optional[str] = None
    report_path: Optional[str] = None
    #: ``BUDGET n``：what-if 贪心选择至多 n 个边际净收益最高的候选索引
    #: （Anytime/AutoIndexer 式），只把选中的子集落地，再走同一 A/B 门控。
    budget: Optional[int] = None
    #: ``STRICT DRIFT``：VERIFY workload 与当前 SELECT 窗口显著漂移时拒绝调优。
    strict_drift: bool = False
    #: ``TOLERANCE ε``（Esc, VLDB 2025）：边际收益低于首轮收益的 ε 倍即早停，
    #: 避免为低收益候选付写放大与 what-if 计算成本；0 表示跑满 BUDGET。
    tolerance: Optional[float] = None
    #: ``TUNE STATISTICS [FOR t] INVALIDATE FEEDBACK``：重采统计后清空
    #: 该表的 Bespoke-Card EMA 反馈（数据分布大变时旧观测不再可信）。
    invalidate_feedback: bool = False


@dataclass
class ShowUnusedIndexes(Statement):
    """``SHOW UNUSED INDEXES [FOR table]``：索引使用反馈驱动。

    AutoIndexer 的另一半（建索引 vs 删索引）：执行期累计每个索引被
    IndexScan/IndexRangeScan 命中的次数（``idx_scan``），ANALYZE 时清零。
    从未被命中的非约束索引（主键/唯一约束索引不能随手删）建议 DROP——
    索引只写不读是纯写放大。
    """

    table: Optional[str] = None


@dataclass
@dataclass
class Checkpoint(Statement):
    """``CHECKPOINT [SHRINK]``；``SHRINK`` 让维护动作顺手把文件尾还给文件系统。"""

    shrink: bool = False


@dataclass
class Analyze(Statement):
    """``ANALYZE [table] [SAMPLE n]``：扫描表并记录列级统计。"""

    table: Optional[str] = None
    sample: Optional[int] = None


@dataclass
class Reindex(Statement):
    """``REINDEX table``：按堆表当前内容重建该表所有索引。"""

    table: str


@dataclass
class Vacuum(Statement):
    """``VACUUM [FULL] [table] [RETAIN LSN n] [SHRINK]``：回收死版本，可保留历史目标点。

    ``FULL`` 把可见行搬进一条由空闲表低页拼成的新堆页链并重建索引：RID 会
    整体更换，但中间空洞被真正吃回去，随后的 ``SHRINK`` 才能把文件缩到底。
    它与 ``RETAIN`` 互斥（重排会丢掉历史目标点仍需要的旧版本）。

    ``SHRINK`` 在语句提交后尝试把文件尾的空闲页还给操作系统：先 checkpoint，
    再把压在尾部的目录链搬到低页，最后截掉尾页。显式事务里不能用。

    ``PAGES n`` 走按页增量回收：一次只收 n 页里的死版本，不动索引、不复位
    页，靠 ``TableDef.vacuum_cursor_page`` 记住下一窗的起点，因此大表可以
    被一批批地收而不用一次吃下整表。它要求指定表名，且与 ``FULL`` 互斥。
    """

    table: Optional[str] = None
    #: 非 None 时强制走保 RID 的在线回收，并保留该 LSN 仍可见的版本；
    #: VACUUM 结束后结构下界至少停在这里。
    retain_lsn: Optional[int] = None
    #: ``RETAIN TIME '<时间>'``：执行时用提交账本解析成 LSN，再走同一条路径。
    retain_time: Optional[str] = None
    #: ``RETAIN INTERVAL '<时长>'``（秒）：保留“现在 - 时长”起的整段窗口，
    #: 按区间判据而不是单点，等价于 ``Database(history_retention_us=...)``
    #: 的一次性版本。
    retain_interval: Optional[int] = None
    shrink: bool = False
    #: 整表重排到空闲表低页（``VACUUM FULL``）；RID 变化，索引整体重建。
    full: bool = False
    #: ``PAGES n``：只回收这一窗 n 页的死版本（增量路径），None 表示整表。
    pages: Optional[int] = None


@dataclass
class Cluster(Statement):
    """``CLUSTER table (col, ...)``：按列序重排整表（workload-aware reclustering）。

    与 ``VACUUM FULL`` 同样的物理路径（可见行搬进空闲表低页拼成的新页链、
    索引整体重建，中间空洞真正吃回去），但写入顺序按 ``(col, ...)`` 的排序
    键而不是页序——排完的表在页内天然聚集，页级 zone map 的 [min, max] 收窄
    到接近单值，范围/共现剪枝的收益最大化（PACMMOD 2026 式增量重聚类的
    一次性全量版本）。

    与 ``VACUUM FULL`` 一样只保留根元组，历史窗口随之作废；像 PG 一样
    不能在事务块里执行（页链整体切换无法按语句回滚）。
    """

    table: str
    #: 排序键列名（小写）；为空时表必须已按某列聚集过（调用方报错）。
    columns: tuple[str, ...] = ()


@dataclass
class VacuumCatalog(Statement):
    """``VACUUM CATALOG [TO n]``：立刻按页预算收紧目录版本窗口。

    平时版本窗口只在写下一个版本时顺手裁剪，而“批量建完一批表再想省空间”
    的场景并不想为了触发裁剪再改一次 schema。这条语句按页预算（``TO n``
    覆盖配置的 ``--catalog-history-bytes``）当场把窗口压到预算内，重写当前
    版本链头里的水位并回收更老的整条链，返回值里有保留版本数与回收页数。

    它只改历史窗口，不改当前 schema，所以不新增 catalog 版本；与
    ``VACUUM ... SHRINK`` 一样只能在自动提交下执行。
    """

    #: 目标页数预算；None 表示用 ``--catalog-history-bytes`` 配的预算。
    pages: Optional[int] = None
    #: 裁剪提交后立刻把文件尾的空闲页还给操作系统（同 ``VACUUM ... SHRINK``）。
    shrink: bool = False


@dataclass
class Truncate(Statement):
    """``TRUNCATE [TABLE] name [, ...] [CASCADE | RESTRICT]``：清空整表并重建索引。"""

    table: str
    cascade: bool = False
    tables: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        if not self.tables:
            self.tables = [self.table]


__all__ = [
    "Expr",
    "Literal",
    "ColumnRef",
    "Star",
    "UnaryOp",
    "BinaryOp",
    "IsNull",
    "IsTruth",
    "InList",
    "InSubquery",
    "QuantifiedComparison",
    "RowValue",
    "ListLiteral",
    "Subscript",
    "Unnest",
    "GroupingElement",
    "GroupingIndicator",
    "Between",
    "Like",
    "FunctionCall",
    "WindowSpec",
    "Cast",
    "ScalarSubquery",
    "Exists",
    "OrderItem",
    "SelectItem",
    "Join",
    "TableRef",
    "PivotSpec",
    "UnpivotSpec",
    "Select",
    "CompoundSelect",
    "CheckSpec",
    "ForeignKeySpec",
    "ColumnDef",
    "Statement",
    "CreateTable",
    "CreateTableAs",
    "DropTable",
    "CreateIndex",
    "AlterTableAddColumn",
    "AlterTableAddConstraint",
    "AlterTableValidateConstraint",
    "AlterTableDropConstraint",
    "AlterTableAlterType",
    "AlterTableDropColumn",
    "AlterTableRenameConstraint",
    "DropIndex",
    "Insert",
    "Update",
    "Delete",
    "Query",
    "Cte",
    "Begin",
    "Commit",
    "Rollback",
    "Savepoint",
    "ReleaseSavepoint",
    "RollbackToSavepoint",
    "Explain",
    "ShowTables",
    "Checkpoint",
    "Reindex",
    "Vacuum",
    "Cluster",
    "Truncate",
    "render_expr",
    "PURE_READ_STATEMENTS",
]


def _collect_pure_read_statements() -> frozenset[str]:
    """从 AST 类里自动收集“纯读”语句名。

    以前这份名单在 ``Database`` 和 ``Executor`` 里各抄一遍，结果
    ``ShowStorage`` 只进了一处：只读副本上 ``SHOW STORAGE`` 被拒，提示却写着
    “SHOW 可以执行”。改成从类名推导（``Query``/``Select``/``Explain`` 加所有
    ``Show*``），新增 SHOW 语句就不必再同步第二份名单。
    """
    names = {"Query", "Select", "Explain"}
    for obj in list(globals().values()):
        if (
            isinstance(obj, type)
            and issubclass(obj, Statement)
            and obj.__name__.startswith("Show")
        ):
            names.add(obj.__name__)
    return frozenset(names)


PURE_READ_STATEMENTS = _collect_pure_read_statements()
@dataclass(frozen=True)
class Lambda(Expr):
    """DuckDB 的 ``lambda x, i: expr`` 表达式，用于列表高阶函数。"""

    params: tuple[str, ...]
    body: Expr

    def render(self) -> str:
        return f"lambda {', '.join(self.params)}: {self.body.render()}"
