"""表的逻辑结构定义。

这一层只描述"表长什么样"，不负责持久化（那是 catalog 的事），也不负责
读写（那是 heap 的事）。保持纯数据结构的目的是：解析器、优化器、执行器
都可以自由地持有它，而不用担心副作用。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional

from ..datatypes import DataType, TypeSpec
from ..errors import (
    AmbiguousColumnError,
    ColumnNotFoundError,
    NotSupportedError,
    TableNotFoundError,
)
from ..storage.page import INVALID_PAGE_ID


@dataclass(frozen=True)
class Column:
    name: str
    type: TypeSpec
    nullable: bool = True
    primary_key: bool = False
    default: Any = None

    def to_json(self) -> dict:
        return {
            "name": self.name,
            "type": self.type.name,
            "nullable": self.nullable,
            "primary_key": self.primary_key,
            "default": self.default,
        }

    @classmethod
    def from_json(cls, data: dict) -> "Column":
        return cls(
            name=data["name"],
            type=TypeSpec.parse(data["type"]),
            nullable=data.get("nullable", True),
            primary_key=data.get("primary_key", False),
            default=data.get("default"),
        )


@dataclass
class IndexDef:
    """一个索引。

    只支持单列与多列（复合）B+ 树索引；``columns`` 的顺序决定键的拼装顺序。
    """

    name: str
    table: str
    columns: tuple[str, ...]
    unique: bool = False
    root_page: int = INVALID_PAGE_ID
    #: "PRIMARY" / "UNIQUE" 表示由表约束创建的索引；普通 CREATE INDEX 为 None。
    constraint_kind: Optional[str] = None
    #: PRIMARY KEY / UNIQUE 约束的延迟检查；普通 CREATE INDEX 恒为 False。
    deferrable: bool = False
    initially_deferred: bool = False

    def to_json(self) -> dict:
        return {
            "name": self.name,
            "table": self.table,
            "columns": list(self.columns),
            "unique": self.unique,
            "root_page": self.root_page,
            "constraint_kind": self.constraint_kind,
            "deferrable": self.deferrable,
            "initially_deferred": self.initially_deferred,
        }

    @classmethod
    def from_json(cls, data: dict) -> "IndexDef":
        return cls(
            name=data["name"],
            table=data["table"],
            columns=tuple(data["columns"]),
            unique=data.get("unique", False),
            root_page=data.get("root_page", INVALID_PAGE_ID),
            constraint_kind=data.get("constraint_kind"),
            deferrable=bool(data.get("deferrable", False)),
            initially_deferred=bool(data.get("initially_deferred", False)),
        )


@dataclass(frozen=True)
class CheckDef:
    """一条 CHECK 约束；表达式以 token 切片持久化，加载后重新解析绑定。"""

    name: str
    tokens: tuple[tuple[str, str], ...]
    #: ALTER TABLE ADD CONSTRAINT ... NOT VALID 时只检查新行，存量行等待 VALIDATE。
    validated: bool = True

    def to_json(self) -> dict:
        return {
            "name": self.name,
            "tokens": [list(t) for t in self.tokens],
            "validated": self.validated,
        }

    @classmethod
    def from_json(cls, data: dict) -> "CheckDef":
        return cls(
            name=data["name"],
            tokens=tuple((kind, value) for kind, value in data.get("tokens", [])),
            validated=data.get("validated", True),
        )


@dataclass(frozen=True)
class ForeignKeyDef:
    """引用另一张表（或自身）的外键约束；删除动作支持 RESTRICT / CASCADE。"""

    name: str
    columns: tuple[str, ...]
    ref_table: str
    ref_columns: tuple[str, ...]
    on_delete: str = "RESTRICT"
    on_update: str = "RESTRICT"
    #: SET NULL / SET DEFAULT 的列级动作；空表示作用于全部外键列。
    on_delete_columns: tuple[str, ...] = ()
    on_update_columns: tuple[str, ...] = ()
    match_type: str = "SIMPLE"
    deferrable: bool = False
    initially_deferred: bool = False
    #: False 表示通过 ALTER TABLE ... NOT VALID 添加，存量行尚未校验；
    #: 新写入仍由 _check_foreign_keys 正常检查，VALIDATE CONSTRAINT 后转 True。
    validated: bool = True

    def to_json(self) -> dict:
        return {
            "name": self.name,
            "columns": list(self.columns),
            "ref_table": self.ref_table,
            "ref_columns": list(self.ref_columns),
            "on_delete": self.on_delete,
            "on_update": self.on_update,
            "on_delete_columns": list(self.on_delete_columns),
            "on_update_columns": list(self.on_update_columns),
            "match_type": self.match_type,
            "deferrable": self.deferrable,
            "initially_deferred": self.initially_deferred,
            "validated": self.validated,
        }

    @classmethod
    def from_json(cls, data: dict) -> "ForeignKeyDef":
        return cls(
            name=data["name"],
            columns=tuple(data["columns"]),
            ref_table=data["ref_table"],
            ref_columns=tuple(data["ref_columns"]),
            on_delete=data.get("on_delete", "RESTRICT"),
            on_update=data.get("on_update", "RESTRICT"),
            on_delete_columns=tuple(data.get("on_delete_columns", ())),
            on_update_columns=tuple(data.get("on_update_columns", ())),
            match_type=data.get("match_type", "SIMPLE"),
            deferrable=bool(data.get("deferrable", False)),
            initially_deferred=bool(data.get("initially_deferred", False)),
            validated=bool(data.get("validated", True)),
        )


@dataclass
class ColumnStats:
    """一列的 ANALYZE 结果：等值用 n_distinct，范围用 min/max + 简单直方图。"""

    n_distinct: int = 0
    null_frac: float = 0.0
    min_value: object = None
    max_value: object = None
    #: 最小键频次（ℓ−∞）；只在全量 ANALYZE 时精确统计，抽样时为 0（未知）。
    min_freq: int = 0
    #: 最小键频次升序前缀（ℓ₀ 重排下界用）；有界保留，避免高基数列撑大目录。
    degree_prefix: list[int] = field(default_factory=list)
    #: 共享键哈希分区摘要 [rows, ℓ₂², ℓ∞] × 8（PartBound 上界用）；
    #: 只对全量 ANALYZE 的整数键填充，抽样时为空。
    part_groups: list[list[int]] = field(default_factory=list)
    #: 直方图：每项 ``(lo, hi, count)``。数值列等宽，字符串列等频；
    #: 空表示没有范围统计。
    histogram: list[tuple[object, object, int]] = field(default_factory=list)
    #: 数值桶内四分位点 ``(q1, q2, q3)``，与 histogram 一一对应；
    #: 用来放宽"桶内均匀分布"假设（TKHist 式箱内分位数），空则退回均匀插值。
    bucket_quantiles: list[tuple[float, float, float]] = field(default_factory=list)

    @property
    def equality_selectivity(self) -> float:
        # 空表/全 NULL 没有可用等值选择率，交给调用方回退默认值。
        if self.n_distinct <= 0:
            return 0.0
        return max(0.0, min(1.0, (1.0 - self.null_frac) / self.n_distinct))

    def range_selectivity(
        self, low: object | None, high: object | None
    ) -> float | None:
        """用直方图估算 ``low <= col <= high`` 的行占比；无统计返回 None。

        数值桶按区间长度线性折算；字符串桶是等频分桶，无法在不读数据的情况下
        知道桶内分布，命中即按整桶计数。因此字符串范围估算是保守的桶级近似，
        但比固定 0.33 更贴近真实分布。
        """
        if not self.histogram:
            return None
        total = sum(count for _lo, _hi, count in self.histogram)
        if total <= 0:
            return None
        touched = 0.0
        quantiles = self.bucket_quantiles
        for slot, (lo, hi, count) in enumerate(self.histogram):
            if count <= 0 or lo is None or hi is None:
                continue
            if isinstance(lo, (int, float)) and isinstance(hi, (int, float)):
                if hi <= lo:
                    continue
                if high is not None and lo >= high:
                    continue
                if low is not None and hi <= low:
                    continue
                span = float(hi) - float(lo)
                overlap_lo = float(lo) if low is None else max(float(lo), float(low))
                overlap_hi = float(hi) if high is None else min(float(hi), float(high))
                if overlap_hi <= overlap_lo:
                    continue
                qs = quantiles[slot] if slot < len(quantiles) else None
                if qs is None:
                    touched += count * ((overlap_hi - overlap_lo) / span)
                else:
                    # 桶内四分位等频子区间：每段承担 count/4，避免重尾桶均匀
                    # 外推把集中在桶左端的行摊到整个桶宽。
                    bounds = [float(lo), *[float(q) for q in qs], float(hi)]
                    sub_weight = count / 4.0
                    for i in range(4):
                        a, b = bounds[i], bounds[i + 1]
                        if b <= a:
                            # 退化子区间表示集中在 a 的点质量（大量重复值），
                            # 查询覆盖该点即计入整段权重，不静默丢掉。
                            if overlap_lo <= a <= overlap_hi:
                                touched += sub_weight
                            continue
                        ov_lo = max(a, overlap_lo)
                        ov_hi = min(b, overlap_hi)
                        if ov_hi > ov_lo:
                            touched += sub_weight * ((ov_hi - ov_lo) / (b - a))
            else:
                if high is not None and lo > high:
                    continue
                if low is not None and hi < low:
                    continue
                touched += count
        return max(0.0, min(1.0, touched / total))

    def to_json(self) -> dict:
        return {
            "n_distinct": int(self.n_distinct),
            "null_frac": float(self.null_frac),
            "min_value": self.min_value,
            "max_value": self.max_value,
            "min_freq": int(self.min_freq),
            "degree_prefix": [int(v) for v in self.degree_prefix],
            "part_groups": [[int(v) for v in g] for g in self.part_groups],
            "histogram": [[lo, hi, int(count)] for lo, hi, count in self.histogram],
            "bucket_quantiles": [
                [float(q) for q in qs] for qs in self.bucket_quantiles
            ],
        }

    @classmethod
    def from_json(cls, data: dict) -> "ColumnStats":
        histogram = []
        for item in data.get("histogram", []):
            if len(item) == 3:
                histogram.append((item[0], item[1], int(item[2])))
        quantiles = [
            (float(qs[0]), float(qs[1]), float(qs[2]))
            for qs in data.get("bucket_quantiles", [])
            if len(qs) == 3
        ]
        return cls(
            n_distinct=int(data.get("n_distinct", 0)),
            null_frac=float(data.get("null_frac", 0.0)),
            min_value=data.get("min_value"),
            max_value=data.get("max_value"),
            min_freq=int(data.get("min_freq", 0)),
            degree_prefix=[int(v) for v in data.get("degree_prefix", [])],
            part_groups=[[int(v) for v in g] for g in data.get("part_groups", [])],
            histogram=histogram,
            bucket_quantiles=quantiles,
        )


@dataclass
class TableDef:
    name: str
    columns: list[Column]
    root_page: int = INVALID_PAGE_ID
    last_page: int = INVALID_PAGE_ID
    row_count_hint: int = 0
    #: ANALYZE 产生的列统计；空表示尚未分析，仅能使用行数 hint。
    column_stats: dict[str, ColumnStats] = field(default_factory=dict)
    #: ANALYZE 时的可见行数；0 是合法空表，配合 column_stats 判断“分析过没有”。
    stats_rows: int = -1
    #: ANALYZE 实际参与列统计的样本行数；0 表示全量扫描。
    stats_sample_rows: int = 0
    #: 全量 ANALYZE 采到的高频列对联合 NDV（key 为排序后的 "a|b"）。
    #: 用于相关列的等值合取选择率修正（Metis 式 workload 驱动多维统计），
    #: 有界（每表最多 4 对），随目录落盘；空表示无可用列对统计。
    pair_ndv: dict[str, int] = field(default_factory=dict)
    #: 自上次 ANALYZE 以来被 DML 改动的行数（内存账，不落盘）：自动统计
    #: 触发阈值用它判断。显式事务里不触发，统计等事务外的下一条自动提交语句。
    rows_modified_since_analyze: int = 0
    #: 自上次 VACUUM 以来被删掉或改写掉的行数（内存账，不落盘）：自动回收
    #: 的触发阈值用它判断。与 ``rows_modified_since_analyze`` 一样不进
    #: ``to_json``——目录版本按页预算裁剪，派生账落盘会撑破预算语义。
    rows_deleted_since_vacuum: int = 0
    #: 增量回收（``VACUUM ... PAGES n``）的下一窗起点页；``INVALID_PAGE_ID``
    #: 表示上一轮已经扫到链尾、下次从根页重新开始。同样是内存账：它只是
    #: 一个"下次从哪继续"的位置提示，重启后从根页重扫一遍不会有任何错误。
    vacuum_cursor_page: int = INVALID_PAGE_ID
    indexes: dict[str, IndexDef] = field(default_factory=dict)
    checks: dict[str, CheckDef] = field(default_factory=dict)
    foreign_keys: dict[str, ForeignKeyDef] = field(default_factory=dict)

    # -- 列查找 -------------------------------------------------------------

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    def column_index(self, name: str) -> int:
        for i, col in enumerate(self.columns):
            if col.name == name:
                return i
        raise ColumnNotFoundError(
            f"表 {self.name} 没有列 {name!r}",
            hint=f"可用列：{', '.join(self.column_names)}",
        )

    def column(self, name: str) -> Column:
        return self.columns[self.column_index(name)]

    def has_column(self, name: str) -> bool:
        return any(c.name == name for c in self.columns)

    def index_for_columns(self, columns: Iterable[str]) -> Optional[IndexDef]:
        target = tuple(columns)
        for idx in self.indexes.values():
            if idx.columns == target:
                return idx
        return None

    @property
    def primary_key_column(self) -> Optional[Column]:
        for col in self.columns:
            if col.primary_key:
                return col
        return None

    @property
    def primary_index(self) -> Optional[IndexDef]:
        pk = self.primary_key_column
        if pk is None:
            return None
        for idx in self.indexes.values():
            if idx.unique and idx.columns == (pk.name,):
                return idx
        return None

    @property
    def key_specs(self) -> list[TypeSpec]:
        """B+ 树键的类型列表（复合索引时为多列）。"""
        return [self.column(c).type for c in self.columns]

    # -- 序列化 -------------------------------------------------------------

    def to_json(self) -> dict:
        return {
            "name": self.name,
            "columns": [c.to_json() for c in self.columns],
            "root_page": self.root_page,
            "last_page": self.last_page,
            "row_count_hint": self.row_count_hint,
            "column_stats": {k: v.to_json() for k, v in self.column_stats.items()},
            "stats_rows": self.stats_rows,
            "stats_sample_rows": self.stats_sample_rows,
            "pair_ndv": dict(self.pair_ndv),
            "indexes": {k: v.to_json() for k, v in self.indexes.items()},
            "checks": {k: v.to_json() for k, v in self.checks.items()},
            "foreign_keys": {
                k: v.to_json() for k, v in self.foreign_keys.items()
            },
        }

    @classmethod
    def from_json(cls, data: dict) -> "TableDef":
        return cls(
            name=data["name"],
            columns=[Column.from_json(c) for c in data["columns"]],
            root_page=data.get("root_page", INVALID_PAGE_ID),
            last_page=data.get("last_page", INVALID_PAGE_ID),
            row_count_hint=data.get("row_count_hint", 0),
            column_stats={
                k: ColumnStats.from_json(v)
                for k, v in data.get("column_stats", {}).items()
            },
            stats_rows=int(data.get("stats_rows", -1)),
            stats_sample_rows=int(data.get("stats_sample_rows", 0)),
            pair_ndv={
                str(k): int(v)
                for k, v in data.get("pair_ndv", {}).items()
            },
            indexes={
                k: IndexDef.from_json(v) for k, v in data.get("indexes", {}).items()
            },
            checks={
                k: CheckDef.from_json(v) for k, v in data.get("checks", {}).items()
            },
            foreign_keys={
                k: ForeignKeyDef.from_json(v)
                for k, v in data.get("foreign_keys", {}).items()
            },
        )


def validate_table_def(table: TableDef) -> None:
    """建表时的结构校验。宁可建表失败，也不要留下一个语义模糊的表。"""
    if not table.columns:
        raise NotSupportedError("表必须至少有一列")

    seen = set()
    for col in table.columns:
        if col.name in seen:
            raise NotSupportedError(f"列名重复：{col.name}")
        seen.add(col.name)

    pk_cols = [c for c in table.columns if c.primary_key]
    for col in pk_cols:
        if col.nullable:
            # 主键隐含 NOT NULL。这里直接报错，而不是悄悄改成非空——
            # 用户应该知道自己的 DDL 与实际语义有差别。
            raise NotSupportedError(
                f"主键列 {col.name} 不能声明为可空",
                hint="去掉 NULL，或删掉 PRIMARY KEY",
            )

    for idx in table.indexes.values():
        for cname in idx.columns:
            if not table.has_column(cname):
                raise ColumnNotFoundError(
                    f"索引 {idx.name} 引用了不存在的列 {cname!r}"
                )
        if idx.constraint_kind not in (None, "PRIMARY", "UNIQUE"):
            raise NotSupportedError(
                f"索引 {idx.name} 的约束类型非法：{idx.constraint_kind!r}"
            )
        if idx.constraint_kind is not None and not idx.unique:
            raise NotSupportedError(
                f"约束索引 {idx.name} 必须是唯一索引"
            )
        if idx.initially_deferred and not idx.deferrable:
            raise NotSupportedError(
                f"索引 {idx.name} 的 INITIALLY DEFERRED 需要 DEFERRABLE"
            )
        if idx.deferrable and idx.constraint_kind not in ("PRIMARY", "UNIQUE"):
            raise NotSupportedError(
                f"索引 {idx.name} 不是 UNIQUE/PRIMARY 约束，不能声明 DEFERRABLE"
            )

    for name in table.checks:
        if name in table.indexes:
            raise NotSupportedError(
                f"CHECK 约束名 {name!r} 与索引/约束名冲突",
                hint="给 CHECK 换一个名字",
            )

    for name, fk in table.foreign_keys.items():
        if name != fk.name:
            raise NotSupportedError(f"外键 {name!r} 的目录键与名字不一致")
        if name in table.checks or name in table.indexes:
            raise NotSupportedError(
                f"外键名 {name!r} 与 CHECK/索引名冲突",
                hint="给外键换一个名字",
            )
        if len(fk.columns) != len(fk.ref_columns):
            raise NotSupportedError(
                f"外键 {name!r} 的列数与被引用列数不一致"
            )
        if not fk.ref_columns:
            raise NotSupportedError(f"外键 {name!r} 没有被引用列")
        if fk.on_delete not in (
            "RESTRICT",
            "NO ACTION",
            "CASCADE",
            "SET NULL",
            "SET DEFAULT",
        ):
            raise NotSupportedError(
                f"外键 {name!r} 的删除动作非法：{fk.on_delete!r}"
            )
        if fk.on_update not in (
            "RESTRICT",
            "NO ACTION",
            "CASCADE",
            "SET NULL",
            "SET DEFAULT",
        ):
            raise NotSupportedError(
                f"外键 {name!r} 的更新动作非法：{fk.on_update!r}"
            )
        if fk.match_type not in ("SIMPLE", "FULL"):
            raise NotSupportedError(
                f"外键 {name!r} 的 MATCH 类型非法：{fk.match_type!r}"
            )
        if fk.initially_deferred and not fk.deferrable:
            raise NotSupportedError(
                f"外键 {name!r} 的 INITIALLY DEFERRED 需要 DEFERRABLE"
            )
        for cname in fk.columns:
            if not table.has_column(cname):
                raise ColumnNotFoundError(
                    f"外键 {name!r} 引用了本表不存在的列 {cname!r}"
                )
        for action, action_columns, label in (
            (fk.on_delete, fk.on_delete_columns, "ON DELETE"),
            (fk.on_update, fk.on_update_columns, "ON UPDATE"),
        ):
            if not action_columns:
                continue
            if action not in ("SET NULL", "SET DEFAULT"):
                raise NotSupportedError(
                    f"外键 {name!r} 的 {label} 动作 {action!r} "
                    "不支持列级列清单"
                )
            if len(set(action_columns)) != len(action_columns):
                raise NotSupportedError(
                    f"外键 {name!r} 的 {label} 列清单包含重复列"
                )
            for cname in action_columns:
                if cname not in fk.columns:
                    raise NotSupportedError(
                        f"外键 {name!r} 的 {label} 列 {cname!r} "
                        "不属于外键列"
                    )
        if not fk.ref_table:
            raise NotSupportedError(f"外键 {name!r} 缺少被引用表名")


__all__ = [
    "CheckDef",
    "Column",
    "ForeignKeyDef",
    "IndexDef",
    "TableDef",
    "validate_table_def",
]
