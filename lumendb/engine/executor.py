"""执行引擎：把绑定后的计划跑成结果，以及 DDL / DML 的实际落地。

火山模型（Volcano / iterator model）：每个计划节点是一个生成器，一次产出
一行，上游 `next()` 驱动下游。优点是实现简单、内存占用与数据量无关；缺点
是每行有一次函数调用开销。对这个规模的项目，简单可读比几微秒的常数更重要。
"""

from __future__ import annotations

from functools import cmp_to_key
import heapq
import math
import os
import pickle
import struct
import tempfile
from copy import deepcopy
from dataclasses import dataclass, field, fields, is_dataclass, replace
import hashlib
from datetime import datetime, timezone
import random
import re
import time
import uuid
import weakref
from collections import Counter
from typing import Any, Callable, Iterable, Iterator, Optional

from ..catalog.catalog import Catalog
from ..storage.commit_ledger import format_commit_time
from ..catalog.diff import diff_catalogs
from ..catalog.ndv import ColumnSegments, estimate_column
from ..catalog.migration import MANUAL_PREFIX, REVIEW_PREFIX, render_migration
from ..catalog.schema import (
    CheckDef,
    Column,
    ColumnStats,
    ForeignKeyDef,
    IndexDef,
    TableDef,
)
from ..datatypes import DataType, TypeSpec
from ..errors import (
    BinderError,
    CheckViolationError,
    ConstraintViolationError,
    DuplicateKeyError,
    ForeignKeyViolationError,
    IndexAlreadyExistsError,
    NotNullViolationError,
    NotSupportedError,
    TableAlreadyExistsError,
    TableNotFoundError,
    TypeMismatchError,
)
from ..sql.ast import (
    PURE_READ_STATEMENTS,
    AlterTableAddColumn,
    AlterTableAddConstraint,
    AlterTableAlterConstraint,
    AlterTableAlterDefault,
    AlterTableAlterNullability,
    AlterTableAlterType,
    AlterTableDropColumn,
    AlterTableDropConstraint,
    AlterTableRenameColumn,
    AlterTableRenameConstraint,
    AlterTableRenameTable,
    AlterTableValidateConstraint,
    Analyze,
    BinaryOp,
    ColumnRef,
    CreateIndex,
    CreateTable,
    CreateTableAs,
    CreateView,
    CreateMacro,
    Describe,
    Summarize,
    MergeInto,
    Copy,
    DefaultValue,
    Delete,
    DropIndex,
    DropMacro,
    DropTable,
    DropView,
    Expr,
    Explain,
    ForeignKeySpec,
    Insert,
    ColumnDef,
    FunctionCall,
    Literal,
    Query,
    Select,
    Cluster,
    Reindex,
    SetConstraints,
    Vacuum,
    VacuumCatalog,
    Truncate,
    ShowCatalogDiff,
    ShowCatalogVersions,
    ShowColumns,
    ShowColumnPairStatistics,
    ShowQueryFeedback,
    ShowNdvCalibration,
    ShowJoinFeedback,
    ShowPlanHistory,
    ShowCostCalibration,
    ShowPlanHistory,
    FlushFeedback,
    ShowTuningHistory,
    ShowWorkloadDrift,
    ShowIndexBenefit,
    ShowIndexWriteCost,
    ShowCommitLog,
    ShowHistoryWindow,
    ShowIndexSuggestion,
    ShowClusterSuggestion,
    ShowUnusedIndexes,
    ShowPlanRegressions,
    CaptureWorkload,
    ReplayWorkload,
    Tune,
    ShowStatistics,
    ShowStorage,
    ShowTables,
    ShowViews,
    Statement,
    TableConstraint,
    Update,
    render_expr,
)
from ..storage.btree import BPlusTree, KeyCodec
from ..plan.cost import INDEX_WRITE_UNIT_COST
from ..storage.bufferpool import BufferPoolManager
from ..storage.heap import HeapFile, VACUUM_ONLINE_MAX_VERSIONS
from ..storage.history import HistoryWindow
from ..storage.fingerprint import (
    FINGERPRINT_MAX_PAGES,
    PageFingerprints,
    like_required_grams,
    page_matches_range,
    pair_allows_value,
)
from ..storage.page import INVALID_PAGE_ID
from ..storage.pager import PAGE_SIZE
from ..storage.record import RID
from ..storage.recovery import RecoveryManager
from ..storage.lock import (
    LockManager,
    LockMode,
    catalog_resource,
    ddl_resource,
    key_resource,
    row_resource,
    writer_resource,
)
from ..storage.txn import Transaction, TransactionManager
from ..storage.wal import WAL

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

#: 不需要写者锁的语句：纯读、事务/会话控制，以及只读目录查询。
#: ``SET CONSTRAINTS`` 只改事务内存状态，``CHECKPOINT`` 由显式调用方负责。
# 只读副本能执行的语句：纯读名单（AST 自动收集）+ 两条只动会话/刷盘的动作。
_NON_WRITING_STATEMENTS = PURE_READ_STATEMENTS | frozenset(
    {"SetConstraints", "Checkpoint"}
)
from ..plan.binder import (
    AGGREGATE_FUNCTIONS,
    AggregateAccumulatorGroup,
    AggSpec,
    Binder,
    Schema,
    SchemaColumn,
    _Accumulator,
)
from ..sql.parser import parse_sql
from ..plan.binder import _hbo_node_label
from ..plan.nodes import (
    _CURRENT_OUTER,
    Aggregate,
    CteScan,
    Distinct,
    EvalContext,
    Filter,
    IndexInLookup,
    IndexLookup,
    IndexRange,
    IncrementalSort,
    Join,
    Limit,
    LateralJoin,
    AsofJoin,
    GenerateSeries,
    PlanNode,
    Project,
    RecursiveCte,
    Scan,
    SetOp,
    Sort,
    Values,
    Window,
    UnnestSource,
)

HASH_JOIN_SPILL_THRESHOLD = 50000
HASH_JOIN_SPILL_PARTITIONS = 16


#: 会改变 schema 形状（列、索引、视图、约束）的语句。执行前统一抬高
#: ``Catalog.schema_version``，让所有已绑定计划失效。宁可让失败的 DDL 也
#: 多清一次缓存，也不能让旧计划活到新 schema 上。
_SCHEMA_CHANGING_STATEMENTS = {
    CreateTable,
    CreateTableAs,
    CreateView,
    DropView,
    DropTable,
    CreateIndex,
    DropIndex,
    Reindex,
    Truncate,
    AlterTableAddColumn,
    AlterTableDropColumn,
    AlterTableAlterType,
    AlterTableAlterNullability,
    AlterTableAlterDefault,
    AlterTableAddConstraint,
    AlterTableDropConstraint,
    AlterTableAlterConstraint,
    AlterTableValidateConstraint,
    AlterTableRenameTable,
    AlterTableRenameColumn,
    AlterTableRenameConstraint,
}


#: 会重写已有行字节布局的语句子集。行 undo 闭包按事务进行时的 schema
#: 解码行；这些语句一旦执行，回滚时同一条记录按旧列序解码就错位
#: （实测 ``DROP COLUMN + INSERT + ROLLBACK`` 直接 ``ValueError``）。
#: 纯目录语句（CREATE/DROP INDEX、REINDEX、加约束、改默认值、改可空性、
#: 改名等）不动行字节，行 undo 在场时照样能执行——目录 undo 与行 undo
#: 各自独立，顺序已固定为行在前。``ALTER ... ALTER CONSTRAINT`` 只翻转
#: 内存里约束对象的 deferrable 标记，同属这一类。
_ROW_LAYOUT_CHANGING_STATEMENTS = {
    Truncate,
    AlterTableAddColumn,
    AlterTableDropColumn,
    AlterTableAlterType,
    AlterTableRenameColumn,
}


@dataclass
class ColumnMeta:
    name: str
    type: TypeSpec


@dataclass
class Result:
    columns: list[ColumnMeta] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    affected: int = 0
    tag: str = ""
    notice: Optional[str] = None


#: ``SHOW CATALOG VERSIONS`` 不带 LIMIT 时显示多少版。每行要解压那一版目录
#: 才能列出表名，整窗输出体量是“版本数 × 表数”：1000 版 × 1000 表实测 4.3s。
DEFAULT_SHOW_VERSIONS = 100


class Executor:
    def __init__(
        self,
        buffer_pool: BufferPoolManager,
        catalog: Catalog,
        txns: TransactionManager,
        wal: WAL,
        disk=None,
        locks: Optional[LockManager] = None,
        read_only: bool = False,
        concurrent_dml: bool = False,
        vacuum_online_max_versions: int = VACUUM_ONLINE_MAX_VERSIONS,
        history: Optional[HistoryWindow] = None,
        commit_clock: Optional[Callable[[str], int]] = None,
        commit_stamp_clock: Optional[Callable[[int], int]] = None,
        history_retention_us: int = 0,
    ) -> None:
        self._bp = buffer_pool
        self._catalog = catalog
        self._txns = txns
        self._wal = wal
        #: 历史读水位；直接构造 Executor 的旧测试可以传 None，此时 AS OF
        #: 会明确报"未接入历史窗口"，而不是退回当前读。
        self._history = history
        #: 把 ``AS OF`` 的时间字面量解析成提交 LSN 的钩子；由 Database 注入。
        #: 直接构造 Executor 的旧测试拿不到它，此时按时间回溯会明确报错。
        self._commit_clock = commit_clock
        #: 微秒时间戳 -> 提交 LSN；自动保留策略用它算 VACUUM 的截止点。
        self._commit_stamp_clock = commit_stamp_clock
        #: 自动保留最近多久的历史（微秒）；0 = 关闭，VACUUM 照旧推进到最新。
        self._history_retention_us = max(0, int(history_retention_us))
        #: 用户标量宏表（CREATE MACRO），挂在 catalog 上随连接/执行器共享。
        if not hasattr(self._catalog, "macros"):
            self._catalog.macros = {}
        self.macros: dict[str, CreateMacro] = self._catalog.macros
        #: 页级 zone map 的选择率提示钩子（规划器调用；只读、单向收紧）。
        #: 与 macros 同样挂在 catalog 上，供 Binder 在不依赖执行器实例的情况下
        #: 访问写路径已经维护的每页 [min,max]，不进目录序列化。
        self._catalog.zone_equality_selectivity = (
            self._zone_equality_selectivity
        )
        self._locks = locks if locks is not None else LockManager()
        #: 写并发模式：DML 不拿数据库写者锁，由行/键锁 + 页 latch 保护。
        self._concurrent_dml = concurrent_dml
        #: 在线 VACUUM 的物理版本上限；由 Database 下传，便于按内存预算配置。
        self._vacuum_online_max_versions = max(1, int(vacuum_online_max_versions))
        #: 当前语句是否是 DDL/schema 变更（目录锁要持有到事务结束、页回滚
        #: 必须走物理路径）。run() 每条语句都重设。
        self._schema_statement = False
        #: 只读副本标记。必须在执行器入口再拦一次：线协议会话直接调用
        #: ``Executor.run``，绕过了 ``Database._run`` 里的只读检查。
        self._read_only = read_only
        self._disk = disk if disk is not None else getattr(buffer_pool, "disk", None)
        self._txn: Optional[Transaction] = None
        #: EXPLAIN ANALYZE 期间按节点累计的执行统计
        self._profile: Optional[dict[int, list]] = None
        #: EXPLAIN ANALYZE 期间 Scan 节点跳过的页数（指纹/zone map 剪枝）
        self._profile_pruned: dict[int, int] = {}
        #: 索引顾问的 workload 统计：table -> column -> {"eq"/"range"/"in": n}
        #: 每次 Scan 节点求值时累计（只读，不影响执行计划）。
        self._workload: dict[str, dict[str, dict[str, int]]] = {}
        #: workload capture（顾问评估方法论）：近期执行的查询/DML 文本，
        #: 有界 1000 条，Database.execute 入口记录；CAPTURE WORKLOAD TO 落盘。
        self._workload_log: list[str] = []
        #: 等值列对共现统计（复合索引建议）：table -> (col_a, col_b) ->
        #: 同一查询里两列同时被等值命中的次数（AutoIndexer 式复合索引选择）。
        self._workload_pairs: dict[str, dict[tuple[str, str], int]] = {}
        #: 等值前缀 + 范围后缀共现统计：[等值列] + [范围列] 复合索引建议
        #: （DB2 AutoAdmin 式列序规则，匹配绑定器的 composite prefix range）。
        self._workload_eq_range: dict[str, dict[tuple[str, str], int]] = {}
        #: 索引使用统计（AutoIndexer 式 idx_scan）：table -> index_name ->
        #: 被 IndexScan/IndexRangeScan 命中的次数；ANALYZE 时清零（统计窗口）。
        self._index_usage: dict[str, dict[str, int]] = {}
        #: 索引写放大账本：table -> index_name -> INSERT/UPDATE 维护次数
        self._index_writes: dict[str, dict[str, int]] = {}
        #: 计划回归检测（QPR-detection 式）：计划形状签名 → 最近执行样本
        #: （毫秒）。同一查询的最新执行 > 历史中位数 2× 时报回归。
        self._plan_history: dict[tuple, list[float]] = {}
        #: 当前语句的 ``$n`` 绑定值；run() 每次覆盖，子查询 binder 共享
        self._params: list[Any] = []
        #: 当前语句的 CTE 作用域；子查询执行时复用
        self._active_ctes: dict[str, Any] = {}
        #: 递归 CTE 当前轮的工作表，只在执行递归节点期间有值
        self._recursive_rows: dict[str, list[tuple]] = {}
        #: 非递归 CTE 的物化结果：``id(CteScan.child)`` -> 行列表。
        #: 同一条语句内多次引用同一个 CTE 时子计划只算一遍；run() 每条语句清空。
        #: 用 child 对象身份做键：同一 CTE 的多次引用共享同一个绑定好的 child。
        self._cte_materialized: dict[int, list[tuple]] = {}
        #: CHECK 约束 token -> 编译后谓词；DDL 改约束时键会变化，无需主动失效
        self._check_cache: dict[tuple, Any] = {}
        #: 已绑定计划缓存：``(id(stmt), schema_version)`` -> (弱引用, 计划, 列, CTE)。
        #: 只缓存无参数语句：``$n`` 在绑定阶段被折成字面量，键里必须含参数，
        #: 而参数每次都变，缓存没有意义。弱引用保证 AST 被解析缓存淘汰后不会
        #: 把新对象的 ``id`` 误当成旧计划。
        self._plan_cache: dict[tuple[int, int], tuple] = {}
        self._plan_cache_limit = 256
        #: B+ 树内部页解码缓存（跨语句共享）：(页号, pageLSN, 页版本号) -> (keys, children)。
        #: DDL 改变 schema_version 时整体清空：页号可能被新索引复用。
        self._internal_page_cache: dict[tuple[int, int, int], tuple] = {}
        self._internal_cache_version = -1
        #: 物化视图注册表（会话级）：name -> {bases, incremental, reason, query}。
        #: 物理行在真实表里（事务一致、崩溃安全），注册表只存定义与路由。
        self._mviews: dict[str, dict] = {}
        #: INSERT 执行期间收集的追加行，供增量 delta 使用；语句边界清空。
        self._mv_pending: Optional[dict] = None
        self._mv_delta_seq = 0
        self._mv_fallback_count = 0
        #: 引擎内部维护 MV 表时置 True，放行只读守卫。
        self._mv_internal_write = False
        #: 写入路径虚拟分段元数据（零成本 NDV，arXiv:2603.24606）：
        #: table -> {"valid": bool, "columns": [ColumnSegments]}
        self._ndv_stats: dict[str, dict] = {}
        #: 代价门控调优决策的只读审计日志（有界 100 条，不落盘）。
        self._tuning_history: list[dict] = []
        #: LIKE 页级指纹剪枝跳过的页数（可观测）
        self._fp_pruned_pages = 0
        #: 页级 zone map 剪枝跳过的页数（可观测）
        self._zone_pruned_pages = 0
        self.binder = self._new_binder()
        #: Grace hash join 落盘阈值（可在测试里调小触发分区路径）
        self._hash_spill_threshold = HASH_JOIN_SPILL_THRESHOLD
        self._hash_spill_events = 0

    # ------------------------------------------------------------------
    # 公共入口
    # ------------------------------------------------------------------

    def run(
        self,
        stmt: Statement,
        txn: Transaction,
        params: Optional[list[Any]] = None,
    ) -> Result:
        self._txn = txn
        self._schema_statement = type(stmt) in _SCHEMA_CHANGING_STATEMENTS
        if self._schema_statement and self._history is not None:
            # 当前 schema 只能安全解码"DDL 之后"的数据页；把历史下界抬到
            # DDL 开始前的 WAL 位置，AS OF 不会拿新 schema 解旧页。
            self._history.advance(self._wal.next_lsn)
        if (
            txn.capture_row_undo
            and type(stmt) in _ROW_LAYOUT_CHANGING_STATEMENTS
        ):
            raise NotSupportedError(
                "逻辑保存点事务未升级，不能执行 DDL/TRUNCATE",
                detail="结构变更依赖页原像回滚，绕过 Database 直接执行会破坏行 undo 的 RID/槽位假设",
                hint="通过 Database/线协议执行以升级成物理保存点，或改用 --physical-savepoints",
            )
        if self._read_only and type(stmt).__name__ not in _NON_WRITING_STATEMENTS:
            raise NotSupportedError(
                "只读副本拒绝写入",
                detail=f"语句 {type(stmt).__name__} 不是只读语句",
                hint="SELECT / EXPLAIN / SHOW 可以执行，写操作需要在主库完成",
            )
        self._acquire_writer_lock(stmt, txn)
        if type(stmt) in _SCHEMA_CHANGING_STATEMENTS:
            # DDL 可能替换表/索引对象、改列形状；绑定计划缓存按版本号失效。
            # TRUNCATE/REINDEX 只换根页、不改 schema 形状，不新增目录版本。
            self._catalog.bump_schema(shape=type(stmt) not in {Truncate, Reindex})
        self._params = list(params) if params else []
        self._recursive_rows = {}
        self._cte_materialized = {}
        # Binder 保存 CTE 作用域和参数；每条语句必须从干净的作用域开始，
        # 否则上一条 WITH 的 CTE 会泄漏到下一句（曾经确实泄漏过）。
        self.binder = self._new_binder()
        self._hash_spill_events = 0
        self.binder.params = self._params
        # DDL 必须能真正撤回（TRUNCATE/DROP 会在原地清空堆页），所以在这条
        # schema 语句执行期间强制关闭"逻辑回滚"；DML 仍走逻辑路径。
        # VACUUM 同理：并发模式下自动提交的 VACUUM 允许执行（见 _vacuum），
        # 但它会重排/压实堆页、重建索引页；若按逻辑回滚处理，断电后 loser
        # 无法撤销半截重建，索引项会整片消失（seed 7 cut=38 的
        # index.entry_missing）。CLUSTER 走同一条物理路径（页链整体切换 +
        # 索引重建），同样强制记物理原像。
        _structural_undo = self._schema_statement or isinstance(
            stmt, (Vacuum, VacuumCatalog, Cluster)
        )
        _physical_undo = self._concurrent_dml and _structural_undo
        if _physical_undo:
            self._bp._undo_override.value = False
        try:
            if isinstance(stmt, Query):
                return self._select(stmt, txn)
            if isinstance(stmt, Insert):
                result = self._insert(stmt, txn)
                self._mv_after_dml(txn, stmt.table, "insert")
                return result
            if isinstance(stmt, Update):
                result = self._update(stmt, txn)
                self._mv_after_dml(txn, stmt.table, "change")
                if result.affected:
                    self._ndv_invalidate(stmt.table)
                return result
            if isinstance(stmt, Delete):
                result = self._delete(stmt, txn)
                self._mv_after_dml(txn, stmt.table, "change")
                if result.affected:
                    self._ndv_invalidate(stmt.table)
                return result
            if isinstance(stmt, CreateTable):
                return self._create_table(stmt, txn)
            if isinstance(stmt, CreateTableAs):
                return self._create_table_as(stmt, txn)
            if isinstance(stmt, CreateView):
                return self._create_view(stmt, txn)
            if isinstance(stmt, CreateMacro):
                return self._create_macro(stmt)
            if isinstance(stmt, Describe):
                return self._describe(stmt, txn)
            if isinstance(stmt, Summarize):
                return self._summarize(stmt, txn)
            if isinstance(stmt, MergeInto):
                result = self._merge(stmt, txn)
                self._mv_after_dml(txn, stmt.target, "change")
                if result.affected:
                    self._ndv_invalidate(stmt.target)
                return result
            if isinstance(stmt, Copy):
                return self._copy(stmt, txn)
            if isinstance(stmt, DropView):
                return self._drop_view(stmt, txn)
            if isinstance(stmt, DropMacro):
                return self._drop_macro(stmt)
            if isinstance(stmt, AlterTableAddColumn):
                return self._alter_add_column(stmt, txn)
            if isinstance(stmt, AlterTableAddConstraint):
                return self._alter_add_constraint(stmt, txn)
            if isinstance(stmt, AlterTableAlterConstraint):
                return self._alter_alter_constraint(stmt, txn)
            if isinstance(stmt, AlterTableDropConstraint):
                return self._alter_drop_constraint(stmt, txn)
            if isinstance(stmt, AlterTableValidateConstraint):
                return self._alter_validate_constraint(stmt, txn)
            if isinstance(stmt, AlterTableAlterDefault):
                return self._alter_default(stmt, txn)
            if isinstance(stmt, AlterTableAlterNullability):
                return self._alter_nullability(stmt, txn)
            if isinstance(stmt, AlterTableAlterType):
                return self._alter_type(stmt, txn)
            if isinstance(stmt, AlterTableDropColumn):
                return self._alter_drop_column(stmt, txn)
            if isinstance(stmt, AlterTableRenameTable):
                self._catalog.rename_table(txn, stmt.table, stmt.new_name)
                return Result(
                    tag="ALTER TABLE",
                    notice=f"表已重命名为 {stmt.new_name.lower()}",
                )
            if isinstance(stmt, AlterTableRenameColumn):
                self._catalog.rename_column(
                    txn, stmt.table, stmt.column, stmt.new_name
                )
                return Result(
                    tag="ALTER TABLE",
                    notice=(
                        f"列 {stmt.column.lower()} 已重命名为 "
                        f"{stmt.new_name.lower()}"
                    ),
                )
            if isinstance(stmt, AlterTableRenameConstraint):
                return self._alter_rename_constraint(stmt, txn)
            if isinstance(stmt, DropTable):
                return self._drop_table(stmt, txn)
            if isinstance(stmt, CreateIndex):
                return self._create_index(stmt, txn)
            if isinstance(stmt, DropIndex):
                return self._drop_index(stmt, txn)
            if isinstance(stmt, Analyze):
                return self._analyze(stmt, txn)
            if isinstance(stmt, Reindex):
                return self._reindex(stmt, txn)
            if isinstance(stmt, Vacuum):
                return self._vacuum(stmt, txn)
            if isinstance(stmt, VacuumCatalog):
                return self._vacuum_catalog(stmt, txn)
            if isinstance(stmt, Cluster):
                return self._cluster(stmt, txn)
            if isinstance(stmt, Truncate):
                return self._truncate(stmt, txn)
            if isinstance(stmt, SetConstraints):
                return self._set_constraints(stmt, txn)
            if isinstance(stmt, ShowTables):
                return self._show_tables(stmt)
            if isinstance(stmt, ShowViews):
                return self._show_views(stmt)
            if isinstance(stmt, ShowCatalogVersions):
                return self._show_catalog_versions(stmt)
            if isinstance(stmt, ShowCatalogDiff):
                return self._show_catalog_diff(stmt)
            if isinstance(stmt, ShowCommitLog):
                return self._show_commit_log(stmt)
            if isinstance(stmt, ShowHistoryWindow):
                return self._show_history_window(stmt)
            if isinstance(stmt, ShowColumns):
                return self._show_columns(stmt)
            if isinstance(stmt, ShowStorage):
                return self._show_storage(stmt)
            if isinstance(stmt, ShowStatistics):
                return self._show_statistics(stmt)
            if isinstance(stmt, ShowColumnPairStatistics):
                return self._show_column_pair_statistics(stmt)
            if isinstance(stmt, ShowQueryFeedback):
                return self._show_query_feedback(stmt)
            if isinstance(stmt, ShowNdvCalibration):
                return self._show_ndv_calibration(stmt)
            if isinstance(stmt, ShowJoinFeedback):
                return self._show_join_feedback(stmt)
            if isinstance(stmt, ShowPlanHistory):
                return self._show_plan_history(stmt)
            if isinstance(stmt, ShowCostCalibration):
                return self._show_cost_calibration(stmt)
            if isinstance(stmt, FlushFeedback):
                return self._flush_feedback()
            if isinstance(stmt, ShowTuningHistory):
                return self._show_tuning_history(stmt)
            if isinstance(stmt, ShowWorkloadDrift):
                return self._show_workload_drift(stmt)
            if isinstance(stmt, ShowIndexBenefit):
                return self._show_index_benefit(stmt)
            if isinstance(stmt, ShowIndexWriteCost):
                return self._show_index_write_cost(stmt)
            if isinstance(stmt, ShowIndexSuggestion):
                return self._show_index_suggestions(stmt)
            if isinstance(stmt, ShowClusterSuggestion):
                return self._show_cluster_suggestions(stmt)
            if isinstance(stmt, ShowUnusedIndexes):
                return self._show_unused_indexes(stmt)
            if isinstance(stmt, ShowPlanRegressions):
                return self._show_plan_regressions(stmt)
            if isinstance(stmt, CaptureWorkload):
                return self._capture_workload(stmt)
            if isinstance(stmt, ReplayWorkload):
                return self._replay_workload(stmt, txn)
            if isinstance(stmt, Tune):
                return self._tune(stmt, txn)
            if isinstance(stmt, Explain):
                return self._explain(stmt)
            if isinstance(stmt, Statement) and type(stmt).__name__ == "Checkpoint":
                RecoveryManager(
                    self._disk, self._wal, self._bp, self._txns, self._history
                ).checkpoint()
                return Result(tag="CHECKPOINT")
            raise NotSupportedError(
                f"语句 {type(stmt).__name__} 尚未实现",
                hint="BEGIN / COMMIT / ROLLBACK 由会话层处理",
            )
        finally:
            if _physical_undo:
                self._bp._undo_override.value = None
            self._txn = None
            if type(stmt) in _SCHEMA_CHANGING_STATEMENTS:
                # DDL 结束（无论成败）后页号可能被复用或替换，内部页解码缓存
                # 整体作废。只靠 `_tree_for` 里的版本比对不够：索引构建过程中
                # 缓存已经被喂进新条目、版本号也被拉到新值，事后就不会再清。
                self._internal_page_cache.clear()
                self._internal_cache_version = self._catalog.schema_version

    # ------------------------------------------------------------------
    # 查询
    # ------------------------------------------------------------------

    def _acquire_writer_lock(self, stmt: Statement, txn: Transaction) -> None:
        """写并发的入口：DML 只由行/键锁保护，其它写语句拿 DDL 锁。

        分配与顺序：

        * **DML**（INSERT/UPDATE/DELETE）：**不再**拿全库写者锁。它们要保护的
          冲突（同一行、同一唯一键、父子行的引用）由 `row_resource` /
          `key_resource` 在真正写之前逐条申请；
        * **DDL 与维护语句**（建删表/索引/视图、ALTER、VACUUM、TRUNCATE、
          REINDEX）：拿 `ddl_resource()` 的 X 锁，持到事务结束——schema 形状
          变化不能与另一个 DDL 并发，也不能与"正在跑的 DML"并发；
        * 目录保存另有 `catalog_resource()` 的短锁（见 `_persist_catalog`）。

        全部走 ``try_acquire`` 快速失败（40001）：语句级串行化还在，阻塞等锁
        会造出"持语句锁等行锁、持行锁等语句锁"的环，而等待图看不见这种环。
        """
        if type(stmt).__name__ in _NON_WRITING_STATEMENTS:
            return
        if isinstance(stmt, (Insert, Update, Delete)):
            return
        self._acquire_or_fail(
            txn,
            ddl_resource(),
            LockMode.EXCLUSIVE,
            "另一个事务正在执行 DDL / 维护语句",
            "等它 COMMIT / ROLLBACK 后重试；schema 变更不能并发",
        )

    def _acquire_or_fail(
        self,
        txn: Transaction,
        resource: tuple,
        mode: LockMode,
        message: str,
        hint: str,
    ) -> None:
        """申请一把锁；拿不到就 40001（不等待）。"""
        if self._locks.try_acquire(txn.xid, resource, mode):
            return
        holder = next(
            (x for x in self._locks.holders(resource) if x != txn.xid), None
        )
        from ..errors import SerializationError

        raise SerializationError(
            message,
            detail=(
                f"resource={resource[0]} holder_xid={holder} "
                f"waiter_xid={txn.xid}"
            ),
            hint=hint,
        )

    def _lock_row(
        self,
        table: TableDef,
        rid: RID,
        txn: Transaction,
        *,
        wait: bool = False,
    ) -> None:
        """给一行拿 X 锁（改/删之前）。

        ``wait=True`` 只给并发 DML 的自动提交 UPDATE 用：语句没有语句级写
        锁，行锁是唯一冲突点，阻塞等到前一个写者结束才能做锁后重读。显式
        事务仍然快速失败，避免把事务快照冻结在等锁前的旧版本上。
        """
        resource = row_resource(table.name, rid)
        if wait:
            # 热点行自动提交会串行排队；慢盘上 100 次更新可超过默认 10s 等锁上限。
            self._locks.acquire(txn.xid, resource, LockMode.EXCLUSIVE, timeout=30.0)
            return
        self._acquire_or_fail(
            txn,
            resource,
            LockMode.EXCLUSIVE,
            f"行 {table.name}{tuple(rid)} 正被另一个事务修改",
            "重试事务；并发改同一行在快照隔离下必须失败",
        )

    def _lock_parent_row(self, table: TableDef, rid: RID, txn: Transaction) -> None:
        """外键校验命中父行后拿 S 锁（等价 PostgreSQL 的 FOR KEY SHARE）。

        没有它：T1 删父行、T2 插子行可以"都成功"，提交后就是悬空引用。
        """
        self._acquire_or_fail(
            txn,
            row_resource(table.name, rid),
            LockMode.SHARED,
            f"被引用行 {table.name}{tuple(rid)} 正被另一个事务修改",
            "重试事务；外键校验期间父行不能改/删",
        )

    def _lock_key(
        self, table: TableDef, idx: IndexDef, key: list[Any], txn: Transaction
    ) -> None:
        """给唯一索引的一个键拿 X 锁（插/删索引项之前）。"""
        if not idx.unique or key is None:
            return
        self._acquire_or_fail(
            txn,
            key_resource(table.name, idx.name, tuple(key)),
            LockMode.EXCLUSIVE,
            f"唯一键 {table.name}.{idx.name}{tuple(key)} 正被另一个事务修改",
            "重试事务；唯一性判断必须等对方提交/回滚",
        )

    def _persist_catalog(self, txn: Transaction) -> None:
        """目录保存：短锁 + 整份落盘（目录是单根指针 + 页链）。

        并发写模式下 DML 的保存用**阻塞获取、保存完立即释放**：否则每个
        发生过分裂的写事务会把目录锁握到提交，别的写者只能收 40001。
        DDL 仍然持锁到事务结束。
        """
        hold = not self._concurrent_dml or txn.catalog_hold
        if self._concurrent_dml and not hold:
            self._locks.acquire(txn.xid, catalog_resource(), LockMode.EXCLUSIVE)
        else:
            self._acquire_or_fail(
                txn,
                catalog_resource(),
                LockMode.EXCLUSIVE,
                "另一个事务正在保存目录",
                "重试事务；目录保存是整链重写，必须独占",
            )
        if self._schema_statement:
            txn.catalog_hold = True
            hold = True
        try:
            # 并发 DML 的目录页不能物理回滚：A 保存目录后回滚，旧镜像会把
            # B 随后保存的新根一起抹掉，重启后整棵新子树失联。
            if (
                self._concurrent_dml
                and not self._schema_statement
                and not txn.physical_savepoint
            ):
                with self._bp.logical_undo_scope():
                    self._catalog.mark_dirty()
                    self._catalog.persist(txn)
            else:
                self._catalog.mark_dirty()
                self._catalog.persist(txn)
        finally:
            if not hold:
                self._locks.release(txn.xid, catalog_resource())

    def describe(self, stmt: Statement, params: Optional[list[Any]] = None) -> list[ColumnMeta]:
        """只绑定、不执行，返回语句的结果列。

        扩展协议的 Describe(Portal) 需要 RowDescription，但绝不能为了拿列
        信息去执行一条 INSERT/UPDATE/DELETE——那会让同一条 DML 在
        Describe + Execute 中被执行两次。这里复用 Binder，只做静态绑定。
        """
        self._txn = None
        self._params = list(params) if params else []
        self.binder = self._new_binder()
        try:
            if isinstance(stmt, Query):
                _, cols = self.binder.bind_query(stmt)
                return [ColumnMeta(c.name, c.type) for c in cols]
            if isinstance(stmt, Insert):
                table = self._catalog.get_table(stmt.table)
                if stmt.query is not None:
                    # bind_query 自己会绑定 CTE；这里不能再先 bind_ctes，
                    # 否则同一个 CTE 会被注册两次并报重名。
                    if stmt.ctes:
                        self.binder.bind_query(
                            Query(select=stmt.query, ctes=stmt.ctes)
                        )
                    else:
                        self.binder.bind_select(stmt.query)
                elif stmt.ctes:
                    self.binder.bind_ctes(stmt.ctes)
                schema = Schema(
                    [SchemaColumn(table.name, c.name, c.type) for c in table.columns]
                )
                _, cols = self.binder.bind_returning(stmt.returning, schema)
                return [ColumnMeta(c.name, c.type) for c in cols]
            if isinstance(stmt, (Update, Delete)):
                table = self._catalog.get_table(stmt.table)
                if stmt.ctes:
                    self.binder.bind_ctes(stmt.ctes)
                schema = Schema(
                    [SchemaColumn(table.name, c.name, c.type) for c in table.columns]
                )
                _, cols = self.binder.bind_returning(stmt.returning, schema)
                return [ColumnMeta(c.name, c.type) for c in cols]
            if isinstance(stmt, Explain):
                return [ColumnMeta("plan", TypeSpec(DataType.TEXT))]
            if isinstance(stmt, ShowViews):
                return [
                    ColumnMeta("view", TypeSpec(DataType.TEXT)),
                    ColumnMeta("definition", TypeSpec(DataType.TEXT)),
                ]
            if isinstance(stmt, ShowTables):
                return [
                    ColumnMeta("table", TypeSpec(DataType.TEXT)),
                    ColumnMeta("columns", TypeSpec(DataType.INT)),
                    ColumnMeta("rows", TypeSpec(DataType.BIGINT)),
                ]
            return []
        finally:
            self._txn = None

    def _hbo_context_for(self, stmt) -> tuple[str, str, str]:
        key = hashlib.sha256(_ast_template(stmt).encode("utf-8")).hexdigest()
        stats = []
        for tname, table in sorted(self._catalog.tables.items()):
            cs = {
                c: int(s.n_distinct)
                for c, s in sorted(table.column_stats.items())
                if s.n_distinct > 0
            }
            stats.append((tname, int(table.stats_rows), tuple(cs.items())))
        stats_sig = hashlib.sha256(repr(stats).encode("utf-8")).hexdigest()[:16]
        return key, stats_sig, _hbo_bucket(self._catalog, stmt)

    def _apply_hbo_to_plan(
        self, plan: PlanNode, hbo: Optional[dict[str, float]]
    ) -> None:
        """把命中的 HBO 历史行数写回计划节点的 estimated，供 EXPLAIN/代价展示。"""
        if not hbo:
            return

        def walk(node: PlanNode) -> None:
            est = getattr(node, "estimated", None)
            actual = hbo.get(_hbo_node_label(node))
            if est is not None and actual is not None and actual >= 0 and est.rows > 0:
                scale = min(max(actual / est.rows, 0.05), 20.0)
                node.estimated = replace(
                    est,
                    rows=max(1.0, actual),
                    cpu=est.cpu * scale,
                    reason=(
                        (est.reason + "；HBO 历史基数")
                        if est.reason
                        else "HBO 历史基数"
                    ),
                )
            for child in node.children():
                walk(child)

        walk(plan)

    def _select(self, stmt: Query, txn: Transaction) -> Result:
        cached = self._plan_from_cache(stmt)
        if cached is None:
            context = self._hbo_context_for(stmt)
            self._catalog.feedback.set_hbo_context(*context)
            try:
                plan, out_cols = self.binder.bind_query(stmt)
                self._apply_hbo_to_plan(plan, self._catalog.feedback.hbo_lookup())
                ctes = dict(self.binder.ctes)
                if not self._params:
                    self._remember_plan(stmt, plan, out_cols, ctes)
            finally:
                self._catalog.feedback.clear_hbo_context()
        else:
            plan, out_cols, ctes = cached
        width = len(out_cols)
        self._active_ctes = dict(ctes)
        try:
            materialized = [tuple(r)[:width] for r in self._execute(plan, txn)]
        finally:
            self._active_ctes = {}
        return Result(
            columns=[ColumnMeta(c.name, c.type) for c in out_cols],
            rows=materialized,
            tag=f"SELECT {len(materialized)}",
        )

    def _plan_from_cache(self, stmt: Query):
        key = (id(stmt), self._catalog.schema_version)
        entry = self._plan_cache.get(key)
        if entry is None:
            return None
        ref, plan, cols, ctes = entry
        if ref() is not stmt:
            # AST 被解析缓存淘汰后又释放，id 可能被新对象复用：绝不认错。
            self._plan_cache.pop(key, None)
            return None
        return plan, cols, ctes

    def _remember_plan(self, stmt: Query, plan, cols, ctes) -> None:
        try:
            ref = weakref.ref(stmt)
        except TypeError:  # pragma: no cover - AST 目前都支持弱引用
            return
        if len(self._plan_cache) >= self._plan_cache_limit:
            # 按插入顺序淘汰一条，而不是 clear() 全清：常量各不相同的点查
            # 会轮询几百条 SQL，全清会让每一轮都重新绑定所有语句。
            self._plan_cache.pop(next(iter(self._plan_cache)))
        self._plan_cache[(id(stmt), self._catalog.schema_version)] = (
            ref, plan, cols, ctes,
        )

    def _new_binder(self) -> Binder:
        binder = Binder(
            self._catalog,
            self._params,
            history=self._history,
            clock=self._commit_clock,
        )
        binder.subquery_runner = self._run_subquery
        binder.macros = self.macros
        return binder

    def _run_subquery(
        self,
        select,
        outer_ctx: Optional[EvalContext],
        outer_schemas: list[Schema],
    ):
        # 子查询可以引用外层列。绑定阶段把外层 schema 链交给新 Binder；
        # 执行阶段把外层行挂到 contextvar，计划内所有 EvalContext 都会
        # 继承它，从而沿 parent 链读取对应层级的列。
        binder = self._new_binder()
        binder.outer_schemas = list(outer_schemas)
        binder.ctes = dict(self._active_ctes or self.binder.ctes)
        plan, _ = binder.bind_select(select)
        token = _CURRENT_OUTER.set(outer_ctx)
        try:
            return list(self._execute(plan, self._require_txn()))
        finally:
            _CURRENT_OUTER.reset(token)

    def _require_txn(self) -> Transaction:
        if self._txn is None:
            raise BinderError("没有活动事务")
        return self._txn

    # -- 计划执行 -------------------------------------------------------

    def _execute(self, node: PlanNode, txn: Transaction) -> Iterator[tuple]:
        if self._profile is None:
            yield from self._execute_inner(node, txn)
            return
        start = time.perf_counter()
        rows = 0
        try:
            for row in self._execute_inner(node, txn):
                rows += 1
                yield row
        finally:
            entry = self._profile.get(id(node))
            if entry is None:
                self._profile[id(node)] = [
                    time.perf_counter() - start,
                    1,
                    rows,
                ]
            else:
                entry[0] += time.perf_counter() - start
                entry[1] += 1
                entry[2] += rows

    def _execute_inner(self, node: PlanNode, txn: Transaction) -> Iterator[tuple]:
        if isinstance(node, Values):
            yield from node.rows
            return
        if isinstance(node, CteScan):
            if node.recursive:
                yield from self._recursive_rows.get(node.name, [])
            else:
                assert node.child is not None
                if node.no_materialize:
                    yield from self._execute(node.child, txn)
                    return
                # 同一个 CTE 的多次引用共享同一个 child 对象；用它的 id 做键，
                # 第一次引用把子计划物化，后续引用直接回放。CTE 都是纯读、
                # 没有 random()/now()，物化只省重复计算、不改结果。
                key = id(node.child)
                cached = self._cte_materialized.get(key)
                if cached is None:
                    child = node.child
                    # 递归 CTE 的占位节点每轮读不同的 _recursive_rows，缓存
                    # 会把它钉在第一轮，递归永不终止——它必须逐轮重算。
                    if isinstance(child, CteScan) and child.recursive:
                        yield from self._execute(child, txn)
                        return
                    cached = list(self._execute(child, txn))
                    self._cte_materialized[key] = cached
                yield from cached
            return
        if isinstance(node, RecursiveCte):
            yield from self._recursive_cte(node, txn)
            return
        if isinstance(node, Scan):
            if self._profile is not None:
                # 页级剪枝（指纹/zone map）在扫描生成器内部累计；profile 模式下
                # 把每条 Scan 节点实际跳过的页数单独记账，EXPLAIN ANALYZE
                # 里可见（可观测性，不参与任何判据）。
                fp0 = self._fp_pruned_pages
                zn0 = self._zone_pruned_pages
                yield from self._scan(node, txn)
                self._profile_pruned[id(node)] = (
                    self._profile_pruned.get(id(node), 0)
                    + self._fp_pruned_pages - fp0
                    + self._zone_pruned_pages - zn0
                )
            else:
                yield from self._scan(node, txn)
            self._tally_workload(node)
            return
        if isinstance(node, IndexLookup):
            yield from self._index_lookup(node, txn)
            return
        if isinstance(node, IndexInLookup):
            yield from self._index_in_lookup(node, txn)
            return
        if isinstance(node, IndexRange):
            yield from self._index_range(node, txn)
            return
        if isinstance(node, SetOp):
            yield from self._set_op(node, txn)
            return
        if isinstance(node, Filter):
            assert node.child is not None and node.predicate is not None
            for row in self._execute(node.child, txn):
                ctx = EvalContext(row)
                if _truthy(node.predicate(ctx)):
                    yield row
            return
        if isinstance(node, Join):
            self._tally_workload(node)
            yield from self._join(node, txn)
            return
        if isinstance(node, LateralJoin):
            assert node.left is not None and node.right is not None
            width = len(node.right.columns)
            for left_row in self._execute(node.left, txn):
                token = _CURRENT_OUTER.set(
                    EvalContext(left_row, parent=_CURRENT_OUTER.get())
                )
                try:
                    right_rows = list(self._execute(node.right, txn))
                finally:
                    _CURRENT_OUTER.reset(token)
                matched = False
                for right_row in right_rows:
                    combined = left_row + right_row
                    if node.on is None or node.on(EvalContext(combined)):
                        matched = True
                        yield combined
                if not matched and node.kind == "LEFT":
                    yield left_row + (None,) * width
            return
        if isinstance(node, AsofJoin):
            assert (
                node.left is not None
                and node.right is not None
                and node.left_key_fn is not None
                and node.right_key_fn is not None
            )
            right_rows = list(self._execute(node.right, txn))
            width = len(node.right.columns)
            want_max = node.cmp_op in (">=", ">")
            for left_row in self._execute(node.left, txn):
                best = None
                best_key = None
                for right_row in right_rows:
                    ctx = EvalContext(left_row + right_row)
                    if any(not _truthy(fn(ctx)) for fn in node.eq_fns):
                        continue
                    lk, rk = node.left_key_fn(ctx), node.right_key_fn(ctx)
                    if lk is None or rk is None:
                        continue
                    if node.cmp_op == ">=" and not lk >= rk:
                        continue
                    if node.cmp_op == ">" and not lk > rk:
                        continue
                    if node.cmp_op == "<=" and not lk <= rk:
                        continue
                    if node.cmp_op == "<" and not lk < rk:
                        continue
                    if best is None or (rk > best_key if want_max else rk < best_key):
                        best, best_key = right_row, rk
                if best is not None:
                    yield left_row + best
                elif node.kind == "ASOF LEFT":
                    yield left_row + (None,) * width
            return
        if isinstance(node, Aggregate):
            yield from self._aggregate(node, txn)
            return
        if isinstance(node, Project):
            assert node.child is not None
            unnest_positions = [
                i for i, fn in enumerate(node.exprs)
                if getattr(fn, "_unnest", False)
            ]
            for row in self._execute(node.child, txn):
                ctx = EvalContext(row)
                vals = [fn(ctx) for fn in node.exprs]
                if not unnest_positions:
                    yield tuple(vals)
                    continue
                seqs = [vals[pos] for pos in unnest_positions]
                max_len = max((len(s) for s in seqs if s is not None), default=0)
                for k in range(max_len):
                    out = list(vals)
                    for pos, seq in zip(unnest_positions, seqs):
                        out[pos] = seq[k] if seq is not None and k < len(seq) else None
                    yield tuple(out)
            return
        if isinstance(node, UnnestSource):
            assert node.child is not None and node.expr_fn is not None
            for row in self._execute(node.child, txn):
                seq = node.expr_fn(
                    EvalContext(row, parent=_CURRENT_OUTER.get())
                )
                if seq is None:
                    raise BinderError("UNNEST requires a single list or array as input")
                if isinstance(seq, (list, tuple)):
                    for pos, item in enumerate(seq, 1):
                        yield row + ((item, pos) if node.ordinality else (item,))
                else:
                    raise NotSupportedError(
                        "FROM UNNEST 的参数必须是列表或数组"
                    )
            return
        if isinstance(node, GenerateSeries):
            assert (
                node.child is not None
                and node.start_fn is not None
                and node.end_fn is not None
            )
            for row in self._execute(node.child, txn):
                ctx = EvalContext(row, parent=_CURRENT_OUTER.get())
                start, end = node.start_fn(ctx), node.end_fn(ctx)
                step = (
                    node.step_fn(ctx)
                    if node.step_fn is not None
                    else 1
                )
                if start is None or end is None or step is None:
                    continue
                if any(
                    isinstance(x, bool) or not isinstance(x, int)
                    for x in (start, end, step)
                ):
                    raise BinderError("GENERATE_SERIES 的参数必须是整数")
                if step == 0:
                    raise BinderError("GENERATE_SERIES 的步长不能为 0")
                value = start
                pos = 0
                if node.exclusive_end:
                    cond = (lambda v: v < end) if step > 0 else (lambda v: v > end)
                else:
                    cond = (lambda v: v <= end) if step > 0 else (lambda v: v >= end)
                while cond(value):
                    pos += 1
                    yield row + ((value, pos) if node.ordinality else (value,))
                    value += step
            return
        if isinstance(node, Distinct):
            assert node.child is not None
            width = node.limit_columns or len(node.columns)
            seen: set = set()
            for row in self._execute(node.child, txn):
                if node.on_indices:
                    key = tuple(row[i] for i in node.on_indices)
                else:
                    key = tuple(row[:width])
                if key in seen:
                    continue
                seen.add(key)
                yield row
            return
        if isinstance(node, Sort):
            yield from self._sort(node, txn)
            return
        if isinstance(node, Window):
            yield from self._window(node, txn)
            return
        if isinstance(node, Limit):
            yield from self._limit(node, txn)
            return
        raise NotSupportedError(f"计划节点 {type(node).__name__} 无法执行")

    def _index_lookup(self, node: IndexLookup, txn: Transaction) -> Iterator[tuple]:
        table = self._catalog.get_table(node.table)
        index = table.indexes.get(node.index_name)
        if index is not None:
            self._note_index_use(table.name, index.name)
        if index is None:
            # 索引在计划生成之后被删掉了：退化成全表扫描，并按原索引键复核。
            # AS OF 必须把目标点一起带过去，不能退化成当前读。
            scan = Scan(
                columns=node.columns,
                table=node.table,
                alias=node.alias,
                as_of_lsn=node.as_of_lsn,
                as_of_time=node.as_of_time,
            )
            positions = [table.column_index(c) for c in node.index_columns]
            for values in self._scan(scan, txn):
                if all(values[pos] == key for pos, key in zip(positions, node.key)):
                    yield tuple(values)
            return
        tree = self._tree_for(table, index)
        heap = HeapFile(self._bp, table, self._txns)
        entries = None
        target = node.as_of_lsn
        floor = 0
        if target is not None:
            entries, floor = self._as_of_context(int(target))
        for rid in tree.lookup(txn, list(node.key)):
            if entries is None:
                values = heap.get(txn, rid)
            else:
                values = heap.get_at(
                    rid,
                    entries,
                    int(target),
                    assume_committed_before=floor,
                    strict_unknown_xmax=True,
                )
            if values is None:
                continue
            # 索引项可能陈旧（删除/更新后不摘项，等 VACUUM 回收）：以堆里的
            # 目标版本为准复核键，否则会把已经改走键的行当成命中返回。
            if self._key_for(table, index, values) != list(node.key):
                continue
            yield tuple(values)

    def _index_in_lookup(
        self, node: IndexInLookup, txn: Transaction
    ) -> Iterator[tuple]:
        """``IN (v1, v2, ...)``：逐键点查，去重后输出。

        一个 RID 的索引列只能有一个值，正常情况下不会被两个键同时命中；
        但陈旧索引项可能让旧键指向新行，复核仍以堆里的目标版本为准。用
        ``seen`` 再兜一层，避免任何路径下同一行被输出两次。
        """
        table = self._catalog.get_table(node.table)
        index = table.indexes.get(node.index_name)
        if index is not None:
            self._note_index_use(table.name, index.name)
        if index is None:
            # 计划生成后索引被删：退化成全表扫描 + 原位复核（AS OF 一并带过去）。
            scan = Scan(
                columns=node.columns,
                table=node.table,
                alias=node.alias,
                as_of_lsn=node.as_of_lsn,
                as_of_time=node.as_of_time,
            )
            positions = [table.column_index(c) for c in node.index_columns]
            wanted = {tuple(key) for key in node.keys}
            for values in self._scan(scan, txn):
                if tuple(values[pos] for pos in positions) in wanted:
                    yield tuple(values)
            return
        tree = self._tree_for(table, index)
        heap = HeapFile(self._bp, table, self._txns)
        entries = None
        target = node.as_of_lsn
        floor = 0
        if target is not None:
            entries, floor = self._as_of_context(int(target))
        seen: set[int] = set()
        # 命中 ORDER BY 消除排序时按键序走（升序或降序），输出自然有序；
        # 否则维持书写顺序（去重后的 keys 已固化在计划里，不改既有契约）。
        # IN 是内存点查，反向只是一次 sorted，不碰 B+ 树的并发遍历协议。
        probe_keys = (
            sorted(node.keys, reverse=node.order_by_reverse)
            if node.order_by_prefix
            else node.keys
        )
        prefix_width = len(index.columns) if index is not None else 1
        for key in probe_keys:
            key_list = list(key)
            if len(key_list) < prefix_width:
                # 复合索引的最左前缀 IN 探测：短键先走前缀范围定位
                candidates = (
                    rid
                    for _, rid in tree.scan_range(
                        prefix_width, low=tuple(key_list), high=tuple(key_list)
                    )
                )
            else:
                candidates = tree.lookup(txn, key_list)
            for rid in candidates:
                if rid in seen:
                    continue
                if entries is None:
                    values = heap.get(txn, rid)
                else:
                    values = heap.get_at(
                        rid,
                        entries,
                        int(target),
                        assume_committed_before=floor,
                        strict_unknown_xmax=True,
                    )
                if values is None:
                    continue
                actual_key = self._key_for(table, index, values)
                if (
                    actual_key is None
                    or tuple(actual_key[: len(key_list)]) != tuple(key_list)
                ):
                    continue
                seen.add(rid)
                yield tuple(values)

    def _index_range(self, node: IndexRange, txn: Transaction) -> Iterator[tuple]:
        table = self._catalog.get_table(node.table)
        index = table.indexes.get(node.index_name)
        if index is not None:
            self._note_index_use(table.name, index.name)
        if index is None:
            yield from self._scan(
                Scan(
                    columns=node.columns,
                    table=node.table,
                    alias=node.alias,
                    as_of_lsn=node.as_of_lsn,
                    as_of_time=node.as_of_time,
                ),
                txn,
            )
            return
        tree = self._tree_for(table, index)
        heap = HeapFile(self._bp, table, self._txns)
        prefix = len(node.index_columns)
        entries = None
        target = node.as_of_lsn
        floor = 0
        if target is not None:
            entries, floor = self._as_of_context(int(target))
        for key, rid in tree.scan_range(
            prefix,
            low=node.low,
            high=node.high,
            low_inclusive=node.low_inclusive,
            high_inclusive=node.high_inclusive,
        ):
            if entries is None:
                values = heap.get(txn, rid)
            else:
                values = heap.get_at(
                    rid,
                    entries,
                    int(target),
                    assume_committed_before=floor,
                    strict_unknown_xmax=True,
                )
            if values is None:
                continue
            row_key = self._key_for(table, index, values)
            bound = tuple(key[:prefix])
            if row_key is None or tuple(row_key[: len(bound)]) != bound:
                continue  # 陈旧索引项：这一行的目标键已不在该范围内
            if (
                node.prefix_equal
                and tuple(row_key[: len(node.prefix_equal)])
                != tuple(node.prefix_equal)
            ):
                # 复合边界是整段 tuple 比较：a=1 AND b>2 的下界 (1,2)
                # 也放过 a=2 的行，必须按等值前缀复核。
                continue
            if node.like_prefix is not None:
                # 字符串后继 upper bound 在多数 collation 下安全，但仍按原始
                # 字面前缀复核一次：一是防 Unicode 进位/排序规则差异，二是
                # 防 TEXT / VARCHAR 混排时的边界走偏。字符串列才走这条路径。
                value = row_key[0]
                if not isinstance(value, str) or not value.startswith(
                    node.like_prefix
                ):
                    continue
            yield tuple(values)

    def _record_feedback(self, plan: PlanNode, profile: dict[int, list]) -> None:
        """EXPLAIN ANALYZE 后把 Filter 节点的实际选择率记入反馈模型。

        selectivity = Filter 实际输出行 / 表真实行数。Scan 的 eq/range hints
        提供 (列, 操作符, 值)；等值提示只有列名（值未知），按列聚合记录。
        分母用表真实行数而不是 Scan 读入量——zone map 剪枝后的读入量
        系统性偏高（剪掉的页本来就不含匹配行），拿它做分母会把选择率高估。
        """
        def walk(node: PlanNode) -> None:
            if isinstance(node, Filter):
                child = node.children()[0] if node.children() else None
                if isinstance(child, Scan):
                    out = profile.get(id(node))
                    if out is not None and out[2] > 0:
                        table = child.table.lower() if child.table else ""
                        if not table:
                            return
                        # 分母用表真实行数；无行数提示时退回 Scan 读入量
                        try:
                            total = self._catalog.get_table(child.table).row_count_hint
                        except Exception:
                            total = 0
                        inp = profile.get(id(child))
                        denominator = total if total > 0 else (inp[2] if inp else 0)
                        if denominator <= 0:
                            return
                        sel = out[2] / denominator
                        if 0.0 < sel < 1.0:
                            try:
                                stats_map = self._catalog.get_table(child.table).column_stats
                            except Exception:
                                stats_map = {}
                            eq_values = {
                                c.lower(): v
                                for c, op, v in child.range_hints
                                if op == "="
                                and isinstance(v, (int, float))
                                and not isinstance(v, bool)
                            }

                            def _numeric_bounds(column: str):
                                stats = stats_map.get(column.lower())
                                if stats is None:
                                    return None
                                lo, hi = stats.min_value, stats.max_value
                                if (
                                    isinstance(lo, (int, float))
                                    and isinstance(hi, (int, float))
                                    and not isinstance(lo, bool)
                                    and not isinstance(hi, bool)
                                    and hi > lo
                                ):
                                    return (float(lo), float(hi))
                                return None

                            for column in child.eq_hints:
                                self._catalog.feedback.record(
                                    table, column, "=", None, sel
                                )
                                eq_value = eq_values.get(column.lower())
                                if eq_value is not None:
                                    self._catalog.feedback.record(
                                        table, column, "=", eq_value, sel,
                                        numeric_bounds=_numeric_bounds(column),
                                    )
                            for column, op, value in child.range_hints:
                                bounds = (
                                    _numeric_bounds(column)
                                    if isinstance(value, (int, float))
                                    and not isinstance(value, bool)
                                    else None
                                )
                                self._catalog.feedback.record(
                                    table, column, op, value, sel,
                                    numeric_bounds=bounds,
                                )
            for child in node.children():
                walk(child)

        walk(plan)

    def _record_ndv_feedback(self, plan: PlanNode, profile: dict[int, list]) -> None:
        """EXPLAIN ANALYZE 对无过滤单列 GROUP BY 的精确 NDV 观测（AdaNDV 式）。

        ``SELECT a FROM t GROUP BY a`` 的输出行数就是列 a 的精确非 NULL NDV；
        把它与当前 ``column_stats.n_distinct`` 比较，按 EMA 记下
        ``实际 / 估计`` 乘性校正因子，供零成本 NDV 刷新与抽样 ANALYZE 使用。
        带 WHERE / JOIN / LIMIT 的分组不记——那些输出行数不是列 NDV。
        """
        def _plain_scan(node: Optional[PlanNode]) -> Optional[Scan]:
            while isinstance(node, Project):
                node = node.children()[0] if node.children() else None
            return node if isinstance(node, Scan) else None

        def walk(node: PlanNode) -> None:
            if (
                isinstance(node, Aggregate)
                and node.grouping_sets is None
                and not node.aggs
                and len(node.group_columns) == 1
            ):
                scan = _plain_scan(node.child)
                if scan is not None and scan.table:
                    out = profile.get(id(node))
                    if out is not None and out[2] > 0:
                        table = scan.table.lower()
                        col = node.group_columns[0].lower()
                        try:
                            stats = self._catalog.get_table(table).column_stats.get(col)
                        except Exception:
                            stats = None
                        self._catalog.feedback.record_ndv(
                            table,
                            col,
                            actual=float(out[2]),
                            estimated=stats.n_distinct if stats else None,
                        )
            for child in node.children():
                walk(child)

        walk(plan)

    def _record_join_feedback(self, plan: PlanNode, profile: dict[int, list]) -> None:
        """EXPLAIN ANALYZE 对内连接键集合记录真实输出行数 / 估计行数（ISOMER 式）。

        只记 INNER + 等值哈希键 + 两侧都能追溯到基表的连接；别名通过子树的
        ``Scan.alias`` 还原。反馈按规范化键集合作乘性因子纠正列间相关性/
        数据偏斜带来的残余基数误差，``SHOW JOIN FEEDBACK`` 只读暴露。
        """
        def _scan_map(node: PlanNode) -> dict[str, str]:
            out: dict[str, str] = {}

            def walk(n: PlanNode) -> None:
                if isinstance(n, Scan) and n.table:
                    table = n.table.lower()
                    out[table] = table
                    if n.alias:
                        out[n.alias.lower()] = table
                for child in n.children():
                    walk(child)

            walk(node)
            return out

        def walk(node: PlanNode) -> None:
            if (
                isinstance(node, Join)
                and node.kind == "INNER"
                and node.hash_keys
                and node.join_eqs
            ):
                out = profile.get(id(node))
                est = node.estimated.rows if node.estimated else 0.0
                if out is not None and out[2] > 0 and est > 0:
                    alias_map = _scan_map(node)
                    bases = set(alias_map.values())
                    pairs = []
                    for (ta, ca), (tb, cb) in node.join_eqs:
                        ba = alias_map.get(ta.lower())
                        bb = alias_map.get(tb.lower())
                        if ba is None or bb is None or ba not in bases or bb not in bases:
                            pairs = []
                            break
                        pairs.append(((ba, ca.lower()), (bb, cb.lower())))
                    if pairs:
                        self._catalog.feedback.record_join(
                            pairs, actual=float(out[2]), estimated=float(est)
                        )
            for child in node.children():
                walk(child)

        walk(plan)

    def _tally_join_hints(self, node: Join) -> None:
        """连接查询的 ON 等值列也计入 workload（连接列建索引收益大）。

        AIM 式反馈信号覆盖连接谓词：``a JOIN b ON a.k = b.k`` 高频出现时，
        两侧 k 列都值得索引。表名按书写形式（可能是别名；别名场景统计落在
        别名下，顾问只是不建议，不是错误）。
        """
        for (table_a, col_a), (table_b, col_b) in node.join_eqs:
            if not table_a:
                continue
            cols = self._workload.setdefault(table_a, {})
            entry = cols.setdefault(col_a, {"eq": 0, "range": 0, "in": 0})
            entry["eq"] += 1
            if table_b:
                cols_b = self._workload.setdefault(table_b, {})
                entry_b = cols_b.setdefault(col_b, {"eq": 0, "range": 0, "in": 0})
                entry_b["eq"] += 1

    def _tally_workload(self, node) -> None:
        """索引顾问的 workload 累计：等值/范围/IN 谓词列各计一次。

        只读统计，不影响执行计划；用于 ``SHOW INDEX SUGGESTIONS`` 的反馈
        信号（AIM 式：真实 workload 决定建什么索引，而不是拍脑袋）。
        Scan 节点记单表谓词；Join 节点记 ON 等值连接列。
        """
        if isinstance(node, Join):
            self._tally_join_hints(node)
            return
        if not isinstance(node, Scan):
            return
        table = node.table.lower() if node.table else ""
        if not table:
            return
        cols = self._workload.setdefault(table, {})
        eq_columns = [c for c in node.eq_hints]
        for column in eq_columns:
            entry = cols.setdefault(column, {"eq": 0, "range": 0, "in": 0})
            entry["eq"] += 1
        # 复合索引建议：同一 Scan 里两列同时被等值命中 → 列对共现 +1
        # （AutoIndexer 式复合索引选择；单列等值不够时复合索引才体现收益）。
        if len(eq_columns) >= 2:
            pairs = self._workload_pairs.setdefault(table, {})
            for i in range(len(eq_columns)):
                for j in range(i + 1, len(eq_columns)):
                    pair = tuple(sorted((eq_columns[i], eq_columns[j])))
                    pairs[pair] = pairs.get(pair, 0) + 1
        range_columns: list[str] = []
        for hint in node.range_hints:
            # range_hints 是 (column, op, bound) 三元组；等值（op == "="）
            # 已由 eq_hints 记过，这里只统计真范围（>、>=、<、<=）
            if hint[1] == "=":
                continue
            entry = cols.setdefault(hint[0], {"eq": 0, "range": 0, "in": 0})
            entry["range"] += 1
            if hint[0] not in range_columns:
                range_columns.append(hint[0])
        for column, _values in node.in_hints:
            entry = cols.setdefault(column, {"eq": 0, "range": 0, "in": 0})
            entry["in"] += 1
        for column, items in node.or_range_hints:
            entry = cols.setdefault(column, {"eq": 0, "range": 0, "in": 0})
            entry["range"] += len(items)
            if column not in range_columns:
                range_columns.append(column)
        # 等值列在前、范围列在后：绑定器 _try_composite_range 正好识别这种列序
        if eq_columns and range_columns:
            eq_range = self._workload_eq_range.setdefault(table, {})
            for eq_col in eq_columns:
                for rng_col in range_columns:
                    if eq_col == rng_col:
                        continue
                    key = (eq_col, rng_col)
                    eq_range[key] = eq_range.get(key, 0) + 1

    def _note_index_use(self, table_name: str, index_name: str) -> None:
        """索引使用统计（AutoIndexer 式 idx_scan）：IndexScan 命中一次 +1。"""
        usage = self._index_usage.setdefault(table_name.lower(), {})
        usage[index_name.lower()] = usage.get(index_name.lower(), 0) + 1

    def _note_index_write(self, table_name: str, index_name: str) -> None:
        """索引写放大账（Oracle Automatic Indexing 式）：DML 维护一次 +1。"""
        writes = self._index_writes.setdefault(table_name.lower(), {})
        writes[index_name.lower()] = writes.get(index_name.lower(), 0) + 1

    def _scan(self, node: Scan, txn: Transaction) -> Iterator[tuple]:
        table = self._catalog.get_table(node.table)
        heap = HeapFile(self._bp, table, self._txns)
        if node.as_of_lsn is not None:
            yield from self._scan_as_of(node, table, heap)
            return
        skip = self._like_prunable_pages(table, node.like_hints)
        like_pages = len(skip)
        skip |= self._range_prunable_pages(table, node.range_hints)
        range_pages = len(skip) - like_pages
        skip |= self._pair_prunable_pages(table, node.pair_hints)
        pair_pages = len(skip) - like_pages - range_pages
        skip |= self._in_prunable_pages(table, node.in_hints)
        in_pages = len(skip) - like_pages - range_pages - pair_pages
        skip |= self._or_range_prunable_pages(table, node.or_range_hints)
        or_range_pages = (
            len(skip) - like_pages - range_pages - pair_pages - in_pages
        )
        skip |= self._is_null_prunable_pages(table, node.is_null_hints)
        is_null_pages = len(skip) - like_pages - range_pages - pair_pages - in_pages - or_range_pages
        self._fp_pruned_pages += like_pages
        self._zone_pruned_pages += (
            range_pages + pair_pages + in_pages + or_range_pages + is_null_pages
        )
        for _rid, values in heap.scan(txn, skip_page_ids=skip):
            yield tuple(values)

    def _is_null_prunable_pages(self, table: TableDef, hints) -> set[int]:
        """IS NULL 剪枝：页被证明「该列无 NULL」才可跳过。

        NULL 不进 zone 但会留痕（``_page_nulls``）；zone 存在且该列没见过
        NULL 的页才可剪，有 NULL 的页与无 zone 的页保守保留。
        """
        if not hints:
            return set()
        entry = self._ndv_stats.get(table.name.lower())
        if entry is None or not entry.get("valid") or "fp" not in entry:
            return set()
        fp = entry["fp"]
        prunable: set[int] = set()
        for page_id, zones in fp.sealed_zones.items():
            if any(column in zones for column in hints):
                nulls = fp._page_nulls.get(page_id)
                if nulls is None or not any(c in nulls for c in hints):
                    prunable.add(page_id)
        return prunable

    def _zone_equality_selectivity(
        self, table_name: str, column: str, value, base: float
    ):
        """用页级 zone map 收紧等值选择率（存储共设计与优化器协同）。

        页 zone [min,max] 是真值的上近似：``col = v`` 只可能命中 zone 覆盖
        ``v`` 的页。设这类页占 ``f``（无 zone 的页保守计为命中），则选
        择率收紧为 ``base · f``——只减不增，永不放大估计；重开库/抽样/
        小表没有有效 zone 时返回 ``None``，退回原统计。
        仅在多页（≥8 页）且已 ANALYZE（stats_rows ≥ 500）时启用，避免
        小表噪声与既有计划回归。
        """
        if value is None or isinstance(value, bool) or base <= 0:
            return None
        try:
            table = self._catalog.get_table(table_name)
        except Exception:
            return None
        if table.stats_rows < 500:
            return None
        entry = self._ndv_stats.get(table.name.lower())
        if entry is None or not entry.get("valid") or "fp" not in entry:
            return None
        zones = entry["fp"].sealed_zones
        if len(zones) < 8:
            return None
        col = column.lower()
        total_pages = max(len(zones), table.last_page)
        if total_pages < 8:
            return None
        covered = 0
        matching = 0
        for page_zones in zones.values():
            zone = page_zones.get(col)
            if zone is None:
                continue
            covered += 1
            lo, hi = zone
            try:
                if lo <= value <= hi:
                    matching += 1
            except TypeError:
                covered -= 1
        fraction = (matching + (total_pages - covered)) / total_pages
        return base * fraction

    def _in_prunable_pages(self, table: TableDef, hints) -> set[int]:
        """IN 列表剪枝：页 zone 不含任何一个等值值的页跳过（析取语义）。"""
        if not hints:
            return set()
        entry = self._ndv_stats.get(table.name.lower())
        if entry is None or not entry.get("valid") or "fp" not in entry:
            return set()
        zones = entry["fp"].sealed_zones
        prunable: set[int] = set()
        for column, values in hints:
            for page_id, page_zones in zones.items():
                zone = page_zones.get(column)
                if zone is None:
                    continue
                zmin, zmax = zone
                # 任一值落在 [min, max] 内则页保留（保守不剪）
                if any(zmin <= v <= zmax for v in values):
                    continue
                prunable.add(page_id)
        return prunable

    def _or_range_prunable_pages(self, table: TableDef, hints) -> set[int]:
        """同列 OR-of-ranges 剪枝：页必须被所有分支排除才可剪（析取语义）。

        ``id > 100 OR id < 50`` 的任一分支命中就保留页；全部分支都不可能
        命中才剪。分支判据复用 ``page_matches_range``（单向安全）。
        """
        if not hints:
            return set()
        entry = self._ndv_stats.get(table.name.lower())
        if entry is None or not entry.get("valid") or "fp" not in entry:
            return set()
        zones = entry["fp"].sealed_zones
        prunable: set[int] = set()
        for column, items in hints:
            for page_id, page_zones in zones.items():
                zone = page_zones.get(column)
                if zone is None:
                    continue
                zmin, zmax = zone
                if all(
                    not page_matches_range(zmin, zmax, op, bound)
                    for op, bound in items
                ):
                    prunable.add(page_id)
        return prunable

    def _pair_prunable_pages(self, table: TableDef, hints) -> set[int]:
        """相关列对共现 zone 剪枝：页内没出现过等值组合 (v1, v2) 的页跳过。

        两个等值合取项落在被点名列对上、且都是「列 vs 常量」时，页内共现
        集合不含该组合 ⟹ 页不可能有匹配行（必要条件，保守不剪）。
        """
        if not hints:
            return set()
        entry = self._ndv_stats.get(table.name.lower())
        if entry is None or not entry.get("valid") or "fp" not in entry:
            return set()
        sealed = entry["fp"].sealed_pairs
        prunable: set[int] = set()
        for col_a, val_a, col_b, val_b in hints:
            pair = (col_a, col_b)
            for page_id, pairs in sealed.items():
                co = pairs.get(pair)
                if co is not None and not pair_allows_value(co, val_a, val_b):
                    prunable.add(page_id)
        return prunable

    def _range_prunable_pages(self, table: TableDef, hints) -> set[int]:
        """页级 zone map 剪枝：区间与 bound 无交的已封页不可能有匹配行。"""
        if not hints:
            return set()
        entry = self._ndv_stats.get(table.name.lower())
        if entry is None or not entry.get("valid") or "fp" not in entry:
            return set()
        zones = entry["fp"].sealed_zones
        prunable: set[int] = set()
        for column, op, bound in hints:
            for page_id, page_zones in zones.items():
                zone = page_zones.get(column)
                if zone is not None and not page_matches_range(
                    zone[0], zone[1], op, bound
                ):
                    prunable.add(page_id)
        return prunable

    def _like_prunable_pages(self, table: TableDef, hints) -> set[int]:
        """页级指纹剪枝：返回不可能匹配任一 LIKE 提示的已封页集合。"""
        if not hints:
            return set()
        entry = self._ndv_stats.get(table.name.lower())
        if entry is None or not entry.get("valid") or "fp" not in entry:
            return set()
        fp = entry["fp"]
        prunable: set[int] = set()
        for column_name, pattern, escape, case_insensitive in hints:
            grams = like_required_grams(pattern, escape, case_insensitive)
            if not grams:
                continue
            for page_id, page_blooms in fp.sealed.items():
                bloom = page_blooms.get(column_name)
                if bloom is not None and not bloom.holds_all(grams):
                    prunable.add(page_id)
        return prunable

    def _as_of_context(self, target: int) -> tuple[dict[int, int], int]:
        """校验历史目标窗口，返回提交账本与持久化下界。"""
        if self._history is None:
            raise NotSupportedError(
                "当前执行器没有接入历史读窗口",
                detail="AS OF 需要 checkpoint / VACUUM / DDL 水位",
                hint="通过 Database 打开数据库后再使用 AS OF",
            )
        floor = self._history.floor_lsn
        if target < floor:
            raise BinderError(
                "AS OF 目标早于可用的历史窗口",
                detail=(
                    f"目标 LSN={target}，历史下界 LSN={floor}；"
                    "checkpoint/VACUUM/DDL 之后更早的版本不再保证可读"
                ),
                hint="用 SHOW HISTORY WINDOW 查看下界，换一个不早于下界的目标点",
            )
        entries = dict(self._txns.commit_log())
        if not entries:
            raise NotSupportedError(
                "当前 WAL 窗口还没有可用的提交点",
                detail="提交账本为空，无法定位任何历史目标",
                hint="先执行一条写语句并提交，再用 SHOW COMMIT LOG 选择 LSN",
            )
        latest = max(entries.values())
        if target > latest:
            raise BinderError(
                "AS OF 目标晚于最近一次提交",
                detail=f"目标 LSN={target}，最近提交 LSN={latest}",
                hint="历史读只能读到已提交的点；先提交事务或选择更早的 LSN",
            )
        return entries, floor

    def _scan_as_of(
        self, node: Scan, table, heap: HeapFile
    ) -> Iterator[tuple]:
        """执行一次历史堆扫描；窗口不足时明确拒绝，不退回当前读。"""
        assert node.as_of_lsn is not None
        target = int(node.as_of_lsn)
        entries, floor = self._as_of_context(target)
        for _rid, values in heap.scan_at(
            entries,
            target,
            assume_committed_before=floor,
            strict_unknown_xmax=True,
        ):
            yield tuple(values)

    def _recursive_cte(
        self, node: RecursiveCte, txn: Transaction
    ) -> Iterator[tuple]:
        """执行 seed，然后反复执行 recursive 项，直到没有新行。"""
        assert node.seed is not None and node.recursive is not None
        saved = self._recursive_rows.get(node.name)
        seen: Optional[set] = None if node.union_all else set()
        output: list[tuple] = []
        working: list[tuple] = []
        try:
            for row in self._execute(node.seed, txn):
                key = tuple(row)
                if seen is not None:
                    if key in seen:
                        continue
                    seen.add(key)
                output.append(row)
                working.append(row)
            rounds = 0
            while working:
                rounds += 1
                if rounds > 10000:
                    raise NotSupportedError(
                        f"递归 CTE {node.name!r} 超过 10000 轮",
                        hint="检查递归终止条件，或改用显式迭代",
                    )
                self._recursive_rows[node.name] = working
                next_rows: list[tuple] = []
                for row in self._execute(node.recursive, txn):
                    key = tuple(row)
                    if seen is not None:
                        if key in seen:
                            continue
                        seen.add(key)
                    output.append(row)
                    next_rows.append(row)
                working = next_rows
        finally:
            if saved is None:
                self._recursive_rows.pop(node.name, None)
            else:
                self._recursive_rows[node.name] = saved
        yield from output

    def _set_op(self, node: SetOp, txn: Transaction) -> Iterator[tuple]:
        assert node.left is not None and node.right is not None
        if node.op == "UNION":
            if node.all:
                yield from self._execute(node.left, txn)
                yield from self._execute(node.right, txn)
                return
            seen: set[tuple] = set()
            for child in (node.left, node.right):
                for row in self._execute(child, txn):
                    row = tuple(row)
                    if row in seen:
                        continue
                    seen.add(row)
                    yield row
            return

        if node.op == "EXCEPT":
            if node.all:
                # EXCEPT ALL 是多重集差：左侧每命中右侧一次，消耗一份右侧重复行。
                right_counts = Counter(
                    tuple(row) for row in self._execute(node.right, txn)
                )
                for row in self._execute(node.left, txn):
                    row = tuple(row)
                    if right_counts.get(row, 0) > 0:
                        right_counts[row] -= 1
                        continue
                    yield row
                return
            right_rows = {tuple(row) for row in self._execute(node.right, txn)}
            seen: set[tuple] = set()
            for row in self._execute(node.left, txn):
                row = tuple(row)
                if row in right_rows or row in seen:
                    continue
                seen.add(row)
                yield row
            return

        if node.op == "INTERSECT":
            if node.all:
                # INTERSECT ALL 是多重集交：右侧每有一份，左侧就产出一份。
                right_counts = Counter(
                    tuple(row) for row in self._execute(node.right, txn)
                )
                for row in self._execute(node.left, txn):
                    row = tuple(row)
                    if right_counts.get(row, 0) <= 0:
                        continue
                    right_counts[row] -= 1
                    yield row
                return
            right_rows = {tuple(row) for row in self._execute(node.right, txn)}
            seen: set[tuple] = set()
            for row in self._execute(node.left, txn):
                row = tuple(row)
                if row not in right_rows or row in seen:
                    continue
                seen.add(row)
                yield row
            return

        raise NotSupportedError(
            f"集合运算 {node.op} 尚未实现",
            hint="支持 UNION / UNION ALL / EXCEPT / EXCEPT ALL / INTERSECT / INTERSECT ALL",
        )

    def _join(self, node: Join, txn: Transaction) -> Iterator[tuple]:
        assert node.left is not None and node.right is not None
        if getattr(node, "algorithm", "hash") == "merge":
            yield from self._merge_join(node, txn)
            return
        if node.kind in ("RIGHT", "FULL"):
            yield from self._outer_join(node, txn)
            return
        if node.kind in ("SEMI", "ANTI"):
            right_rows = list(self._execute(node.right, txn))
            for left in self._execute(node.left, txn):
                matched = False
                for right in right_rows:
                    combined = tuple(left) + tuple(right)
                    if node.on is None or _truthy(node.on(EvalContext(combined))):
                        matched = True
                        break
                if (matched and node.kind == "SEMI") or (
                    not matched and node.kind == "ANTI"
                ):
                    yield left
            return
        if node.hash_keys and node.kind in ("INNER", "LEFT"):
            yield from self._hash_join(node, txn)
            return
        right_rows = list(self._execute(node.right, txn))
        right_width = len(node.right.columns)
        for left in self._execute(node.left, txn):
            matched = False
            for right in right_rows:
                combined = tuple(left) + tuple(right)
                if node.on is None or _truthy(node.on(EvalContext(combined))):
                    matched = True
                    yield combined
            if node.kind == "LEFT" and not matched:
                yield tuple(left) + (None,) * right_width

    def _outer_join(self, node: Join, txn: Transaction) -> Iterator[tuple]:
        """RIGHT / FULL JOIN 的通用实现。

        RIGHT 以右表为外层；FULL 还要记录右表中哪些行被匹配过，最后补出
        未匹配的右行。两者都按 left+right 的列顺序输出。这里不建哈希表，
        因为外连接的“未匹配行”需要逐行判断，nested loop 的语义最直接。
        """
        assert node.left is not None and node.right is not None
        left_rows = [tuple(row) for row in self._execute(node.left, txn)]
        right_rows = [tuple(row) for row in self._execute(node.right, txn)]
        left_width = len(node.left.columns)
        right_width = len(node.right.columns)

        if node.kind == "RIGHT":
            for right in right_rows:
                matched = False
                for left in left_rows:
                    combined = left + right
                    if node.on is None or _truthy(node.on(EvalContext(combined))):
                        matched = True
                        yield combined
                if not matched:
                    yield (None,) * left_width + right
            return

        right_matched = [False] * len(right_rows)
        for left in left_rows:
            matched = False
            for j, right in enumerate(right_rows):
                combined = left + right
                if node.on is None or _truthy(node.on(EvalContext(combined))):
                    matched = True
                    right_matched[j] = True
                    yield combined
            if not matched:
                yield left + (None,) * right_width
        for j, right in enumerate(right_rows):
            if not right_matched[j]:
                yield (None,) * left_width + right

    def _hash_join(self, node: Join, txn: Transaction) -> Iterator[tuple]:
        assert node.left is not None and node.right is not None
        if node.build_left and node.kind == "INNER":
            yield from self._hash_join_build_left(node, txn)
            return
        right_rows = list(self._execute(node.right, txn))
        right_width = len(node.right.columns)
        if len(right_rows) > self._hash_spill_threshold:
            yield from self._grace_hash_join(node, txn, right_rows, build_left=False)
            return
        left_keys = [pair[0] for pair in node.hash_keys]
        right_keys = [pair[1] for pair in node.hash_keys]

        buckets: dict[tuple, list[tuple]] = {}
        for right in right_rows:
            key = tuple(right[i] for i in right_keys)
            if any(value is None for value in key):
                # SQL 语义：NULL 不参与等值匹配
                continue
            buckets.setdefault(key, []).append(tuple(right))

        for left in self._execute(node.left, txn):
            key = tuple(left[i] for i in left_keys)
            matches = () if any(v is None for v in key) else buckets.get(key, ())
            matched = False
            for right in matches:
                combined = tuple(left) + right
                if node.on is None or _truthy(node.on(EvalContext(combined))):
                    matched = True
                    yield combined
            if node.kind == "LEFT" and not matched:
                yield tuple(left) + (None,) * right_width

    def _hash_join_build_left(
        self, node: Join, txn: Transaction
    ) -> Iterator[tuple]:
        """INNER 哈希连接的反向形态：左侧建表，右侧流式探测。"""
        assert node.left is not None and node.right is not None
        left_rows = list(self._execute(node.left, txn))
        if len(left_rows) > self._hash_spill_threshold:
            yield from self._grace_hash_join(node, txn, left_rows, build_left=True)
            return
        left_keys = [pair[0] for pair in node.hash_keys]
        right_keys = [pair[1] for pair in node.hash_keys]

        buckets: dict[tuple, list[tuple]] = {}
        for left in left_rows:
            key = tuple(left[i] for i in left_keys)
            if any(value is None for value in key):
                continue
            buckets.setdefault(key, []).append(tuple(left))

        for right in self._execute(node.right, txn):
            key = tuple(right[i] for i in right_keys)
            matches = () if any(v is None for v in key) else buckets.get(key, ())
            for left in matches:
                combined = left + tuple(right)
                if node.on is None or _truthy(node.on(EvalContext(combined))):
                    yield combined

    def _grace_hash_join(
        self, node: Join, txn: Transaction, build_rows: list[tuple], *, build_left: bool
    ) -> Iterator[tuple]:
        """Grace 分区落盘哈希连接（Metis / Saving Private Hash Join）。

        build 侧超过内存阈值时按连接键哈希写入临时分区文件，probe 侧同键分区，
        逐分区载入 build 桶匹配；避免大连接把整张 build 表长期留在内存。
        """
        assert node.left is not None and node.right is not None
        left_keys = [pair[0] for pair in node.hash_keys]
        right_keys = [pair[1] for pair in node.hash_keys]
        build_keys = left_keys if build_left else right_keys
        probe_keys = right_keys if build_left else left_keys
        right_width = len(node.right.columns)
        spill = _GraceHashSpill(HASH_JOIN_SPILL_PARTITIONS)
        self._hash_spill_events += 1
        try:
            for row in build_rows:
                key = tuple(row[i] for i in build_keys)
                if not any(v is None for v in key):
                    spill.add_build(key, row)
            probe_iter = (
                self._execute(node.right, txn)
                if build_left
                else self._execute(node.left, txn)
            )
            for row in probe_iter:
                key = tuple(row[i] for i in probe_keys)
                if any(v is None for v in key):
                    spill.add_probe(None, row)
                else:
                    spill.add_probe(key, row)
            for pid in range(HASH_JOIN_SPILL_PARTITIONS):
                buckets = spill.build_buckets(pid)
                for key, probe_row in spill.probe_rows(pid):
                    matches = () if key is None else buckets.get(key, ())
                    matched = False
                    for build_row in matches:
                        combined = (build_row + probe_row) if build_left else (probe_row + build_row)
                        if node.on is None or _truthy(node.on(EvalContext(combined))):
                            matched = True
                            yield combined
                    if node.kind == "LEFT" and not matched:
                        yield tuple(probe_row) + (None,) * right_width
        finally:
            spill.close()

    @staticmethod
    def _merge_key_cmp(a: tuple, b: tuple) -> int:
        for x, y in zip(a, b):
            if x is None or y is None:
                if x is None and y is None:
                    continue
                return -1 if x is None else 1
            try:
                if x < y:
                    return -1
                if x > y:
                    return 1
            except TypeError:
                sx, sy = str(x), str(y)
                if sx < sy:
                    return -1
                if sx > sy:
                    return 1
        return 0

    def _merge_join(self, node: Join, txn: Transaction) -> Iterator[tuple]:
        """保序归并连接：双侧按等值键升序输入，输出继承左侧连接键序。"""
        assert node.left is not None and node.right is not None
        left_iter = iter(self._execute(node.left, txn))
        right_iter = iter(self._execute(node.right, txn))
        lkeys = [pair[0] for pair in node.hash_keys]
        rkeys = [pair[1] for pair in node.hash_keys]
        right_width = len(node.right.columns)
        lr = next(left_iter, None)
        rr = next(right_iter, None)

        def key(row: tuple, idx: list[int]) -> tuple:
            return tuple(row[i] for i in idx)

        while lr is not None and rr is not None:
            lk, rk = key(lr, lkeys), key(rr, rkeys)
            # NULL 不参与等值匹配（与哈希连接三值语义一致），按索引 NULL-first 前进
            if any(v is None for v in lk):
                if node.kind == "LEFT":
                    yield tuple(lr) + (None,) * right_width
                lr = next(left_iter, None)
                continue
            if any(v is None for v in rk):
                rr = next(right_iter, None)
                continue
            c = self._merge_key_cmp(lk, rk)
            if c < 0:
                if node.kind == "LEFT":
                    yield tuple(lr) + (None,) * right_width
                lr = next(left_iter, None)
            elif c > 0:
                rr = next(right_iter, None)
            else:
                lgroup = []
                while lr is not None and key(lr, lkeys) == lk:
                    lgroup.append(tuple(lr))
                    lr = next(left_iter, None)
                rgroup = []
                while rr is not None and key(rr, rkeys) == rk:
                    rgroup.append(tuple(rr))
                    rr = next(right_iter, None)
                for lrow in lgroup:
                    matched = False
                    for rrow in rgroup:
                        combined = lrow + rrow
                        if node.on is None or _truthy(node.on(EvalContext(combined))):
                            matched = True
                            yield combined
                    if node.kind == "LEFT" and not matched:
                        yield lrow + (None,) * right_width
        if node.kind == "LEFT":
            while lr is not None:
                yield tuple(lr) + (None,) * right_width
                lr = next(left_iter, None)

    def _aggregate(self, node: Aggregate, txn: Transaction) -> Iterator[tuple]:
        assert node.child is not None
        group_count = len(node.group_exprs)

        if node.grouping_sets is not None:
            sets = node.grouping_sets
            masks = tuple(
                sum(1 << (group_count - 1 - i) for i in range(group_count) if i not in s)
                for s in sets
            )
            positions = [set(idx) for idx in sets]
            buckets: list[dict[tuple, AggregateAccumulatorGroup]] = [{} for _ in sets]
            for row in self._execute(node.child, txn):
                ctx = EvalContext(row)
                vals = tuple(fn(ctx) for fn in node.group_exprs)
                for si, pos in enumerate(positions):
                    key = tuple(vals[i] if i in pos else None for i in range(group_count))
                    acc = buckets[si].get(key)
                    if acc is None:
                        acc = AggregateAccumulatorGroup(node.aggs)
                        buckets[si][key] = acc
                    acc.update(ctx)
            for si, bucket in enumerate(buckets):
                for key, acc in bucket.items():
                    yield key + (masks[si],) + acc.results()
            return

        if group_count == 0:
            group = AggregateAccumulatorGroup(node.aggs)
            for row in self._execute(node.child, txn):
                group.update(_ctx_for_aggregate(row))
            yield group.results()
            return

        groups: dict[tuple, AggregateAccumulatorGroup] = {}
        for row in self._execute(node.child, txn):
            ctx = EvalContext(row)
            key = tuple(fn(ctx) for fn in node.group_exprs)
            acc = groups.get(key)
            if acc is None:
                acc = AggregateAccumulatorGroup(node.aggs)
                groups[key] = acc
            acc.update(ctx)
        for key, acc in groups.items():
            yield tuple(key) + acc.results()

    def _sort(self, node: Sort, txn: Transaction) -> Iterator[tuple]:
        assert node.child is not None
        rows = list(self._execute(node.child, txn))

        # 增量排序：前缀分组已有序时只在组内做稳定排序。先验证前缀确实单调
        # （NULL 序可能与索引序不一致），不成立就退回全量排序保证结果正确。
        if (
            isinstance(node, IncrementalSort)
            and node.top_n == 0
            and 0 < node.presorted_keys < len(node.keys)
        ):
            prefix = node.keys[: node.presorted_keys]

            def pkey(r: tuple) -> tuple:
                return tuple(
                    _sort_key(fn(EvalContext(r)), d, nf) for fn, d, nf in prefix
                )

            def pcmp(a: tuple, b: tuple) -> int:
                for ka, kb in zip(a, b):
                    if ka[0] != kb[0]:
                        return -1 if ka[0] < kb[0] else 1
                    if ka[1] is None or kb[1] is None:
                        if ka[1] is None and kb[1] is None:
                            continue
                        return -1 if ka[1] is None else 1
                    if ka[1] < kb[1]:
                        return -1
                    if ka[1] > kb[1]:
                        return 1
                return 0

            prev = None
            monotonic = True
            for r in rows:
                k = pkey(r)
                if prev is not None and pcmp(k, prev) < 0:
                    monotonic = False
                    break
                prev = k
            if monotonic:
                start = 0
                while start < len(rows):
                    group_key = pkey(rows[start])
                    end = start + 1
                    while end < len(rows) and pcmp(pkey(rows[end]), group_key) == 0:
                        end += 1
                    group = rows[start:end]
                    for fn, descending, nulls_first in reversed(node.keys):
                        group.sort(
                            key=lambda r, f=fn, d=descending, n=nulls_first: _sort_key(
                                f(EvalContext(r)), d, n
                            ),
                            reverse=descending,
                        )
                    yield from group
                    start = end
                return

        # LIMIT 下推：只需前 top_n 行时用大小为 top_n 的堆，避免全量排序。
        # 比较器逐列模拟原来的稳定排序语义（含 descending / nulls_first），
        # _probe_topn.py 用 3000 组 fuzz 验证过 nsmallest==full_sort[:n]。
        if node.top_n > 0 and node.top_n < len(rows):
            keys = node.keys

            def row_cmp(a: tuple, b: tuple) -> int:
                for fn, descending, nulls_first in keys:
                    ka = _sort_key(fn(EvalContext(a)), descending, nulls_first)
                    kb = _sort_key(fn(EvalContext(b)), descending, nulls_first)
                    if ka < kb:
                        return 1 if descending else -1
                    if ka > kb:
                        return -1 if descending else 1
                return 0

            yield from heapq.nsmallest(node.top_n, rows, key=cmp_to_key(row_cmp))
            return

        # 稳定排序：从最后一列往前排，天然支持多键
        for fn, descending, nulls_first in reversed(node.keys):
            rows.sort(
                key=lambda r, f=fn, d=descending, n=nulls_first: _sort_key(
                    f(EvalContext(r)), d, n
                ),
                reverse=descending,
            )
        yield from rows

    def _window(self, node: Window, txn: Transaction) -> Iterator[tuple]:
        """计算窗口函数，把结果作为额外列接在每行后面。

        每趟窗口各自：按 PARTITION BY 切段 → 段内按 ORDER BY 排序 → 逐行
        算函数 → 把结果写回该行在**原始输入顺序**中的位置。所以窗口节点
        不改变行序，只加列。
        """
        assert node.child is not None
        rows = list(self._execute(node.child, txn))
        # 结果列：先按"每行一个 list"铺开，最后拼回 tuple。
        extras: list[list[Any]] = [[] for _ in rows]
        for window_pass in node.specs:
            order = _window_order(rows, window_pass)
            for start, end in _partition_spans(rows, order, window_pass):
                _run_window_pass(rows, order, start, end, window_pass, extras)

        for i, row in enumerate(rows):
            yield row + tuple(extras[i])

    def _limit(self, node: Limit, txn: Transaction) -> Iterator[tuple]:
        """LIMIT/OFFSET；``WITH TIES`` 时继续输出与最后一条排序键相同的行。"""
        assert node.child is not None
        if node.limit == 0:
            return
        skipped = 0
        emitted = 0
        boundary: Optional[tuple] = None
        for row in self._execute(node.child, txn):
            if skipped < node.offset:
                skipped += 1
                continue
            if node.limit is not None and emitted >= node.limit:
                if not node.with_ties:
                    return
                # 没有 ORDER BY 时所有行互为并列；有排序键时只放行同键行。
                if node.tie_keys:
                    key = tuple(fn(EvalContext(row)) for fn in node.tie_keys)
                    if key != boundary:
                        return
                yield row
                continue
            emitted += 1
            yield row
            if node.limit is not None and emitted == node.limit and node.with_ties:
                boundary = tuple(fn(EvalContext(row)) for fn in node.tie_keys)

    # ------------------------------------------------------------------
    # DDL
    # ------------------------------------------------------------------

    def _create_table(self, stmt: CreateTable, txn: Transaction) -> Result:
        if self._catalog.has_table(stmt.name):
            if stmt.if_not_exists:
                return Result(tag="CREATE TABLE", notice="表已存在，已跳过")
            if stmt.or_replace:
                # 与 DROP + CREATE 同事务：新表建表失败时 undo_log 会把旧表还原。
                self._drop_table(
                    DropTable(names=[stmt.name], if_exists=True), txn
                )
            else:
                raise TableAlreadyExistsError(
                    f"表 {stmt.name!r} 已存在",
                    hint="使用 DROP TABLE 后再建",
                )

        columns = [_to_column(c) for c in stmt.columns]
        by_name = {c.name: c for c in columns}

        table_primary: list[
            tuple[tuple[str, ...], Optional[str], bool, bool]
        ] = []
        for constraint in stmt.constraints:
            if constraint.kind != "PRIMARY KEY":
                continue
            if table_primary:
                raise NotSupportedError(
                    "只支持一个主键",
                    hint="一个表只能声明一个 PRIMARY KEY",
                )
            names = tuple(name.lower() for name in constraint.columns)
            for name in names:
                if name not in by_name:
                    raise BinderError(
                        f"表级主键引用了不存在的列 {name!r}"
                    )
            table_primary.append(
                (
                    names,
                    constraint.name.lower() if constraint.name else None,
                    constraint.deferrable,
                    constraint.initially_deferred,
                )
            )

        column_primary = [c for c in columns if c.primary_key]
        if table_primary and column_primary:
            raise NotSupportedError(
                "不能同时声明列级和表级主键",
                hint="把 PRIMARY KEY 统一写在列上或表级约束里",
            )
        if len(column_primary) > 1:
            raise NotSupportedError(
                "只支持一个主键",
                hint="复合主键请用表级 PRIMARY KEY (col, ...)",
            )

        primary_name: Optional[str] = None
        primary_deferrable = False
        primary_initially_deferred = False
        if table_primary:
            (
                primary_columns,
                primary_name,
                primary_deferrable,
                primary_initially_deferred,
            ) = table_primary[0]
            # 表级复合主键把参与列标记为 NOT NULL + primary_key，
            # 列级读取和目录展示仍然看到完整的主键信息。
            columns = [
                replace(
                    c,
                    primary_key=c.name in primary_columns,
                    nullable=False if c.name in primary_columns else c.nullable,
                )
                if c.name in primary_columns
                else c
                for c in columns
            ]
        elif column_primary:
            primary_columns = (column_primary[0].name,)
            primary_def = next(
                col_def
                for col_def in stmt.columns
                if col_def.name.lower() == primary_columns[0]
            )
            primary_deferrable = primary_def.primary_deferrable
            primary_initially_deferred = (
                primary_def.primary_initially_deferred
            )
        else:
            primary_columns = ()

        indexes: list[IndexDef] = []
        if primary_columns:
            indexes.append(
                IndexDef(
                    name=primary_name or f"{stmt.name.lower()}_pkey",
                    table=stmt.name.lower(),
                    columns=primary_columns,
                    unique=True,
                    constraint_kind="PRIMARY",
                    deferrable=primary_deferrable,
                    initially_deferred=primary_initially_deferred,
                )
            )

        # 列级 UNIQUE 不能只解析不落地：否则表看起来有约束，插入重复值
        # 却会静默成功。这里为每个非主键的 UNIQUE 列建一个唯一索引。
        for col_def, col in zip(stmt.columns, columns):
            if not col_def.unique or col.name in primary_columns:
                continue
            indexes.append(
                IndexDef(
                    name=f"{stmt.name.lower()}_{col.name}_key",
                    table=stmt.name.lower(),
                    columns=(col.name,),
                    unique=True,
                    constraint_kind="UNIQUE",
                    deferrable=col_def.unique_deferrable,
                    initially_deferred=col_def.unique_initially_deferred,
                )
            )

        # 表级 UNIQUE (a, b) 生成一个复合唯一索引；ON CONFLICT ON CONSTRAINT
        # 可以直接引用这个索引名。
        for constraint in stmt.constraints:
            if constraint.kind != "UNIQUE":
                continue
            names = tuple(name.lower() for name in constraint.columns)
            for name in names:
                if name not in by_name:
                    raise BinderError(
                        f"表级 UNIQUE 引用了不存在的列 {name!r}"
                    )
            if constraint.name is not None:
                index_name = constraint.name.lower()
            else:
                index_name = (
                    f"{stmt.name.lower()}_"
                    + "_".join(names)
                    + "_key"
                )
            indexes.append(
                IndexDef(
                    name=index_name,
                    table=stmt.name.lower(),
                    columns=names,
                    unique=True,
                    constraint_kind="UNIQUE",
                    deferrable=constraint.deferrable,
                    initially_deferred=constraint.initially_deferred,
                )
            )

        seen_index_names: set[str] = set()
        for idx in indexes:
            if idx.name in seen_index_names:
                raise BinderError(
                    f"索引/约束名重复：{idx.name}",
                    hint="显式命名表级约束时避免与自动生成的索引名冲突",
                )
            seen_index_names.add(idx.name)

        checks = self._collect_create_checks(stmt, columns, indexes)
        self._validate_check_defs(stmt.name.lower(), columns, checks)
        foreign_keys = self._collect_create_foreign_keys(
            stmt, columns, indexes, checks, primary_columns
        )
        self._catalog.create_table(
            txn, stmt.name, columns, indexes, checks, foreign_keys
        )
        return Result(tag="CREATE TABLE")

    def _collect_create_checks(
        self,
        stmt: CreateTable,
        columns: list[Column],
        indexes: list[IndexDef],
    ) -> dict[str, CheckDef]:
        """把列级/表级 CHECK 收集成目录对象，并生成稳定的默认约束名。"""
        table_name = stmt.name.lower()
        used = {idx.name for idx in indexes}
        checks: dict[str, CheckDef] = {}

        def add(spec, base_name: str, explicit_name: Optional[str] = None) -> None:
            explicit = (
                explicit_name.lower()
                if explicit_name is not None
                else (spec.name.lower() if spec.name is not None else None)
            )
            name = explicit or base_name
            if explicit is None:
                while name in used or name in checks:
                    name += "_2"
            if name in used or name in checks:
                raise BinderError(
                    f"CHECK 约束名重复：{name}",
                    hint="给 CHECK 指定唯一名称，或避免与索引名冲突",
                )
            checks[name] = CheckDef(name=name, tokens=tuple(spec.tokens))
            used.add(name)

        for col_def, col in zip(stmt.columns, columns):
            for spec in col_def.checks:
                add(spec, f"{table_name}_{col.name}_check")
        for constraint in stmt.constraints:
            if constraint.kind != "CHECK":
                continue
            assert constraint.check is not None
            if constraint.not_valid:
                raise NotSupportedError(
                    "CREATE TABLE 不支持 NOT VALID CHECK",
                    hint="先建表，再 ALTER TABLE ... ADD CONSTRAINT ... NOT VALID",
                )
            add(
                constraint.check,
                f"{table_name}_check_{len(checks) + 1}",
                constraint.name,
            )
        return checks

    def _collect_create_foreign_keys(
        self,
        stmt: CreateTable,
        columns: list[Column],
        indexes: list[IndexDef],
        checks: dict[str, CheckDef],
        primary_columns: tuple[str, ...],
    ) -> dict[str, ForeignKeyDef]:
        table_name = stmt.name.lower()
        used = set(checks) | {idx.name for idx in indexes}
        result: dict[str, ForeignKeyDef] = {}
        by_name = {c.name: c for c in columns}

        def add(spec: ForeignKeySpec, fallback_columns: list[str]) -> None:
            if spec.not_valid:
                raise NotSupportedError(
                    "CREATE TABLE 不支持 NOT VALID 外键",
                    hint="先建表，再 ALTER TABLE ... ADD CONSTRAINT ... NOT VALID",
                )
            local_columns = tuple(
                name.lower() for name in (spec.columns or fallback_columns)
            )
            if len(set(local_columns)) != len(local_columns):
                raise BinderError("外键的本地列不能重复")
            for name in local_columns:
                if name not in by_name:
                    raise BinderError(
                        f"外键引用了本表不存在的列 {name!r}"
                    )
            ref_table = spec.ref_table.lower()
            if ref_table == table_name:
                ref_columns = tuple(
                    name.lower()
                    for name in (spec.ref_columns or primary_columns)
                )
                if not ref_columns:
                    raise BinderError(
                        "自引用外键需要显式指定被引用列，或先声明主键"
                    )
                ref_indexes = list(indexes)
                ref_by_name = by_name
            else:
                ref = self._catalog.get_table(ref_table)
                if spec.ref_columns:
                    ref_columns = tuple(
                        name.lower() for name in spec.ref_columns
                    )
                else:
                    primary = next(
                        (
                            idx
                            for idx in ref.indexes.values()
                            if idx.constraint_kind == "PRIMARY"
                        ),
                        None,
                    )
                    if primary is None:
                        raise BinderError(
                            f"被引用表 {ref_table!r} 没有主键，"
                            "REFERENCES 必须显式给出列"
                        )
                    ref_columns = primary.columns
                ref_indexes = list(ref.indexes.values())
                ref_by_name = {c.name: c for c in ref.columns}

            if len(local_columns) != len(ref_columns):
                raise BinderError(
                    "外键本地列数与被引用列数不一致",
                    detail=f"{local_columns} -> {ref_columns}",
                )
            for name in ref_columns:
                if name not in ref_by_name:
                    raise BinderError(
                        f"被引用表 {ref_table!r} 没有列 {name!r}"
                    )
            if not any(
                idx.unique and tuple(idx.columns) == ref_columns
                for idx in ref_indexes
            ):
                raise BinderError(
                    "被引用列必须上有 UNIQUE 或 PRIMARY KEY 约束",
                    detail=f"{ref_table}({', '.join(ref_columns)})",
                    hint="先给被引用列建唯一约束/唯一索引",
                )
            for local, referenced in zip(local_columns, ref_columns):
                if by_name[local].type != ref_by_name[referenced].type:
                    raise TypeMismatchError(
                        f"外键列 {local} 与被引用列 {referenced} 类型不一致"
                    )

            explicit = spec.name.lower() if spec.name is not None else None
            base = (
                f"{table_name}_" + "_".join(local_columns) + "_fkey"
            )
            name = explicit or base
            if explicit is None:
                while name in used or name in result:
                    name += "_2"
            if name in used or name in result:
                raise BinderError(
                    f"外键约束名重复：{name}",
                    hint="给 FOREIGN KEY 指定唯一名称",
                )
            result[name] = ForeignKeyDef(
                name=name,
                columns=local_columns,
                ref_table=ref_table,
                ref_columns=ref_columns,
                on_delete=spec.on_delete,
                on_update=spec.on_update,
                on_delete_columns=tuple(spec.on_delete_columns),
                on_update_columns=tuple(spec.on_update_columns),
                match_type=spec.match_type,
                deferrable=spec.deferrable,
                initially_deferred=spec.initially_deferred,
                validated=True,
            )
            used.add(name)

        for col_def, col in zip(stmt.columns, columns):
            if col_def.references is not None:
                add(col_def.references, [col.name])
        for constraint in stmt.constraints:
            if constraint.kind != "FOREIGN KEY":
                continue
            add(
                ForeignKeySpec(
                    columns=list(constraint.columns),
                    ref_table=constraint.ref_table or "",
                    ref_columns=list(constraint.ref_columns),
                    name=constraint.name,
                    on_delete=constraint.on_delete,
                    on_update=constraint.on_update,
                    on_delete_columns=list(constraint.on_delete_columns),
                    on_update_columns=list(constraint.on_update_columns),
                    match_type=constraint.match_type,
                    deferrable=constraint.deferrable,
                    initially_deferred=constraint.initially_deferred,
                    not_valid=constraint.not_valid,
                ),
                list(constraint.columns),
            )
        return result

    def _collect_column_checks(
        self,
        table: TableDef,
        column_name: str,
        specs,
    ) -> dict[str, CheckDef]:
        """为 ADD COLUMN 的列级 CHECK 生成目录对象，复用现有命名空间。"""
        used = set(table.indexes) | set(table.checks)
        checks: dict[str, CheckDef] = {}
        for spec in specs:
            if not spec.tokens:
                raise BinderError(
                    "CHECK 约束缺少表达式 token",
                    hint="使用 SQL 文本声明 CHECK，而不是手工构造 AST",
                )
            explicit = spec.name.lower() if spec.name is not None else None
            name = explicit or f"{table.name}_{column_name}_check"
            if explicit is None:
                while name in used or name in checks:
                    name += "_2"
            if name in used or name in checks:
                raise BinderError(
                    f"CHECK 约束名重复：{name}",
                    hint="给 CHECK 指定唯一名称，或避免与索引名冲突",
                )
            checks[name] = CheckDef(name=name, tokens=tuple(spec.tokens))
            used.add(name)
        return checks

    def _validate_check_defs(
        self,
        table_name: str,
        columns: list[Column],
        checks: dict[str, CheckDef],
    ) -> None:
        if not checks:
            return
        table = TableDef(name=table_name, columns=columns, checks=checks)
        for check in checks.values():
            self._compile_check(table, check)

    def _compile_check(self, table: TableDef, check: CheckDef) -> Any:
        """从持久化 token 重建 CHECK 谓词；结果按 (表, 名, token, 列类型) 缓存。"""
        key = (
            table.name,
            check.name,
            check.tokens,
            tuple((col.name, col.type) for col in table.columns),
        )
        cached = self._check_cache.get(key)
        if cached is not None:
            return cached
        from ..sql.lexer import Token
        from ..sql.parser import Parser

        if any(
            kind == "keyword" and value.upper() in ("SELECT", "WITH")
            for kind, value in check.tokens
        ):
            raise NotSupportedError(
                f"CHECK 约束 {check.name} 不支持子查询",
                hint="把约束条件写成只引用当前行列的表达式",
            )
        tokens = [
            Token(kind, value, 0, 0) for kind, value in check.tokens
        ]
        tokens.append(Token("eof", "", 0, 0))
        expr = Parser(tokens).parse_expression()
        schema = Schema(
            [SchemaColumn(table.name, c.name, c.type) for c in table.columns]
        )
        fn, result_type = self.binder.compile(
            expr, schema, allow_agg=False
        )
        if not result_type.unknown and result_type.kind is not DataType.BOOLEAN:
            raise TypeMismatchError(
                f"CHECK 约束 {check.name} 的表达式必须返回 BOOLEAN",
                detail=f"实际类型 {result_type.name}",
                hint="改写比较表达式，或使用布尔列",
            )
        self._check_cache[key] = fn
        return fn

    def _check_checks(self, table: TableDef, values: list[Any]) -> None:
        for check in table.checks.values():
            fn = self._compile_check(table, check)
            result = fn(EvalContext(tuple(values)))
            # SQL CHECK 只在结果为 FALSE 时拒绝；NULL / UNKNOWN 视为通过。
            if result is not None and not bool(result):
                raise CheckViolationError(
                    f"违反 CHECK 约束 {check.name!r}",
                    detail=f"表 {table.name} 的行不满足约束条件",
                )

    def _refresh_view_dependencies(self, txn: Transaction) -> None:
        updates: dict[str, set[str]] = {}
        column_updates: dict[str, set[tuple[str, str]]] = {}
        for name in self._catalog.view_names():
            binder = self._new_binder()
            deps, column_deps = binder.collect_view_dependencies(name)
            updates[name.lower()] = deps
            column_updates[name.lower()] = column_deps
        self._catalog.update_view_dependencies(txn, updates, column_updates)

    def _copy(self, stmt: Copy, txn: Transaction) -> Result:
        """DuckDB 兼容的 COPY table TO/FROM CSV，返回传输行数。"""
        import csv
        from pathlib import Path

        table = self._catalog.get_table(stmt.table)
        path = Path(stmt.path)
        if stmt.direction == "TO":
            self._snapshot_table_state(table, txn)
            heap = HeapFile(self._bp, table, self._txns)
            rows = [tuple(values) for _rid, values in heap.scan(txn)]
            with path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.writer(
                    handle,
                    delimiter=stmt.delimiter,
                    quotechar=stmt.quote,
                    quoting=csv.QUOTE_MINIMAL,
                    lineterminator="\n",
                )
                if stmt.header:
                    writer.writerow([c.name for c in table.columns])
                for row in rows:
                    writer.writerow(["" if v is None else v for v in row])
            return Result(
                columns=[ColumnMeta("count", TypeSpec(DataType.BIGINT))],
                rows=[(len(rows),)],
                tag=f"COPY {len(rows)}",
            )

        self._snapshot_table_state(table, txn)
        heap = HeapFile(self._bp, table, self._txns)
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(
                handle, delimiter=stmt.delimiter, quotechar=stmt.quote
            )
            raw_rows = list(reader)
        if stmt.header and raw_rows:
            raw_rows = raw_rows[1:]
        count = 0
        for row in raw_rows:
            if len(row) != len(table.columns):
                raise BinderError(
                    f"COPY 第 {count + 1} 行列数不匹配：期望 {len(table.columns)}，实际 {len(row)}"
                )
            prepared = self._prepare_values(
                table, None, [None if cell == "" else cell for cell in row]
            )
            self._insert_row(
                table,
                heap,
                txn,
                prepared,
                do_nothing=False,
                on_conflict_update=False,
                conflict_index=None,
                assignment_fns=[],
                conflict_where_fn=None,
                ret_fns=[],
            )
            count += 1
        return Result(
            columns=[ColumnMeta("count", TypeSpec(DataType.BIGINT))],
            rows=[(count,)],
            tag=f"COPY {count}",
        )

    def _merge(self, stmt: MergeInto, txn: Transaction) -> Result:
        """DuckDB 兼容的 MERGE INTO：按 WHEN 子句顺序处理匹配/未匹配源行。"""
        from ..sql.ast import Query, Select, CompoundSelect

        target = self._catalog.get_table(stmt.target)
        self._snapshot_table_state(target, txn)
        heap = HeapFile(self._bp, target, self._txns)
        target_alias = stmt.target_alias or target.name
        target_cols = [
            SchemaColumn(target_alias, c.name, c.type) for c in target.columns
        ]
        if isinstance(stmt.source, str):
            source = self._catalog.get_table(stmt.source)
            source_qualifier = stmt.source_alias or source.name
            source_cols = [
                SchemaColumn(source_qualifier, c.name, c.type)
                for c in source.columns
            ]
            source_rows = [
                tuple(values) for _rid, values in HeapFile(
                    self._bp, source, self._txns
                ).scan(txn)
            ]
        else:
            src = stmt.source
            if isinstance(src, (Select, CompoundSelect)):
                src = Query(src)
            plan, out_cols = self.binder.bind_query(src)
            source_qualifier = stmt.source_alias or ""
            source_cols = [
                SchemaColumn(source_qualifier, c.name, c.type) for c in out_cols
            ]
            source_rows = [tuple(r) for r in self._execute(plan, txn)]

        schema = Schema(target_cols + source_cols, default_qualifier=target_alias)
        on_fn, _ = self.binder.compile(stmt.on, schema, allow_agg=False)
        compiled = []
        for w in stmt.whens:
            cond_fn = (
                self.binder.compile(w.condition, schema, allow_agg=False)[0]
                if w.condition is not None
                else None
            )
            assignments = None
            if w.action == "UPDATE":
                assignments = [
                    (target.column_index(name), fn)
                    for name, expr in (w.assignments or [])
                    for fn in [self.binder.compile(expr, schema, allow_agg=False)[0]]
                ]
            values = None
            if w.action == "INSERT" and not w.default_values:
                values = [
                    self.binder.compile(expr, schema, allow_agg=False)[0]
                    for expr in (w.values or [])
                ]
            compiled.append((w, cond_fn, assignments, values))

        target_rows = [
            (rid, tuple(values)) for rid, values in heap.scan(txn)
        ]
        handled: set = set()
        affected = 0
        for svals in source_rows:
            hits = [
                (rid, tvals)
                for rid, tvals in target_rows
                if rid not in handled
                and _truthy(on_fn(EvalContext(tvals + svals)))
            ]
            if hits:
                for rid, tvals in hits:
                    ctx = EvalContext(tvals + svals)
                    for w, cond_fn, assignments, _values in compiled:
                        if not w.matched:
                            continue
                        if cond_fn is not None and not _truthy(cond_fn(ctx)):
                            continue
                        if w.action == "UPDATE":
                            new_values = list(tvals)
                            for index, fn in assignments or []:
                                new_values[index] = fn(ctx)
                            self._rewrite_row(
                                target, heap, txn, rid, tvals, new_values
                            )
                        elif w.action == "DELETE":
                            self._lock_row(target, rid, txn)
                            txn.touched_tables.add(target.name)
                            heap.delete(txn, rid)
                        handled.add(rid)
                        affected += 1
                        break
            else:
                ctx = EvalContext((None,) * len(target.columns) + svals)
                for w, cond_fn, _assignments, values in compiled:
                    if w.matched:
                        continue
                    if cond_fn is not None and not _truthy(cond_fn(ctx)):
                        continue
                    raw = [] if w.default_values else [fn(ctx) for fn in values or []]
                    prepared = self._prepare_values(target, w.columns, raw)
                    self._insert_row(
                        target,
                        heap,
                        txn,
                        prepared,
                        do_nothing=False,
                        on_conflict_update=False,
                        conflict_index=None,
                        assignment_fns=[],
                        conflict_where_fn=None,
                        ret_fns=[],
                    )
                    affected += 1
                    break
        return Result(
            columns=[ColumnMeta("count", TypeSpec(DataType.BIGINT))],
            rows=[(affected,)],
            tag=f"MERGE {affected}",
        )

    def _summarize(self, stmt: Summarize, txn: Transaction) -> Result:
        """DuckDB 兼容的 SUMMARIZE：每列 12 项统计摘要。"""
        import math
        import statistics
        from decimal import Decimal

        table = self._catalog.get_table(stmt.table)
        heap = HeapFile(self._bp, table, self._txns)
        all_rows = [tuple(values) for _rid, values in heap.scan(txn)]
        total = len(all_rows)

        def _type_name(t: TypeSpec) -> str:
            if t.unknown:
                return "INTEGER"
            if t.element is not None:
                return f"{_type_name(t.element)}[]"
            return {
                "INT": "INTEGER",
                "TEXT": "VARCHAR",
                "FLOAT": "DOUBLE",
            }.get(t.kind.value, t.kind.value)

        rows = []
        for idx, col in enumerate(table.columns):
            values = [
                row[idx]
                for row in all_rows
                if row[idx] is not None
            ]
            numeric = col.type.kind.is_numeric
            n = len(values)
            count = total
            null_pct = Decimal(
                f"{(total - n) / total * 100:.2f}" if total else "0.00"
            )
            if not total:
                null_pct = None
            approx_unique = len(set(values))
            if values and numeric:
                ordered = sorted(values)
                vmin, vmax = str(ordered[0]), str(ordered[-1])
                avg = str(sum(ordered) / n)
                std = str(statistics.stdev(ordered)) if n > 1 else None

                def _quantile(p: float):
                    pos = max(0.0, min(float(n - 1), p * n - 0.5))
                    lo, hi = math.floor(pos), math.ceil(pos)
                    val = ordered[lo] + (pos - lo) * (ordered[hi] - ordered[lo])
                    if col.type.kind in (DataType.INT, DataType.BIGINT):
                        return str(int(round(val)))
                    return str(val)

                q25, q50, q75 = _quantile(0.25), _quantile(0.5), _quantile(0.75)
            elif values:
                ordered = sorted(values, key=str)
                if col.type.kind is DataType.BOOLEAN:
                    vmin = "false" if False in ordered else "true"
                    vmax = "true" if True in ordered else "false"
                else:
                    vmin, vmax = str(ordered[0]), str(ordered[-1])
                avg = std = q25 = q50 = q75 = None
            else:
                vmin = vmax = avg = std = q25 = q50 = q75 = None
            rows.append(
                (
                    col.name,
                    _type_name(col.type),
                    vmin,
                    vmax,
                    approx_unique,
                    avg,
                    std,
                    q25,
                    q50,
                    q75,
                    count,
                    null_pct,
                )
            )
        names = (
            "column_name", "column_type", "min", "max", "approx_unique",
            "avg", "std", "q25", "q50", "q75", "count", "null_percentage",
        )
        return Result(
            columns=[ColumnMeta(name, TypeSpec(DataType.ANY)) for name in names],
            rows=rows,
            tag=f"SUMMARIZE {len(rows)}",
        )

    def _describe(self, stmt: Describe, txn: Transaction) -> Result:
        """DuckDB 兼容的 DESCRIBE：6 列 (column_name, column_type, null, key, default, extra)。"""
        def _type_name(t: TypeSpec) -> str:
            if t.unknown:
                return "INTEGER"
            if t.element is not None:
                return f"{_type_name(t.element)}[]"
            return {
                "INT": "INTEGER",
                "TEXT": "VARCHAR",
                "FLOAT": "DOUBLE",
            }.get(t.kind.value, t.kind.value)

        if isinstance(stmt.source, str):
            table = self._catalog.get_table(stmt.source)
            rows = [
                (
                    col.name,
                    _type_name(col.type),
                    "NO" if not col.nullable else "YES",
                    "PRI" if col.primary_key else None,
                    repr(col.default) if col.default is not None else None,
                    None,
                )
                for col in table.columns
            ]
        else:
            from ..sql.ast import Query, Select, CompoundSelect

            src = stmt.source
            if isinstance(src, (Select, CompoundSelect)):
                src = Query(src)
            _plan, out_cols = self.binder.bind_query(src)
            rows = [
                (c.name, _type_name(c.type), "YES", None, None, None)
                for c in out_cols
            ]
        return Result(
            columns=[
                ColumnMeta("column_name", TypeSpec(DataType.TEXT)),
                ColumnMeta("column_type", TypeSpec(DataType.TEXT)),
                ColumnMeta("null", TypeSpec(DataType.TEXT)),
                ColumnMeta("key", TypeSpec(DataType.TEXT)),
                ColumnMeta("default", TypeSpec(DataType.TEXT)),
                ColumnMeta("extra", TypeSpec(DataType.TEXT)),
            ],
            rows=rows,
            tag=f"DESCRIBE {len(rows)}",
        )

    def _create_macro(self, stmt: CreateMacro) -> Result:
        key = stmt.name.lower()
        if key in self.macros and not stmt.or_replace:
            raise BinderError(f"宏 {stmt.name} 已存在，请使用 CREATE OR REPLACE MACRO")
        self.macros[key] = stmt
        # parse_sql 缓存 AST，计划缓存按 (id(stmt), schema_version) 键控；
        # 宏定义变化必须推进代际，否则同名 SQL 会复用旧宏的已绑定计划。
        self._catalog.bump_schema(shape=False)
        return Result(tag="CREATE MACRO", notice=f"宏 {stmt.name} 已创建")

    def _drop_macro(self, stmt: DropMacro) -> Result:
        key = stmt.name.lower()
        if key not in self.macros:
            if stmt.if_exists:
                return Result(tag="DROP MACRO", notice="宏不存在，已跳过")
            raise BinderError(f"宏 {stmt.name!r} 不存在")
        del self.macros[key]
        self._catalog.bump_schema(shape=False)
        return Result(tag="DROP MACRO", notice=f"宏 {stmt.name} 已删除")

    def _create_view(self, stmt: CreateView, txn: Transaction) -> Result:
        if stmt.materialized:
            return self._create_materialized_view(stmt, txn)
        if self._catalog.has_table(stmt.name):
            raise TableAlreadyExistsError(
                f"对象 {stmt.name!r} 已存在",
                hint="表名和视图名共享同一个命名空间",
            )
        if self._catalog.has_view(stmt.name) and not stmt.or_replace:
            raise TableAlreadyExistsError(
                f"视图 {stmt.name!r} 已存在",
                hint="使用 CREATE OR REPLACE VIEW 覆盖，或先 DROP VIEW",
            )
        # 建视图时先完整绑定一次，提前暴露未知表/列和类型错误；
        # 视图不物化数据，SELECT 时再按保存的 token 重新绑定。
        binder = self._new_binder()
        if stmt.or_replace:
            # 防止 OR REPLACE 把视图替换成依赖自身的递归定义。
            binder.view_stack = frozenset({stmt.name.lower()})
        if isinstance(stmt.query, Query):
            bound_cols = binder.bind_query(stmt.query)
        else:
            bound_cols = binder.bind_select(stmt.query)
        if stmt.columns:
            if len(stmt.columns) != len(bound_cols):
                raise BinderError(
                    f"视图 {stmt.name!r} 的列清单有 {len(stmt.columns)} 列，"
                    f"但查询输出 {len(bound_cols)} 列",
                    hint="视图列名数量必须与查询输出的列数一致",
                )
            names = [name.lower() for name in stmt.columns]
            if len(set(names)) != len(names):
                raise BinderError(
                    f"视图 {stmt.name!r} 的列名重复",
                    hint="视图列名必须唯一",
                )
        if stmt.or_replace and self._catalog.has_view(stmt.name):
            self._catalog.replace_view(
                txn, stmt.name, stmt.tokens, stmt.columns,
                binder.source_dependencies,
                binder.column_dependencies,
            )
            # 替换可能改变了间接依赖：重算所有视图，避免依赖快照里残留旧表，
            # 也避免新表没有被依赖视图记录而允许 DROP TABLE。
            self._refresh_view_dependencies(txn)
            notice = f"已替换视图 {stmt.name.lower()}"
        else:
            self._catalog.create_view(
                txn, stmt.name, stmt.tokens, stmt.columns,
                binder.source_dependencies,
                binder.column_dependencies,
            )
            notice = f"已创建视图 {stmt.name.lower()}"
        return Result(tag="CREATE VIEW", notice=notice)

    def _drop_view(self, stmt: DropView, txn: Transaction) -> Result:
        if stmt.materialized:
            key = stmt.name.lower()
            if key not in self._mviews:
                if stmt.if_exists:
                    return Result(
                        tag="DROP MATERIALIZED VIEW",
                        notice="物化视图不存在，已跳过",
                    )
                raise TableNotFoundError(f"物化视图 {key} 不存在")
            self._mviews.pop(key)
            self._mv_internal_write = True
            try:
                self._drop_table(DropTable(names=[stmt.name], if_exists=True), txn)
            finally:
                self._mv_internal_write = False
            return Result(
                tag="DROP MATERIALIZED VIEW",
                notice=f"已删除物化视图 {key}",
            )
        try:
            self._catalog.drop_view(txn, stmt.name, stmt.cascade)
        except TableNotFoundError:
            if stmt.if_exists:
                return Result(tag="DROP VIEW", notice="视图不存在，已跳过")
            raise
        return Result(tag="DROP VIEW")

    # ------------------------------------------------------------------
    # 物化视图：semiring IVM（arXiv:2606.07795）的可执行子集。
    # 路由规则对应论文的二分：可插入的合取视图走增量 delta；自连接、
    # 聚合、DISTINCT、GROUP BY、LIMIT、子查询等形状按论文的条件下界
    # 回退为事务内全量重算。MV 行存在真实表里（事务一致、崩溃安全）。
    # ------------------------------------------------------------------

    def _mv_guard(self, table_name: str, op: str) -> None:
        if self._mv_internal_write:
            return
        key = (table_name or "").lower()
        if key in self._mviews:
            raise NotSupportedError(
                f"物化视图 {key} 只读",
                hint=f"物化视图由引擎维护，不能直接 {op}；"
                "如需重建请 DROP MATERIALIZED VIEW 后重建",
            )

    def _mv_insert_pending(self, stmt: Insert, table) -> Optional[dict]:
        table_name = table.name.lower()
        affected = [
            name for name, mv in self._mviews.items() if table_name in mv["bases"]
        ]
        if not affected:
            return None
        incremental = all(self._mviews[name]["incremental"] for name in affected)
        return {
            "table": table_name,
            "rows": [],
            # 增量只对 VALUES 且无 upsert 的 INSERT 成立；其余走全量重算
            "eligible": incremental
            and stmt.query is None
            and stmt.on_conflict_update is None,
        }

    def _mv_after_dml(self, txn, table_name: str, event: str) -> None:
        pending, self._mv_pending = self._mv_pending, None
        key = (table_name or "").lower()
        affected = [
            (name, mv) for name, mv in self._mviews.items() if key in mv["bases"]
        ]
        if not affected:
            return
        for name, mv in affected:
            if (
                event == "insert"
                and mv["incremental"]
                and pending is not None
                and pending["eligible"]
                and pending["rows"]
            ):
                try:
                    self._mv_apply_delta(txn, name, mv, key, pending["rows"])
                    continue
                except Exception:
                    pass  # 增量路径失败一律退回全量重算，MV 永不陈旧
            self._mv_fallback_count += 1
            self._mv_recompute(txn, name, mv)

    def _mv_shape(self, query, tokens) -> tuple[frozenset, bool, str]:
        """分析定义形状：返回 (基表集, 是否可增量, 回退原因)。"""
        if not isinstance(query, (Query, Select)):
            return frozenset(), False, "UNION 等复合定义"
        # 解析器会把 FROM (SELECT ...) 折叠成普通表名，丢失内层语义；
        # 含括号子查询/VALUES 数据源的定义一律回退
        text = " ".join(value for _kind, value in (tokens or []))
        if re.search(r"\b(?:from|join)\s*\(", text, re.IGNORECASE):
            return frozenset(), False, "定义含子查询/VALUES 数据源"
        sel = query.select if isinstance(query, Query) else query
        bases_list: list[str] = []
        for ref in sel.from_:
            bases_list.append(ref.name.lower())
            for j in ref.joins:
                bases_list.append(j.table.name.lower())
        bases = frozenset(bases_list)
        if not bases_list:
            return bases, False, "无基表"
        if len(bases_list) != len(bases):
            return bases, False, "自连接"
        flags: list[str] = []
        if isinstance(query, Query) and query.ctes:
            flags.append("CTE")
        if getattr(sel, "group_by", None) or getattr(sel, "group_by_all", False):
            flags.append("GROUP BY")
        if getattr(sel, "having", None):
            flags.append("HAVING")
        if getattr(sel, "distinct", False) or getattr(sel, "distinct_on", None):
            flags.append("DISTINCT")
        if getattr(sel, "limit", None) is not None or getattr(sel, "offset", None) is not None:
            flags.append("LIMIT/OFFSET")
        if getattr(sel, "windows", None) or getattr(sel, "qualify", None):
            flags.append("窗口")
        if getattr(sel, "with_ties", False):
            flags.append("WITH TIES")
        exprs = [it.expr for it in sel.items]
        if sel.where is not None:
            exprs.append(sel.where)
        for ref in sel.from_:
            for j in ref.joins:
                if j.on is not None:
                    exprs.append(j.on)
        has_agg = False
        has_sub = False
        for expr in exprs:
            a, s = self._mv_scan_expr(expr)
            has_agg = has_agg or a
            has_sub = has_sub or s
        if has_agg:
            flags.append("聚合")
        if has_sub:
            flags.append("子查询")
        if flags:
            return bases, False, "、".join(flags)
        return bases, True, ""

    def _mv_scan_expr(self, node) -> tuple[bool, bool]:
        """泛型遍历表达式树：返回 (含聚合, 含子查询)。"""
        has_agg = False
        has_sub = False
        stack = [node]
        seen: set[int] = set()
        while stack:
            cur = stack.pop()
            if cur is None or isinstance(cur, (str, int, float, bool, bytes)):
                continue
            key = id(cur)
            if key in seen:
                continue
            seen.add(key)
            if isinstance(cur, FunctionCall):
                if cur.over is None and cur.name.upper() in AGGREGATE_FUNCTIONS:
                    has_agg = True
            if isinstance(cur, (Query, Select)):
                has_sub = True
                continue
            if hasattr(cur, "__dataclass_fields__"):
                for f in fields(cur):
                    value = getattr(cur, f.name, None)
                    if isinstance(value, (list, tuple)):
                        stack.extend(value)
                    else:
                        stack.append(value)
        return has_agg, has_sub

    def _create_materialized_view(self, stmt: CreateView, txn: Transaction) -> Result:
        name = stmt.name.lower()
        if (
            name in self._mviews
            or self._catalog.has_table(name)
            or self._catalog.has_view(name)
        ):
            raise TableAlreadyExistsError(
                f"对象 {stmt.name!r} 已存在",
                hint="物化视图与表/视图共享命名空间，先 DROP MATERIALIZED VIEW",
            )
        binder = self._new_binder()
        if isinstance(stmt.query, Query):
            _plan, out_cols = binder.bind_query(stmt.query)
        else:
            _plan, out_cols = binder.bind_select(stmt.query)
        bases, incremental, reason = self._mv_shape(stmt.query, stmt.tokens)
        if not bases:
            raise NotSupportedError(
                "物化视图定义必须引用至少一张基表",
                hint="无基表的物化视图没有可维护的增量来源",
            )
        columns: list[ColumnDef] = []
        seen: set[str] = set()
        for i, out in enumerate(out_cols):
            col_name = out.name.lower()
            if stmt.columns and i < len(stmt.columns):
                col_name = stmt.columns[i].lower()
            if not _IDENT_RE.match(col_name) or col_name in seen:
                raise BinderError(
                    "物化视图的输出列名必须是合法且唯一的标识符",
                    detail=f"第 {i + 1} 列是 {out.name!r}",
                    hint="给表达式加一个 AS 别名",
                )
            seen.add(col_name)
            columns.append(ColumnDef(name=col_name, type=out.type))
        self._create_table(CreateTable(name=stmt.name, columns=columns), txn)
        rows = self._run_query_rows(stmt.query, txn)
        self._mv_append_rows(txn, name, rows)
        self._mviews[name] = {
            "bases": bases,
            "incremental": incremental,
            "reason": reason,
            "query": stmt.query,
        }
        if incremental:
            notice = f"已创建物化视图 {name}（增量维护，基表 {len(bases)} 张）"
        else:
            notice = f"已创建物化视图 {name}（回退全量重算：{reason}）"
        return Result(tag="CREATE MATERIALIZED VIEW", notice=notice)

    def _run_query_rows(self, query, txn) -> list[tuple]:
        stmt = query if isinstance(query, Query) else Query(select=query)
        result = self._select(stmt, txn)
        return [tuple(row) for row in result.rows]

    def _mv_append_rows(self, txn, name: str, rows: list[tuple]) -> None:
        if not rows:
            return
        table = self._catalog.get_table(name)
        col_list = ", ".join(c.name for c in table.columns)
        chunk = 500
        self._mv_internal_write = True
        try:
            for start in range(0, len(rows), chunk):
                part = rows[start : start + chunk]
                values = ", ".join(
                    "(" + ", ".join(Literal(v).render() for v in row) + ")"
                    for row in part
                )
                sql = f"INSERT INTO {name} ({col_list}) VALUES {values}"
                for parsed in parse_sql(sql):
                    self.run(parsed, txn)
        finally:
            self._mv_internal_write = False

    def _mv_swap_base(self, query, base_table: str, temp: str) -> None:
        sel = query.select if isinstance(query, Query) else query
        for ref in sel.from_:
            if ref.name.lower() == base_table:
                ref.name = temp
            for j in ref.joins:
                if j.table.name.lower() == base_table:
                    j.table.name = temp

    def _mv_apply_delta(self, txn, name, mv, base_table: str, rows: list[tuple]) -> None:
        self._mv_delta_seq += 1
        delta_table = f"__mv_delta_{self._mv_delta_seq}"
        base = self._catalog.get_table(base_table)
        col_list = ", ".join(c.name for c in base.columns)
        values = ", ".join(
            "(" + ", ".join(Literal(v).render() for v in row) + ")" for row in rows
        )
        for parsed in parse_sql(
            f"CREATE TABLE {delta_table} AS SELECT * FROM (VALUES {values}) AS t({col_list})"
        ):
            self.run(parsed, txn)
        try:
            delta_query = deepcopy(mv["query"])
            self._mv_swap_base(delta_query, base_table, delta_table)
            delta_rows = self._run_query_rows(delta_query, txn)
            self._mv_append_rows(txn, name, delta_rows)
        finally:
            for parsed in parse_sql(f"DROP TABLE {delta_table}"):
                self.run(parsed, txn)

    def _mv_recompute(self, txn, name, mv) -> None:
        rows = self._run_query_rows(mv["query"], txn)
        self._mv_internal_write = True
        try:
            for parsed in parse_sql(f"DELETE FROM {name}"):
                self.run(parsed, txn)
        finally:
            self._mv_internal_write = False
        self._mv_append_rows(txn, name, rows)

    # ------------------------------------------------------------------
    # 零成本 NDV（arXiv:2603.24606）：写入路径虚拟分段元数据。
    # 每个插入行 O(1) 摊销登记；封段后只留 (rows, nulls, size, min, max)
    # 元数据。UPDATE/DELETE/upsert 使元数据失效（段不再等价于行的划分）。
    # ------------------------------------------------------------------

    def _ndv_observe(self, table_name: str, values: tuple) -> None:
        key = table_name.lower()
        entry = self._ndv_stats.get(key)
        if entry is None:
            table = self._catalog.get_table(table_name)
            if table.row_count_hint != 1:
                # 漏斗回调时 heap.insert 已把本行计入 row_count_hint：
                # ==1 表示这是全表第一行（段元数据从此覆盖全部活行）。
                # 重开库有存量行 / 删除后又插入等场景 hint != 1，不可用。
                self._ndv_stats[key] = {"valid": False}
                return
            entry = {
                "valid": True,
                "columns": [ColumnSegments() for _ in table.columns],
                "names": [c.name.lower() for c in table.columns],
                "fp": PageFingerprints(max_pages=FINGERPRINT_MAX_PAGES),
            }
            # 相关列对共现 zone：列数不多时跟踪全部可比较列对——对数 O(n²)，
            # 每页每对要存页内实际共现值，列太多时内存代价盖过剪枝收益。
            comparable = [
                c.name.lower()
                for c in table.columns
                if c.type.kind.is_numeric or c.type.kind.is_string
            ]
            if 0 < len(comparable) <= 6:
                entry["fp"].track_pairs(
                    [
                        (a, b)
                        for i, a in enumerate(comparable)
                        for b in comparable[i + 1 :]
                    ]
                )
            self._ndv_stats[key] = entry
        if not entry["valid"]:
            return
        columns = entry["columns"]
        if len(values) != len(columns):
            entry["valid"] = False
            return
        for seg, value in zip(columns, values):
            seg.observe(value)

    def _ndv_invalidate(self, table_name: str) -> None:
        entry = self._ndv_stats.get((table_name or "").lower())
        if entry is not None:
            entry["valid"] = False

    def _feedback_invalidate(self, table_name: str) -> None:
        """结构级重写（VACUUM FULL/CLUSTER/TRUNCATE）后清空反馈模型。

        普通 DML 不清：反馈选择率是慢变量，逐行失效会让模型永远建不起来。
        """
        self._catalog.feedback.invalidate_table(table_name)

    def _ndv_refresh_stats(self, table: TableDef) -> bool:
        """用分段元数据刷新 n_distinct/null_frac；成功返回 True（零扫描）。"""
        entry = self._ndv_stats.get(table.name.lower())
        if entry is None or not entry["valid"]:
            return False
        columns = entry["columns"]
        for seg in columns:
            seg.seal_open()
        if not all(seg.usable for seg in columns):
            return False
        # 各列观察的是同一批漏斗回调，total_rows 取任意列即可（不能求和）
        total_rows = columns[0].total_rows
        if total_rows <= 0:
            return False
        for seg, column in zip(columns, table.columns):
            is_integer = bool(seg.segments) and all(
                isinstance(s.min, int)
                and not isinstance(s.min, bool)
                and isinstance(s.max, int)
                and not isinstance(s.max, bool)
                for s in seg.segments
            )
            est = estimate_column(
                seg.segments,
                seg.total_rows,
                seg.total_nulls,
                is_integer=is_integer,
                is_text=column.type.is_string,
            )
            if est is None:
                return False
            key = column.name.lower()
            stats = table.column_stats.get(key)
            if stats is None:
                stats = ColumnStats()
                table.column_stats[key] = stats
            # AdaNDV 式乘性校正：用 EXPLAIN ANALYZE 的真值 NDV 观测修正
            # 零成本估计器的系统性高估/低估，仍夹在 [1, 非 NULL 行数]。
            factor = self._catalog.feedback.ndv_factor(table.name, key)
            cap = max(1, seg.total_rows - seg.total_nulls)
            stats.n_distinct = max(1, min(int(round(est.ndv * factor)), cap))
            stats.null_frac = (
                est.total_nulls / est.total_rows if est.total_rows else 0.0
            )
        table.row_count_hint = total_rows
        table.stats_rows = total_rows
        # 哨兵 1：xBound 硬下界要求 stats_sample_rows==0 且改动账清零才
        # 启用；估计的 n_distinct 可能高估（混合取 max），不进硬下界，
        # 保持保守。改动账照常清零，遵守 autostats 契约。
        table.stats_sample_rows = max(1, table.stats_sample_rows)
        table.rows_modified_since_analyze = 0
        # 统计窗口同样重置索引使用统计
        self._index_usage.pop(table.name.lower(), None)
        self._index_writes.pop(table.name.lower(), None)
        return True

    def _create_table_as(
        self, stmt: CreateTableAs, txn: Transaction
    ) -> Result:
        if self._catalog.has_table(stmt.name):
            if stmt.if_not_exists:
                return Result(tag="CREATE TABLE", notice="表已存在，已跳过")
            if stmt.or_replace:
                self._drop_table(
                    DropTable(names=[stmt.name], if_exists=True), txn
                )
            else:
                raise TableAlreadyExistsError(
                    f"表 {stmt.name!r} 已存在",
                    hint="使用 DROP TABLE 后再建",
                )

        plan, out_cols = self.binder.bind_select(stmt.query)
        columns: list[Column] = []
        seen: set[str] = set()
        for i, out in enumerate(out_cols, start=1):
            name = out.name.lower()
            if not _IDENT_RE.match(name) or name in seen:
                raise BinderError(
                    "CREATE TABLE AS 的列名必须是合法且唯一的标识符",
                    detail=f"第 {i} 列是 {out.name!r}",
                    hint="给表达式加一个 AS 别名，例如 COUNT(*) AS n",
                )
            seen.add(name)
            # CTAS 必须把 unknown（SELECT NULL）落成具体可存储类型；
            # PostgreSQL 也把这种列推成 text。
            col_type = TypeSpec(DataType.TEXT) if out.type.unknown else out.type
            columns.append(Column(name=name, type=col_type, nullable=True))

        self._catalog.create_table(txn, stmt.name, columns, [])
        table = self._catalog.get_table(stmt.name)
        heap = HeapFile(self._bp, table, self._txns)
        # 先物化查询结果：如果来源恰好读了同名的旧表（IF NOT EXISTS 不适用），
        # 建表之后再读会改变语义。这里统一在写入前固定结果集。
        source_rows = [tuple(row) for row in self._execute(plan, txn)]
        for row in source_rows:
            heap.insert(txn, list(row))

        self._persist_catalog(txn)
        return Result(
            affected=len(source_rows),
            columns=[ColumnMeta("count", TypeSpec(DataType.BIGINT))],
            rows=[(len(source_rows),)],
            tag=f"CREATE TABLE AS SELECT ({len(source_rows)} rows)",
        )

    def _alter_add_column(self, stmt: AlterTableAddColumn, txn: Transaction) -> Result:
        table = self._catalog.get_table(stmt.table)
        name = stmt.column.name.lower()
        if table.has_column(name):
            if stmt.if_not_exists:
                return Result(
                    tag="ALTER TABLE",
                    notice=f"列 {name} 已存在，已跳过",
                )
            raise BinderError(
                f"列 {name!r} 已存在",
                hint="换一个列名，或先 DROP TABLE 重建",
            )
        column = _to_column(stmt.column)
        if not column.nullable and column.default is None:
            raise NotSupportedError(
                "ADD COLUMN NOT NULL 需要提供 DEFAULT",
                hint="已有行没有这个列的值；先加可空列，再 UPDATE 后改约束",
            )
        new_checks = self._collect_column_checks(
            table, column.name, stmt.column.checks
        )
        # 先用“旧列 + 新列默认值”拼出存量行的完整形状，验证新 CHECK；
        # 校验失败时不修改目录，避免加列成功但约束没落地的半状态。
        provisional = TableDef(
            name=table.name,
            columns=list(table.columns) + [column],
            indexes=table.indexes,
            checks=dict(table.checks, **new_checks),
        )
        for check in new_checks.values():
            self._compile_check(provisional, check)
        if new_checks:
            heap = HeapFile(self._bp, table, self._txns)
            for _rid, values in heap.scan(txn):
                padded = list(values)
                while len(padded) < len(provisional.columns):
                    padded.append(column.default)
                for check in new_checks.values():
                    fn = self._compile_check(provisional, check)
                    result = fn(EvalContext(tuple(padded)))
                    if result is not None and not bool(result):
                        raise CheckViolationError(
                            f"已有行违反 CHECK 约束 {check.name!r}",
                            detail=f"表 {table.name} 的存量数据不满足新列约束",
                            hint="换一个默认值，或先 UPDATE 修正存量行",
                        )

        old_columns = list(table.columns)
        old_checks = dict(table.checks)
        table.columns.append(column)
        table.checks.update(new_checks)

        def undo() -> None:
            table.columns = old_columns
            table.checks = old_checks

        txn.undo_log.append(undo)
        self._persist_catalog(txn)
        notice = (
            f"已添加列 {name}；旧记录在读取时按默认值补齐，"
            "不重写堆页"
        )
        ref = stmt.column.references
        if ref is not None:
            fk_result = self._alter_add_constraint(
                AlterTableAddConstraint(
                    table=stmt.table,
                    constraint=TableConstraint(
                        kind="FOREIGN KEY",
                        columns=[name],
                        name=ref.name,
                        ref_table=ref.ref_table,
                        ref_columns=list(ref.ref_columns),
                        on_delete=ref.on_delete,
                        on_update=ref.on_update,
                        match_type=ref.match_type,
                        deferrable=ref.deferrable,
                        initially_deferred=ref.initially_deferred,
                    ),
                ),
                txn,
            )
            notice += f"；{fk_result.notice}"
        return Result(tag="ALTER TABLE", notice=notice)

    def _alter_default(
        self, stmt: AlterTableAlterDefault, txn: Transaction
    ) -> Result:
        from ..sql.ast import Literal

        table = self._catalog.get_table(stmt.table)
        index = table.column_index(stmt.column)
        column = table.columns[index]
        if stmt.default is not None:
            if not isinstance(stmt.default, Literal):
                raise NotSupportedError(
                    "ALTER COLUMN SET DEFAULT 目前只支持字面常量",
                    hint="默认值不能引用列或函数",
                )
            value = stmt.default.value
            if value is not None:
                try:
                    value = column.type.coerce(value)
                except ValueError as exc:
                    raise TypeMismatchError(
                        f"列 {column.name} 的默认值类型不匹配",
                        detail=str(exc),
                    ) from exc
        else:
            value = None
        old = column
        table.columns[index] = replace(column, default=value)

        def undo() -> None:
            table.columns[index] = old

        txn.undo_log.append(undo)
        self._persist_catalog(txn)
        action = "设置" if stmt.default is not None else "删除"
        return Result(
            tag="ALTER TABLE",
            notice=f"已{action}列 {column.name} 的默认值",
        )

    def _alter_nullability(
        self, stmt: AlterTableAlterNullability, txn: Transaction
    ) -> Result:
        """SET/DROP NOT NULL：只改目录约束，不重写任何已有记录。

        SET NOT NULL 必须先扫描堆表确认没有 NULL；校验失败时目录保持原样。
        主键列天然 NOT NULL，拒绝 DROP NOT NULL，避免破坏主键索引的不变量。
        """
        table = self._catalog.get_table(stmt.table)
        index = table.column_index(stmt.column)
        column = table.columns[index]
        if stmt.nullable and column.primary_key:
            raise BinderError(
                f"列 {column.name!r} 属于主键，不能 DROP NOT NULL",
                hint="主键列必须保持 NOT NULL",
            )

        checked = 0
        if not stmt.nullable:
            heap = HeapFile(self._bp, table, self._txns)
            for _rid, values in heap.scan(txn):
                checked += 1
                if values[index] is None:
                    raise NotNullViolationError(
                        f"列 {column.name!r} 存在 NULL，无法 SET NOT NULL",
                        detail=f"已扫描 {checked} 行，首次发现 NULL",
                        hint="先 UPDATE 或 DELETE 含 NULL 的行",
                    )

        old = column
        table.columns[index] = replace(column, nullable=stmt.nullable)

        def undo() -> None:
            table.columns[index] = old

        txn.undo_log.append(undo)
        self._persist_catalog(txn)
        action = "删除" if stmt.nullable else "设置"
        notice = f"已{action}列 {column.name} 的 NOT NULL 约束"
        if not stmt.nullable:
            notice += f"；已校验 {checked} 行"
        return Result(tag="ALTER TABLE", notice=notice)

    def _alter_type(
        self, stmt: AlterTableAlterType, txn: Transaction
    ) -> Result:
        table = self._catalog.get_table(stmt.table)
        index = table.column_index(stmt.column)
        old_column = table.columns[index]
        new_type = stmt.type
        if new_type == old_column.type:
            return Result(
                tag="ALTER TABLE",
                notice=f"列 {old_column.name} 的类型已经是 {new_type.name}",
            )
        own_fk_dependents = [
            fk for fk in table.foreign_keys.values()
            if old_column.name in fk.columns
        ]
        ext_fk_dependents = [
            (other, fk)
            for other in self._catalog.list_tables()
            if other is not table
            for fk in other.foreign_keys.values()
            if (
                fk.ref_table == table.name
                and old_column.name in fk.ref_columns
            )
        ]
        removed_constraints = (
            {fk.name for fk in own_fk_dependents}
            | {fk.name for _other, fk in ext_fk_dependents}
        )
        if not stmt.cascade:
            if own_fk_dependents:
                fk = own_fk_dependents[0]
                raise NotSupportedError(
                    f"列 {old_column.name!r} 被外键约束 {fk.name!r} 引用",
                    hint="先删除外键约束，再修改列类型",
                )
            if ext_fk_dependents:
                other, fk = ext_fk_dependents[0]
                raise NotSupportedError(
                    f"列 {old_column.name!r} 被表 {other.name} 的外键 "
                    f"{fk.name!r} 引用",
                    hint="先删除外键约束，再修改列类型",
                )
        else:
            fk_holders: dict[str, tuple[TableDef, dict[str, ForeignKeyDef]]] = {}
            if own_fk_dependents:
                fk_holders[table.name] = (table, dict(table.foreign_keys))
            for other, _fk in ext_fk_dependents:
                if other.name not in fk_holders:
                    fk_holders[other.name] = (
                        other,
                        dict(other.foreign_keys),
                    )
            for holder, old_map in fk_holders.values():
                holder.foreign_keys = {
                    name: fk
                    for name, fk in holder.foreign_keys.items()
                    if not (
                        (holder is table and old_column.name in fk.columns)
                        or (
                            fk.ref_table == table.name
                            and old_column.name in fk.ref_columns
                        )
                    )
                }

            if fk_holders:

                def undo_cascade_fks() -> None:
                    for holder, old_map in fk_holders.values():
                        holder.foreign_keys = old_map

                txn.undo_log.append(undo_cascade_fks)
        # 先物化旧行：类型一旦改变，后续 scan 会按新类型解码旧记录。
        heap = HeapFile(self._bp, table, self._txns)
        source_rows = [
            (rid, list(values)) for rid, values in heap.scan(txn)
        ]
        using_fn = None
        if stmt.using is not None:
            schema = Schema(
                [
                    SchemaColumn(table.name, col.name, col.type)
                    for col in table.columns
                ]
            )
            using_fn, _result_type = self.binder.compile(
                stmt.using, schema, allow_agg=False
            )
        converted: list[tuple[Any, list[Any], list[Any]]] = []
        for rid, values in source_rows:
            new_values = list(values)
            source_value = values[index]
            if using_fn is not None:
                source_value = using_fn(EvalContext(tuple(values)))
            try:
                new_values[index] = new_type.coerce(source_value)
            except TypeMismatchError as exc:
                raise TypeMismatchError(
                    f"列 {old_column.name} 无法从 {old_column.type.name} "
                    f"转换为 {new_type.name}",
                    detail=f"行 {rid}：{exc}",
                    hint="先 UPDATE 修正不兼容的值，或改用可转换的目标类型",
                ) from exc
            if new_values[index] is None and not old_column.nullable:
                raise NotNullViolationError(
                    f"列 {old_column.name} 的 USING 表达式产生了 NULL",
                    detail=f"行 {rid}",
                    hint="保证转换表达式对每一行都返回非 NULL，或先 DROP NOT NULL",
                )
            converted.append((rid, values, new_values))

        new_default = old_column.default
        if new_default is not None:
            try:
                new_default = new_type.coerce(new_default)
            except TypeMismatchError as exc:
                raise TypeMismatchError(
                    f"列 {old_column.name} 的默认值无法转换为 {new_type.name}",
                    detail=str(exc),
                    hint="先用 ALTER COLUMN ... DROP DEFAULT 清除默认值",
                ) from exc

        new_columns = list(table.columns)
        new_columns[index] = replace(
            old_column, type=new_type, default=new_default
        )
        provisional = TableDef(
            name=table.name,
            columns=new_columns,
            indexes=table.indexes,
            checks=table.checks,
        )
        for check in table.checks.values():
            self._compile_check(provisional, check)
        for _rid, _old_values, new_values in converted:
            self._check_checks(provisional, new_values)

        old_columns = list(table.columns)
        old_indexes = dict(table.indexes)
        self._snapshot_table_state(table, txn)
        old_heap_pages = heap.collect_pages()

        # 旧版本仍按旧列类型编码；不能在原堆页上 UPDATE，否则后续扫描
        # 会用新 schema 解码旧版本。这里把可见行写入一棵新的堆页链，
        # 然后一次性切换目录里的 root/last_page，旧页链不再被引用。
        shadow = TableDef(name=table.name, columns=new_columns)
        shadow_heap = HeapFile(self._bp, shadow, self._txns)
        for _rid, _old_values, new_values in converted:
            shadow_heap.insert(txn, new_values)

        table.columns = new_columns
        table.root_page = shadow.root_page
        table.last_page = shadow.last_page
        table.row_count_hint = shadow.row_count_hint
        txn.freed_pages.update(old_heap_pages)

        def undo() -> None:
            table.columns = old_columns

        txn.undo_log.append(undo)

        rebuilt = 0
        if old_indexes:
            rebuilt, _entries = self._rebuild_indexes(table, txn)
        self._persist_catalog(txn)
        old_modes = {
            name: txn.constraint_modes[name]
            for name in removed_constraints
            if name in txn.constraint_modes
        }
        for name in old_modes:
            txn.constraint_modes.pop(name, None)
        if old_modes:

            def undo_modes() -> None:
                txn.constraint_modes.update(old_modes)

            txn.undo_log.append(undo_modes)
        index_note = (
            f"；重建 {rebuilt} 个索引" if rebuilt else ""
        )
        cascade_note = ""
        fk_count = len(own_fk_dependents) + len(ext_fk_dependents)
        if stmt.cascade and fk_count:
            cascade_note = f"；级联删除 {fk_count} 个外键"
        return Result(
            tag="ALTER TABLE",
            notice=(
                f"已把列 {old_column.name} 的类型从 {old_column.type.name} "
                f"改为 {new_type.name}；重写 {len(converted)} 行"
                f"{index_note}{cascade_note}"
            ),
        )

    def _alter_drop_column(
        self, stmt: AlterTableDropColumn, txn: Transaction
    ) -> Result:
        table = self._catalog.get_table(stmt.table)
        if not table.has_column(stmt.column):
            if stmt.if_exists:
                return Result(
                    tag="ALTER TABLE",
                    notice=f"列 {stmt.column} 不存在，已跳过",
                )
            raise BinderError(
                f"列 {stmt.column!r} 不存在",
                hint=f"可用列：{', '.join(table.column_names)}",
            )
        index = table.column_index(stmt.column)
        column = table.columns[index]
        view_dependents = self._catalog._view_column_dependents(
            table.name, column.name
        )
        if view_dependents and not stmt.cascade:
            raise BinderError(
                f"列 {column.name!r} 被视图依赖："
                f"{', '.join(view_dependents)}",
                hint="使用 DROP COLUMN ... CASCADE，或先 DROP VIEW 依赖它的视图",
            )
        if len(table.columns) == 1:
            raise NotSupportedError(
                "表必须至少保留一列，不能删除最后一列",
                hint="可以先 DROP TABLE 再重建空表",
            )
        own_fk_dependents = [
            fk for fk in table.foreign_keys.values()
            if column.name in fk.columns
        ]
        ext_fk_dependents = [
            (other, fk)
            for other in self._catalog.list_tables()
            if other is not table
            for fk in other.foreign_keys.values()
            if fk.ref_table == table.name and column.name in fk.ref_columns
        ]
        index_dependents = [
            idx for idx in table.indexes.values()
            if column.name in idx.columns
        ]
        removed_constraints = (
            {fk.name for fk in own_fk_dependents}
            | {fk.name for _other, fk in ext_fk_dependents}
            | {idx.name for idx in index_dependents}
        )

        def check_uses_column(check: CheckDef) -> bool:
            tokens = list(check.tokens)
            for pos, (kind, value) in enumerate(tokens):
                if kind not in ("ident", "keyword"):
                    continue
                if value.lower() != column.name:
                    continue
                # ``t.a`` 里的 ``t`` 是表限定符，不是列引用。
                if pos + 1 < len(tokens) and tokens[pos + 1][0] == "dot":
                    continue
                return True
            return False

        check_dependents = [
            check for check in table.checks.values()
            if check_uses_column(check)
        ]

        if not stmt.cascade:
            if own_fk_dependents:
                fk = own_fk_dependents[0]
                raise NotSupportedError(
                    f"列 {column.name!r} 被外键约束 {fk.name!r} 引用",
                    hint="先 ALTER TABLE ... DROP CONSTRAINT 删除外键",
                )
            if ext_fk_dependents:
                other, fk = ext_fk_dependents[0]
                raise NotSupportedError(
                    f"列 {column.name!r} 被表 {other.name} 的外键 "
                    f"{fk.name!r} 引用",
                    hint="先删除引用它的外键约束",
                )
            if index_dependents:
                idx = index_dependents[0]
                raise NotSupportedError(
                    f"列 {column.name!r} 被索引/约束 {idx.name!r} 引用",
                    hint="先 DROP INDEX 或 ALTER TABLE ... DROP CONSTRAINT",
                )
            if check_dependents:
                check = check_dependents[0]
                raise BinderError(
                    f"CHECK 约束 {check.name!r} 引用了列 {column.name!r}",
                    hint="先删除引用该列的 CHECK 约束",
                )
        else:
            fk_holders: dict[str, tuple[TableDef, dict[str, ForeignKeyDef]]] = {}
            if own_fk_dependents:
                fk_holders[table.name] = (table, dict(table.foreign_keys))
            for other, _fk in ext_fk_dependents:
                if other.name not in fk_holders:
                    fk_holders[other.name] = (
                        other,
                        dict(other.foreign_keys),
                    )
            for holder, old_map in fk_holders.values():
                holder.foreign_keys = {
                    name: fk
                    for name, fk in holder.foreign_keys.items()
                    if not (
                        (holder is table and column.name in fk.columns)
                        or (
                            fk.ref_table == table.name
                            and column.name in fk.ref_columns
                        )
                    )
                }

            if fk_holders:

                def undo_cascade_fks() -> None:
                    for holder, old_map in fk_holders.values():
                        holder.foreign_keys = old_map

                txn.undo_log.append(undo_cascade_fks)

            old_checks = dict(table.checks)
            for check in check_dependents:
                del table.checks[check.name]
            if check_dependents:

                def undo_cascade_checks() -> None:
                    table.checks = old_checks

                txn.undo_log.append(undo_cascade_checks)

            for idx in index_dependents:
                self._catalog.drop_index(txn, idx.name)

        for view_name in view_dependents:
            self._catalog.drop_view(txn, view_name, cascade=True)

        heap = HeapFile(self._bp, table, self._txns)
        source_rows = [
            (rid, list(values)) for rid, values in heap.scan(txn)
        ]
        new_columns = [
            col for pos, col in enumerate(table.columns) if pos != index
        ]
        new_rows: list[list[Any]] = []
        for _rid, values in source_rows:
            new_values = values[:index] + values[index + 1 :]
            new_rows.append(new_values)

        provisional = TableDef(
            name=table.name,
            columns=new_columns,
            checks=table.checks,
        )
        for check in table.checks.values():
            self._compile_check(provisional, check)
        for values in new_rows:
            self._check_checks(provisional, values)

        old_columns = list(table.columns)
        old_indexes = dict(table.indexes)
        self._snapshot_table_state(table, txn)
        old_heap_pages = heap.collect_pages()

        shadow = TableDef(name=table.name, columns=new_columns)
        shadow_heap = HeapFile(self._bp, shadow, self._txns)
        for values in new_rows:
            shadow_heap.insert(txn, values)

        table.columns = new_columns
        table.root_page = shadow.root_page
        table.last_page = shadow.last_page
        table.row_count_hint = shadow.row_count_hint
        txn.freed_pages.update(old_heap_pages)

        def undo() -> None:
            table.columns = old_columns

        txn.undo_log.append(undo)

        rebuilt = 0
        if old_indexes:
            rebuilt, _entries = self._rebuild_indexes(table, txn)
        self._persist_catalog(txn)
        old_modes = {
            name: txn.constraint_modes[name]
            for name in removed_constraints
            if name in txn.constraint_modes
        }
        for name in old_modes:
            txn.constraint_modes.pop(name, None)
        if old_modes:

            def undo_modes() -> None:
                txn.constraint_modes.update(old_modes)

            txn.undo_log.append(undo_modes)
        index_note = f"；重建 {rebuilt} 个索引" if rebuilt else ""
        cascade_parts: list[str] = []
        if stmt.cascade:
            fk_count = len(own_fk_dependents) + len(ext_fk_dependents)
            if fk_count:
                cascade_parts.append(f"{fk_count} 个外键")
            if index_dependents:
                cascade_parts.append(f"{len(index_dependents)} 个索引")
            if check_dependents:
                cascade_parts.append(f"{len(check_dependents)} 个 CHECK 约束")
            if view_dependents:
                cascade_parts.append(f"{len(view_dependents)} 个视图")
        cascade_note = (
            f"；级联删除 {'、'.join(cascade_parts)}"
            if cascade_parts
            else ""
        )
        return Result(
            tag="ALTER TABLE",
            notice=(
                f"已删除列 {column.name}；重写 {len(new_rows)} 行"
                f"{index_note}{cascade_note}"
            ),
        )

    def _alter_rename_constraint(
        self, stmt: AlterTableRenameConstraint, txn: Transaction
    ) -> Result:
        table = self._catalog.get_table(stmt.table)
        old_key = stmt.old_name.lower()
        new_key = stmt.new_name.lower()
        if (
            old_key not in table.checks
            and old_key not in table.indexes
            and old_key not in table.foreign_keys
        ):
            raise BinderError(
                f"表 {table.name} 没有约束 {stmt.old_name!r}",
                hint="约束名可由 SHOW CREATE TABLE 或 \\d 查看",
            )
        if (
            new_key in table.checks
            or new_key in table.indexes
            or new_key in table.foreign_keys
        ):
            if new_key != old_key:
                raise BinderError(
                    f"约束名 {stmt.new_name!r} 已被占用",
                    hint="同一张表内约束/索引名必须唯一",
                )
        if old_key == new_key:
            return Result(
                tag="ALTER TABLE",
                notice=f"约束名已经是 {new_key}",
            )

        if old_key in table.checks:
            check = table.checks[old_key]
            new_check = replace(check, name=new_key)
            table.checks.pop(old_key)
            table.checks[new_key] = new_check
            old_mode = txn.constraint_modes.pop(old_key, None)

            def undo() -> None:
                table.checks.pop(new_key, None)
                table.checks[old_key] = check
                if old_mode is not None:
                    txn.constraint_modes[old_key] = old_mode

            txn.undo_log.append(undo)
        elif old_key in table.foreign_keys:
            fk = table.foreign_keys[old_key]
            new_fk = replace(fk, name=new_key)
            table.foreign_keys.pop(old_key)
            table.foreign_keys[new_key] = new_fk
            old_mode = txn.constraint_modes.pop(old_key, None)
            if old_mode is not None:
                txn.constraint_modes[new_key] = old_mode

            def undo() -> None:
                table.foreign_keys.pop(new_key, None)
                table.foreign_keys[old_key] = fk
                if old_mode is not None:
                    txn.constraint_modes.pop(new_key, None)
                    txn.constraint_modes[old_key] = old_mode

            txn.undo_log.append(undo)
        else:
            idx = table.indexes[old_key]
            if idx.constraint_kind is None:
                raise NotSupportedError(
                    f"{old_key!r} 是普通索引，不是表约束",
                    hint="普通索引请使用 CREATE INDEX / DROP INDEX 管理",
                )
            new_idx = replace(idx, name=new_key)
            table.indexes.pop(old_key)
            table.indexes[new_key] = new_idx
            old_mode = txn.constraint_modes.pop(old_key, None)
            if old_mode is not None:
                txn.constraint_modes[new_key] = old_mode

            def undo() -> None:
                table.indexes.pop(new_key, None)
                table.indexes[old_key] = idx
                if old_mode is not None:
                    txn.constraint_modes.pop(new_key, None)
                    txn.constraint_modes[old_key] = old_mode

            txn.undo_log.append(undo)

        self._persist_catalog(txn)
        return Result(
            tag="ALTER TABLE",
            notice=f"约束 {old_key} 已重命名为 {new_key}",
        )

    def _alter_add_constraint(
        self, stmt: AlterTableAddConstraint, txn: Transaction
    ) -> Result:
        table = self._catalog.get_table(stmt.table)
        constraint = stmt.constraint
        names = tuple(name.lower() for name in constraint.columns)
        for name in names:
            table.column(name)
        if constraint.kind == "CHECK":
            assert constraint.check is not None
            spec = constraint.check
            explicit = (
                constraint.name.lower()
                if constraint.name is not None
                else (spec.name.lower() if spec.name is not None else None)
            )
            name = explicit or f"{table.name}_check_{len(table.checks) + 1}"
            if explicit is None:
                while name in table.checks or name in table.indexes:
                    name += "_2"
            if name in table.checks or name in table.indexes:
                raise BinderError(
                    f"CHECK 约束名重复：{name}",
                    hint="给 CHECK 指定唯一名称，或避免与索引名冲突",
                )
            check = CheckDef(
                name=name,
                tokens=tuple(spec.tokens),
                validated=not constraint.not_valid,
            )
            fn = self._compile_check(table, check)
            if not constraint.not_valid:
                heap = HeapFile(self._bp, table, self._txns)
                for _rid, values in heap.scan(txn):
                    result = fn(EvalContext(tuple(values)))
                    if result is not None and not bool(result):
                        raise CheckViolationError(
                            f"已有行违反 CHECK 约束 {name!r}",
                            detail=f"表 {table.name} 的存量数据不满足约束条件",
                            hint="先 UPDATE 修正存量行，再添加约束",
                        )
            old_checks = dict(table.checks)
            table.checks[name] = check

            def undo_check() -> None:
                table.checks = old_checks

            txn.undo_log.append(undo_check)
            self._persist_catalog(txn)
            return Result(
                tag="ALTER TABLE",
                notice=(
                    f"已添加 CHECK 约束 {name}（NOT VALID）"
                    if constraint.not_valid
                    else f"已添加 CHECK 约束 {name}"
                ),
            )
        if constraint.kind == "FOREIGN KEY":
            if constraint.ref_table is None:
                raise BinderError("FOREIGN KEY 缺少 REFERENCES 目标")
            ref_name = constraint.ref_table.lower()
            ref_table = self._catalog.get_table(ref_name)
            if constraint.ref_columns:
                ref_columns = tuple(
                    name.lower() for name in constraint.ref_columns
                )
            else:
                primary = next(
                    (
                        idx
                        for idx in ref_table.indexes.values()
                        if idx.constraint_kind == "PRIMARY"
                    ),
                    None,
                )
                if primary is None:
                    raise BinderError(
                        f"被引用表 {ref_name!r} 没有主键，"
                        "REFERENCES 必须显式给出列"
                    )
                ref_columns = primary.columns
            if len(names) != len(ref_columns):
                raise BinderError(
                    "外键本地列数与被引用列数不一致",
                    detail=f"{names} -> {ref_columns}",
                )
            for ref_col in ref_columns:
                ref_table.column(ref_col)
            if not any(
                idx.unique and tuple(idx.columns) == ref_columns
                for idx in ref_table.indexes.values()
            ):
                raise BinderError(
                    "被引用列必须上有 UNIQUE 或 PRIMARY KEY 约束",
                    detail=f"{ref_name}({', '.join(ref_columns)})",
                )
            for local, referenced in zip(names, ref_columns):
                if table.column(local).type != ref_table.column(referenced).type:
                    raise TypeMismatchError(
                        f"外键列 {local} 与被引用列 {referenced} 类型不一致"
                    )
            explicit = (
                constraint.name.lower()
                if constraint.name is not None
                else None
            )
            fk_name = explicit or (
                f"{table.name}_" + "_".join(names) + "_fkey"
            )
            used = set(table.checks) | set(table.indexes) | set(table.foreign_keys)
            if explicit is None:
                while fk_name in used:
                    fk_name += "_2"
            if fk_name in used:
                raise BinderError(
                    f"外键约束名重复：{fk_name}",
                    hint="给 FOREIGN KEY 指定唯一名称",
                )
            fk = ForeignKeyDef(
                name=fk_name,
                columns=names,
                ref_table=ref_name,
                ref_columns=ref_columns,
                on_delete=constraint.on_delete,
                on_update=constraint.on_update,
                on_delete_columns=tuple(constraint.on_delete_columns),
                on_update_columns=tuple(constraint.on_update_columns),
                match_type=constraint.match_type,
                deferrable=constraint.deferrable,
                initially_deferred=constraint.initially_deferred,
                validated=not constraint.not_valid,
            )
            provisional = TableDef(
                name=table.name,
                columns=table.columns,
                indexes=table.indexes,
                checks=table.checks,
                foreign_keys=dict(table.foreign_keys, **{fk_name: fk}),
            )
            heap = HeapFile(self._bp, table, self._txns)
            if not constraint.not_valid:
                for _rid, values in heap.scan(txn):
                    self._check_foreign_keys(provisional, values, txn, force=True)
            old_fks = dict(table.foreign_keys)
            table.foreign_keys[fk_name] = fk

            def undo_fk() -> None:
                table.foreign_keys = old_fks

            txn.undo_log.append(undo_fk)
            self._persist_catalog(txn)
            return Result(
                tag="ALTER TABLE",
                notice=f"已添加外键约束 {fk_name}",
            )
        if constraint.kind == "UNIQUE":
            index_name = (
                constraint.name.lower()
                if constraint.name is not None
                else f"{table.name}_{'_'.join(names)}_key"
            )
            # 复用 CREATE UNIQUE INDEX 的回填逻辑：先建目录索引，再扫描堆表
            # 填入键；已有重复值会直接报 DuplicateKeyError，并随事务回滚。
            self._create_index(
                CreateIndex(
                    name=index_name,
                    table=table.name,
                    columns=list(names),
                    unique=True,
                ),
                txn,
                constraint_kind="UNIQUE",
                deferrable=constraint.deferrable,
                initially_deferred=constraint.initially_deferred,
            )
            return Result(
                tag="ALTER TABLE",
                notice=f"已添加唯一约束 {index_name}",
            )

        if constraint.kind == "PRIMARY KEY":
            if any(col.primary_key for col in table.columns):
                raise NotSupportedError(
                    "表已有主键",
                    hint="先删除旧主键，再添加新主键",
                )
            # 主键隐含 NOT NULL；已有数据里的 NULL 必须在建索引前拒绝，
            # 否则唯一索引会跳过 NULL，看起来成功却不符合主键语义。
            heap = HeapFile(self._bp, table, self._txns)
            positions = [table.column_index(name) for name in names]
            for _rid, values in heap.scan(txn):
                for pos in positions:
                    if values[pos] is None:
                        raise NotNullViolationError(
                            f"主键列 {table.columns[pos].name} 存在 NULL",
                            hint="先 UPDATE 填充 NULL，再添加主键",
                        )
            index_name = (
                constraint.name.lower()
                if constraint.name is not None
                else f"{table.name}_pkey"
            )
            self._create_index(
                CreateIndex(
                    name=index_name,
                    table=table.name,
                    columns=list(names),
                    unique=True,
                ),
                txn,
                constraint_kind="PRIMARY",
                deferrable=constraint.deferrable,
                initially_deferred=constraint.initially_deferred,
            )
            old_columns = list(table.columns)
            table.columns = [
                replace(
                    col,
                    primary_key=col.name in names,
                    nullable=False if col.name in names else col.nullable,
                )
                if col.name in names
                else col
                for col in table.columns
            ]

            def undo_columns() -> None:
                table.columns = old_columns

            txn.undo_log.append(undo_columns)
            self._persist_catalog(txn)
            return Result(
                tag="ALTER TABLE",
                notice=f"已添加主键 {index_name}",
            )

        raise NotSupportedError(
            f"不支持的表级约束：{constraint.kind}"
        )

    def _alter_alter_constraint(
        self, stmt: AlterTableAlterConstraint, txn: Transaction
    ) -> Result:
        """修改外键的 DEFERRABLE / INITIALLY 属性并立即持久化目录。"""
        table = self._catalog.get_table(stmt.table)
        name = stmt.name.lower()
        fk = table.foreign_keys.get(name)
        if fk is None:
            available = sorted(table.foreign_keys)
            raise BinderError(
                f"外键约束 {name!r} 不存在",
                hint="可用外键：" + (", ".join(available) or "（空）"),
            )
        if (
            stmt.initially_deferred is True
            and stmt.deferrable is None
            and not fk.deferrable
        ):
            raise NotSupportedError(
                f"外键 {name!r} 不是 DEFERRABLE，不能直接 INITIALLY DEFERRED",
                hint="同时声明 DEFERRABLE INITIALLY DEFERRED",
            )
        deferrable = (
            fk.deferrable if stmt.deferrable is None else stmt.deferrable
        )
        initially_deferred = (
            fk.initially_deferred
            if stmt.initially_deferred is None
            else stmt.initially_deferred
        )
        if not deferrable:
            initially_deferred = False
        if initially_deferred and not deferrable:
            raise NotSupportedError(
                f"外键 {name!r} 的 INITIALLY DEFERRED 需要 DEFERRABLE",
                hint="先声明 DEFERRABLE，再设置 INITIALLY DEFERRED",
            )
        if (
            deferrable == fk.deferrable
            and initially_deferred == fk.initially_deferred
        ):
            return Result(
                tag="ALTER TABLE",
                notice=f"外键 {name} 的延迟属性未改变",
            )

        # 目标模式是立即检查时，先把当前事务已积压的违反行补检掉；
        # 失败则不修改目录，事务可以继续修复后重试。
        if not (deferrable and initially_deferred):
            self.validate_deferred_foreign_keys(txn, only_names={name})

        old_mode = txn.constraint_modes.get(name)
        new_fk = replace(
            fk, deferrable=deferrable, initially_deferred=initially_deferred
        )
        table.foreign_keys[name] = new_fk
        txn.constraint_modes.pop(name, None)

        def undo() -> None:
            table.foreign_keys[name] = fk
            if old_mode is None:
                txn.constraint_modes.pop(name, None)
            else:
                txn.constraint_modes[name] = old_mode

        txn.undo_log.append(undo)
        self._persist_catalog(txn)
        mode = (
            "INITIALLY DEFERRED"
            if deferrable and initially_deferred
            else "INITIALLY IMMEDIATE"
            if deferrable
            else "NOT DEFERRABLE"
        )
        return Result(
            tag="ALTER TABLE",
            notice=f"已修改外键 {name} 为 {mode}",
        )

    def _alter_validate_constraint(
        self, stmt: AlterTableValidateConstraint, txn: Transaction
    ) -> Result:
        """校验 NOT VALID 外键或 CHECK 的存量行，成功后才置 validated=True。

        PostgreSQL 的 VALIDATE CONSTRAINT 只读扫描、不等待延迟队列；这里同样
        用 force=True 立即检查，扫描失败时约束保持 NOT VALID，事务可继续修复
        数据后重试。
        """
        table = self._catalog.get_table(stmt.table)
        name = stmt.name.lower()
        fk = table.foreign_keys.get(name)
        check = table.checks.get(name)
        if fk is None and check is None:
            available = sorted(table.foreign_keys) + sorted(table.checks)
            raise BinderError(
                f"约束 {name!r} 不存在",
                hint="可用约束："
                + (", ".join(available) or "（空）"),
            )

        if check is not None:
            if check.validated:
                return Result(
                    tag="ALTER TABLE",
                    notice=f"CHECK 约束 {name} 已处于校验状态",
                )
            fn = self._compile_check(table, check)
            heap = HeapFile(self._bp, table, self._txns)
            for _rid, values in heap.scan(txn):
                result = fn(EvalContext(tuple(values)))
                if result is not None and not bool(result):
                    raise CheckViolationError(
                        f"已有行违反 CHECK 约束 {name!r}",
                        detail=f"表 {table.name} 的存量数据不满足约束条件",
                        hint="先 UPDATE 修正存量行，再执行 VALIDATE CONSTRAINT",
                    )
            old_check = check
            table.checks[name] = replace(check, validated=True)

            def undo_check_validated() -> None:
                table.checks[name] = old_check

            txn.undo_log.append(undo_check_validated)
            self._persist_catalog(txn)
            return Result(
                tag="ALTER TABLE",
                notice=f"已校验 CHECK 约束 {name}",
            )

        assert fk is not None
        if fk.validated:
            return Result(
                tag="ALTER TABLE",
                notice=f"外键约束 {name} 已处于校验状态",
            )

        heap = HeapFile(self._bp, table, self._txns)
        for _rid, values in heap.scan(txn):
            self._check_foreign_keys(
                table, values, txn, force=True, only_names={name}
            )
        old_fk = fk
        table.foreign_keys[name] = replace(fk, validated=True)

        def undo_validated() -> None:
            table.foreign_keys[name] = old_fk

        txn.undo_log.append(undo_validated)
        self._persist_catalog(txn)
        return Result(
            tag="ALTER TABLE",
            notice=f"已校验外键约束 {name}",
        )

    def _alter_drop_constraint(
        self, stmt: AlterTableDropConstraint, txn: Transaction
    ) -> Result:
        table = self._catalog.get_table(stmt.table)
        name = stmt.name.lower()
        if name in table.foreign_keys:
            old_fks = dict(table.foreign_keys)
            old_mode = txn.constraint_modes.pop(name, None)
            del table.foreign_keys[name]

            def undo_fk() -> None:
                table.foreign_keys = old_fks
                if old_mode is not None:
                    txn.constraint_modes[name] = old_mode

            txn.undo_log.append(undo_fk)
            self._persist_catalog(txn)
            return Result(
                tag="ALTER TABLE",
                notice=f"已删除外键约束 {name}",
            )
        if name not in table.checks:
            index = table.indexes.get(name)
            if index is not None:
                if index.constraint_kind is None:
                    raise NotSupportedError(
                        f"{name!r} 是普通索引，不是约束",
                        hint="使用 DROP INDEX 删除普通索引",
                    )
                if index.constraint_kind not in ("PRIMARY", "UNIQUE"):
                    raise NotSupportedError(
                        f"不支持的约束索引类型：{index.constraint_kind!r}"
                    )
                dependents: list[tuple[TableDef, str]] = []
                for other in self._catalog.list_tables():
                    for fk in other.foreign_keys.values():
                        if (
                            fk.ref_table == table.name
                            and tuple(fk.ref_columns) == tuple(index.columns)
                        ):
                            dependents.append((other, fk.name))
                if dependents and not stmt.cascade:
                    raise NotSupportedError(
                        f"约束 {name!r} 仍被外键 {dependents[0][1]!r} 依赖",
                        hint="先删除引用该唯一键的外键约束，或使用 DROP CONSTRAINT ... CASCADE",
                    )
                old_fk_maps = {
                    other.name: (other, dict(other.foreign_keys))
                    for other, _fk_name in dependents
                }
                for other, fk_name in dependents:
                    del other.foreign_keys[fk_name]
                if dependents:
                    cascade_note = f"（级联删除 {len(dependents)} 个外键）"

                    def undo_dependent_fks() -> None:
                        for _table, old_map in old_fk_maps.values():
                            _table.foreign_keys = old_map

                    txn.undo_log.append(undo_dependent_fks)
                else:
                    cascade_note = ""
                old_columns = list(table.columns)
                dropped_names = {name} | {
                    fk_name for _other, fk_name in dependents
                }
                old_modes = {
                    n: txn.constraint_modes[n]
                    for n in dropped_names
                    if n in txn.constraint_modes
                }
                old_index_pages = self._tree_for(table, index).collect_pages()
                self._catalog.drop_index(txn, name)
                txn.freed_pages.update(old_index_pages)
                for n in old_modes:
                    txn.constraint_modes.pop(n, None)

                def undo_mode() -> None:
                    txn.constraint_modes.update(old_modes)

                txn.undo_log.append(undo_mode)
                if index.constraint_kind == "PRIMARY":
                    table.columns = [
                        replace(col, primary_key=False)
                        if col.name in index.columns
                        else col
                        for col in table.columns
                    ]

                    def undo_columns() -> None:
                        table.columns = old_columns

                    txn.undo_log.append(undo_columns)
                    self._catalog.mark_dirty()
                    self._persist_catalog(txn)
                    return Result(
                        tag="ALTER TABLE",
                        notice=f"已删除主键约束 {name}{cascade_note}",
                    )
                return Result(
                    tag="ALTER TABLE",
                    notice=f"已删除唯一约束 {name}{cascade_note}",
                )
            if stmt.if_exists:
                return Result(
                    tag="ALTER TABLE",
                    notice=f"约束 {name} 不存在，已跳过",
                )
            raise BinderError(
                f"约束 {name!r} 不存在",
                hint=(
                    f"可用 CHECK 约束：{', '.join(table.checks) or '无'}；"
                    f"可用外键约束：{', '.join(table.foreign_keys) or '无'}；"
                    f"可用唯一/主键索引："
                    f"{', '.join(n for n, i in table.indexes.items() if i.constraint_kind) or '无'}"
                ),
            )
        old_checks = dict(table.checks)
        old_mode = txn.constraint_modes.pop(name, None)
        del table.checks[name]

        def undo_check() -> None:
            table.checks = old_checks
            if old_mode is not None:
                txn.constraint_modes[name] = old_mode

        txn.undo_log.append(undo_check)
        self._persist_catalog(txn)
        return Result(
            tag="ALTER TABLE",
            notice=f"已删除 CHECK 约束 {name}",
        )

    def _collect_table_pages(self, table: TableDef) -> list[int]:
        """收集表堆与全部索引树可达页，供 DROP/REBUILD 提交后回收。"""
        pages = HeapFile(self._bp, table, self._txns).collect_pages()
        for idx in table.indexes.values():
            pages.extend(self._tree_for(table, idx).collect_pages())
        return pages

    def _drop_table(self, stmt: DropTable, txn: Transaction) -> Result:
        for _name in stmt.names:
            if not self._mv_internal_write and _name.lower() in self._mviews:
                raise NotSupportedError(
                    f"{_name.lower()} 是物化视图",
                    hint="使用 DROP MATERIALIZED VIEW 删除物化视图",
                )
        views = 0
        foreign_keys = 0
        removed_constraints: set[str] = set()
        for name in stmt.names:
            if not self._catalog.has_table(name):
                if stmt.if_exists:
                    continue
                raise TableNotFoundError(f"表 {name!r} 不存在")
            target = self._catalog.get_table(name)
            removed_constraints.update(target.foreign_keys)
            removed_constraints.update(target.indexes)
            # CASCADE 会删除其他表上引用该表的外键；这些约束的
            # SET CONSTRAINTS 覆盖也必须一起清掉，避免同名重建后继承旧模式。
            for other in self._catalog.list_tables():
                if other.name == target.name:
                    continue
                for fk in other.foreign_keys.values():
                    if fk.ref_table == target.name:
                        removed_constraints.add(fk.name)
            pages = self._collect_table_pages(target)
            v, f = self._catalog.drop_table(txn, name, stmt.cascade)
            txn.freed_pages.update(pages)
            views += v
            foreign_keys += f
        old_modes = {
            name: txn.constraint_modes[name]
            for name in removed_constraints
            if name in txn.constraint_modes
        }
        for name in old_modes:
            txn.constraint_modes.pop(name, None)
        if old_modes:

            def undo_modes() -> None:
                txn.constraint_modes.update(old_modes)

            txn.undo_log.append(undo_modes)
        notice = ""
        if stmt.cascade and (views or foreign_keys):
            notice = f"级联删除 {views} 个视图、{foreign_keys} 个外键"
        return Result(tag="DROP TABLE", notice=notice)

    def _create_index(
        self,
        stmt: CreateIndex,
        txn: Transaction,
        *,
        constraint_kind: Optional[str] = None,
        deferrable: bool = False,
        initially_deferred: bool = False,
    ) -> Result:
        table = self._catalog.get_table(stmt.table)
        name = stmt.name.lower()
        if name in table.indexes:
            if stmt.if_not_exists:
                return Result(
                    tag="CREATE INDEX",
                    notice=f"索引 {stmt.name.lower()} 已存在，已跳过",
                )
            raise IndexAlreadyExistsError(f"索引 {stmt.name!r} 已存在")
        for cname in stmt.columns:
            table.column(cname)

        idx = IndexDef(
            name=name,
            table=table.name,
            columns=tuple(c.lower() for c in stmt.columns),
            unique=stmt.unique,
            constraint_kind=constraint_kind,
            deferrable=deferrable,
            initially_deferred=initially_deferred,
        )
        self._catalog.create_index(txn, table.name, idx)

        # 已有数据必须回填，否则索引是空的——查询会漏行，这比报错更糟
        heap = HeapFile(self._bp, table, self._txns)
        tree = self._tree_for(table, idx)
        for rid, values in heap.scan(txn):
            key = self._key_for(table, idx, values)
            if key is None:
                continue
            if idx.unique and tree.lookup(txn, key):
                raise DuplicateKeyError(
                    f"无法创建唯一索引 {stmt.name!r}",
                    detail=f"列 {', '.join(idx.columns)} 上存在重复值",
                )
            tree.insert(txn, key, rid)
        idx.root_page = tree.root_page
        self._persist_catalog(txn)
        return Result(tag="CREATE INDEX")

    def _drop_index(self, stmt: DropIndex, txn: Transaction) -> Result:
        name = stmt.name.lower()
        table: Optional[TableDef] = None
        idx: Optional[IndexDef] = None
        for candidate in self._catalog.list_tables():
            found = candidate.indexes.get(name)
            if found is not None:
                table = candidate
                idx = found
                break
        if idx is not None and idx.constraint_kind is not None:
            raise NotSupportedError(
                f"索引 {name!r} 由表约束创建，不能直接 DROP INDEX",
                hint="使用 ALTER TABLE ... DROP CONSTRAINT 删除约束",
            )

        dependents: list[tuple[TableDef, str]] = []
        if idx is not None and idx.unique:
            assert table is not None
            for other in self._catalog.list_tables():
                for fk in other.foreign_keys.values():
                    if (
                        fk.ref_table == table.name
                        and tuple(fk.ref_columns) == tuple(idx.columns)
                    ):
                        dependents.append((other, fk.name))
            if dependents and not stmt.cascade:
                raise NotSupportedError(
                    f"索引 {name!r} 仍被外键 {dependents[0][1]!r} 依赖",
                    hint="先删除引用该唯一键的外键约束，或使用 DROP INDEX ... CASCADE",
                )

        old_fk_maps = {
            other.name: (other, dict(other.foreign_keys))
            for other, _fk_name in dependents
        }
        for other, fk_name in dependents:
            del other.foreign_keys[fk_name]
        if dependents:

            def undo_dependent_fks() -> None:
                for _table, old_map in old_fk_maps.values():
                    _table.foreign_keys = old_map

            txn.undo_log.append(undo_dependent_fks)

        old_index_pages = (
            self._tree_for(table, idx).collect_pages()
            if idx is not None
            else []
        )
        try:
            self._catalog.drop_index(txn, name)
        except Exception:
            if dependents:
                for _table, old_map in old_fk_maps.values():
                    _table.foreign_keys = old_map
            if stmt.if_exists:
                return Result(tag="DROP INDEX", notice="索引不存在，已跳过")
            raise
        txn.freed_pages.update(old_index_pages)
        dropped_names = {name} | {fk_name for _other, fk_name in dependents}
        old_modes = {
            n: txn.constraint_modes[n]
            for n in dropped_names
            if n in txn.constraint_modes
        }
        for n in old_modes:
            txn.constraint_modes.pop(n, None)

        def undo_modes() -> None:
            txn.constraint_modes.update(old_modes)

        txn.undo_log.append(undo_modes)
        notice = (
            f"已级联删除 {len(dependents)} 个外键"
            if dependents
            else ""
        )
        return Result(tag="DROP INDEX", notice=notice)

    def _snapshot_table_state(self, table, txn: Transaction):
        """登记 DML 对表/索引根页号的逆操作，并返回 DML 前的结构状态。

        堆表插入可能分配新页并修改 ``root_page``/``last_page``，索引插入可能
        更换 B+ 树根页；这些字段在 Catalog 对象上原地变化，如果事务回滚只
        撤销页内容而不撤销这些指针，内存目录就会指向已经恢复成空页的页。

        返回值 ``(root_page, last_page, row_count_hint, {索引: 根页})``
        供 :meth:`_persist_if_structure_changed` 判断本次 DML 是否真的改了
        结构，从而决定要不要把目录落盘。
        """
        state = (
            table.root_page,
            table.last_page,
            table.row_count_hint,
            {name: idx.root_page for name, idx in table.indexes.items()},
        )

        def undo() -> None:
            table.root_page = state[0]
            table.last_page = state[1]
            table.row_count_hint = state[2]
            for name, root_page in state[3].items():
                idx = table.indexes.get(name)
                if idx is not None:
                    idx.root_page = root_page

        if not (
            self._concurrent_dml
            and not self._schema_statement
            and not txn.physical_savepoint
        ):
            # 并发 DML 走逻辑回滚：页内容不回滚，根页指针也不能退回旧值，
            # 否则会覆盖别的事务刚建好的新根。DDL / 保存点事务仍然要恢复。
            txn.undo_log.append(undo)
        return state

    def _catalog_structure_pages(self) -> set[int]:
        """目录结构性字段引用的页号：表根 / 链尾 / 每个索引的根。"""
        pages: set[int] = set()
        for table in self._catalog.tables.values():
            for pid in (table.root_page, table.last_page):
                if pid not in (0, INVALID_PAGE_ID):
                    pages.add(int(pid))
            for idx in table.indexes.values():
                if idx.root_page not in (0, INVALID_PAGE_ID):
                    pages.add(int(idx.root_page))
        return pages

    def _catalog_structure_fingerprint(self) -> tuple:
        """整个目录的**结构性字段**指纹（不含 row_count_hint 等统计 hint）。

        用整目录而不是单表：级联操作（``ON UPDATE CASCADE`` / ``SET NULL``）
        会改子表，子表也可能分配新页。目录的 ``persist`` 本来就是全量保存，
        指纹对上"全量"才是同一个粒度。
        """
        return tuple(
            (
                name,
                table.root_page,
                table.last_page,
                tuple(
                    (iname, idx.root_page)
                    for iname, idx in table.indexes.items()
                ),
            )
            for name, table in sorted(self._catalog.tables.items())
        )

    def _persist_if_structure_changed(self, before, txn: Transaction) -> None:
        """DML 只在**结构**变化时持久化目录（写并发第 1 步的落地）。

        目录里的 ``row_count_hint`` 是统计 hint：DML 更新它在内存里供
        planner 用，但不逐笔落盘——重启后回退到上次结构性写入时的值，
        查询结果不变，代价只是优化器的行数估计暂时偏保守。

        ``root_page`` / ``last_page`` / 索引 ``root_page`` 是结构性的：
        ``HeapFile._append_page`` 用 ``last_page`` 把新页链到链尾，崩
        溃恢复后如果 ``last_page`` 是旧值，下一次分配会把新页链到旧的
        链尾上，覆盖它已有的 ``next`` 指针。所以这些字段一变就必须
        ``persist``。目录的整链保存（一条新页链 + 每页全页 WAL 镜像）
        因此从"每行一次"降到"每分配一页一次"。
        """
        if self._catalog_structure_fingerprint() != before:
            self._persist_catalog(txn)
            # 目录一旦落盘说“表根是页 2、索引根是页 3”，这几页就必须在
            # COMMIT 返回前真正写出：否则掉电后目录还在、页却是 FREE，
            # 打开库直接撞“页 N 不是目录页”。WAL redo 不保证能补——checkpoint
            # 可能已经把记录截掉了。
            txn.structure_pages.update(self._catalog_structure_pages())

    def _autostats_touch(self, table: TableDef, affected: int) -> None:
        """自动统计的脏账 + 触发检查（D 子系统的触发层）。

        PG 的 autostat 在自动提交写完 N 行后顺手 ANALYZE。LumenDB 的代价估算
        依赖 ANALYZE 采到的 n_distinct，没有统计时只能靠行数 hint——表从 10 行
        长到 10 万行后，估算会一直错到底。触发条件取"改动行数 ≥ max(50, 10% ×
        上次统计行数)"，与 PG 的 autostat 阈值同形状。

        只在自动提交的单语句事务里触发：显式事务的统计等事务外的下一条语句做，
        避免事务内 ANALYZE 改变语句执行语义。返回的 Result 直接丢弃——自动触发
        不该往客户端吐 notice。
        """
        table.rows_modified_since_analyze += affected
        if not self._txn.statement_scoped:
            return
        base = table.stats_rows
        if base < 0:
            return  # 从未分析过：首次 ANALYZE 由用户显式触发
        threshold = max(50, int(base * 0.10))
        if table.rows_modified_since_analyze < threshold:
            return
        # 零成本 NDV（arXiv:2603.24606）：写入路径虚拟分段元数据覆盖全表
        # 且无 UPDATE/DELETE/upsert 破坏时，只刷 n_distinct/null_frac，
        # 不做堆扫描；否则回退全量 ANALYZE。
        if self._ndv_refresh_stats(table):
            return
        # 只重扫跨过阈值的那张表；全库 ANALYZE 是运维动作，不该被自动触发
        # 顺带做掉。
        self._analyze(Analyze(table.name), txn=self._txn)
        table.rows_modified_since_analyze = 0

    def _autovacuum_touch(self, table: TableDef, dead: int) -> None:
        """自动回收的脏账（E 子系统的记账层）。

        UPDATE 每改写一行留一版旧记录，DELETE 每删一行留一版待回收记录，
        两者都只在 VACUUM 时才真正回收。这里只记账不触发：VACUUM 要求表上
        没有别的活跃事务，触发点必须放在 ``Database.commit_transaction``
        之后（此时本事务刚提交完），见 ``Database._maybe_autovacuum``。
        """
        if dead <= 0:
            return
        table.rows_deleted_since_vacuum += dead

    def _analyze(self, stmt: Analyze, txn: Transaction) -> Result:
        """扫描表并记录列级统计；统计是优化器输入，不改变查询结果。"""
        tables = (
            [self._catalog.get_table(stmt.table)]
            if stmt.table
            else self._catalog.list_tables()
        )
        if stmt.sample is not None and stmt.sample < 1:
            raise BinderError(
                "ANALYZE SAMPLE 必须大于 0",
                hint="SAMPLE 行数上限至少为 1；不要抽样时省略 SAMPLE",
            )
        total_rows = 0
        analyzed_columns = 0
        sampled_rows = 0
        for table in tables:
            heap = HeapFile(self._bp, table, self._txns)
            if stmt.sample is None:
                rows = [values for _rid, values in heap.scan(txn)]
                exact_rows = len(rows)
            else:
                rows = []
                exact_rows = 0
                rng = random.Random(f"analyze:{table.name}:{stmt.sample}")
                for _rid, values in heap.scan(txn):
                    exact_rows += 1
                    if len(rows) < stmt.sample:
                        rows.append(values)
                    else:
                        slot = rng.randrange(exact_rows)
                        if slot < stmt.sample:
                            rows[slot] = values
                sampled_rows += len(rows)
            total_rows += exact_rows
            table.row_count_hint = exact_rows
            table.stats_rows = exact_rows
            table.stats_sample_rows = len(rows) if stmt.sample is not None else 0
            # 显式 ANALYZE 与自动触发共用这一处清零：账不清零会每句都重扫。
            table.rows_modified_since_analyze = 0
            # 索引使用统计同窗口清零：ANALYZE 之后重新数 idx_scan
            self._index_usage.pop(table.name.lower(), None)
            self._index_writes.pop(table.name.lower(), None)
            table.column_stats = {}
            for index, column in enumerate(table.columns):
                nulls = 0
                counts: dict[object, int] = {}
                # 样本里只出现一次的值。抽样外推要用它算 f1，见
                # _estimate_distinct_count 的公式。
                singletons = set()
                for values in rows:
                    value = values[index]
                    if value is None:
                        nulls += 1
                        continue
                    try:
                        seen = value in counts
                    except TypeError:
                        value = repr(value)
                        seen = value in counts
                    if seen:
                        singletons.discard(value)
                        counts[value] += 1
                    else:
                        counts[value] = 1
                        singletons.add(value)
                null_frac = (nulls / len(rows)) if rows else 0.0
                n_distinct = _estimate_distinct_count(
                    observed=len(counts),
                    singletons=len(singletons),
                    sampled=len(rows) - nulls,
                    total=max(0, int(round(exact_rows * (1.0 - null_frac)))),
                )
                if stmt.sample is not None:
                    # 全量 ANALYZE 是精确真值，不校正；抽样估计乘反馈因子
                    factor = self._catalog.feedback.ndv_factor(
                        table.name, column.name
                    )
                    cap = max(1, int(round(exact_rows * (1.0 - null_frac))))
                    n_distinct = max(
                        1,
                        min(int(round(n_distinct * factor)), cap),
                    )
                stats = ColumnStats(
                    n_distinct=n_distinct,
                    null_frac=null_frac,
                )
                # 全量 ANALYZE 才能得到精确 ℓ−∞（最小键频次）；抽样时
                # 未知，保守置 0，让下游跳过依赖它的下界。
                if stmt.sample is None and counts:
                    stats.min_freq = min(counts.values())
                    stats.degree_prefix = sorted(counts.values())[:256]
                    # PartBound 共享分区：按 h(x)=x%8 分桶，桶定义只依赖
                    # 键值，因此跨表一致；非整数键不生成摘要。
                    groups = [[0, 0, 0] for _ in range(8)]
                    integral = True
                    for key, count in counts.items():
                        if isinstance(key, bool) or not isinstance(key, (int, float)):
                            integral = False
                            break
                        try:
                            ki = int(key)
                            if float(key) != ki:
                                integral = False
                                break
                        except (TypeError, ValueError, OverflowError):
                            integral = False
                            break
                        g = groups[ki % 8]
                        g[0] += count
                        g[1] += count * count
                        g[2] = max(g[2], count)
                    if integral:
                        stats.part_groups = groups
                if column.type.is_numeric and n_distinct >= 1:
                    numbers = [
                        float(values[index])
                        for values in rows
                        if values[index] is not None
                    ]
                    minimum, maximum = min(numbers), max(numbers)
                    stats.min_value = minimum
                    stats.max_value = maximum
                    if maximum > minimum:
                        buckets = 16
                        width = (maximum - minimum) / buckets
                        counts = [0] * buckets
                        bucket_values: list[list[float]] = [[] for _ in range(buckets)]
                        for number in numbers:
                            slot = min(
                                buckets - 1,
                                int((number - minimum) / width),
                            )
                            counts[slot] += 1
                            bucket_values[slot].append(number)
                        stats.histogram = [
                            (
                                minimum + width * slot,
                                minimum + width * (slot + 1),
                                counts[slot],
                            )
                            for slot in range(buckets)
                        ]
                        # TKHist 式桶内四分位：全量/抽样 ANALYZE 都用已收集的
                        # 真实值定等频子区间，放宽桶内均匀分布假设（零额外 IO）。
                        stats.bucket_quantiles = []
                        for slot in range(buckets):
                            vals = sorted(bucket_values[slot])
                            lo_b = minimum + width * slot
                            hi_b = minimum + width * (slot + 1)
                            if not vals:
                                stats.bucket_quantiles.append((lo_b, lo_b, lo_b))
                                continue
                            qs = tuple(
                                min(
                                    max(vals[min(len(vals) - 1, int(frac * len(vals)))], lo_b),
                                    hi_b,
                                )
                                for frac in (0.25, 0.5, 0.75)
                            )
                            stats.bucket_quantiles.append(qs)
                elif column.type.is_string and n_distinct > 1:
                    # 字符串没有“等宽”概念；用排序后的等频分桶。桶边界取每桶
                    # 首尾实际值，桶内计数相同，范围估算按整桶命中。
                    strings = sorted(
                        values[index]
                        for values in rows
                        if values[index] is not None
                    )
                    stats.min_value = strings[0]
                    stats.max_value = strings[-1]
                    if strings[-1] > strings[0]:
                        buckets = min(16, len(strings))
                        stats.histogram = []
                        for slot in range(buckets):
                            start = slot * len(strings) // buckets
                            end = (slot + 1) * len(strings) // buckets
                            if end <= start:
                                continue
                            stats.histogram.append(
                                (strings[start], strings[end - 1], end - start)
                            )
                table.column_stats[column.name] = stats
                analyzed_columns += 1
            table.pair_ndv = self._collect_pair_ndv(table, rows) if stmt.sample is None else {}
        self._persist_catalog(txn)
        return Result(
            affected=total_rows,
            tag=f"ANALYZE {len(tables)} table(s), {analyzed_columns} column(s)",
            notice=(
                f"已分析 {len(tables)} 张表、{analyzed_columns} 列，"
                f"可见行 {total_rows}；"
                + (
                    f"抽样 {sampled_rows} 行，统计为近似值；"
                    if stmt.sample is not None
                    else ""
                )
                # 把关键数字直接回显：否则用户只能靠 EXPLAIN 的估算反推
                # 统计到底采到了什么（`n_distinct=0` 表示该列全是 NULL）
                + (
                    "采集：" + "；".join(
                        f"{table.name}.{name} n_distinct={stats.n_distinct}"
                        f" null={stats.null_frac:.0%}"
                        for table in tables
                        for name, stats in list(table.column_stats.items())[:6]
                    ) + "；"
                    if any(table.column_stats for table in tables)
                    else ""
                )
                + "统计只影响估算，不改变结果"
            ),
        )

    def _collect_pair_ndv(self, table: TableDef, rows: list[list]) -> dict[str, int]:
        """全量 ANALYZE 时采集 workload 热列对的联合 NDV（Metis 式多维统计）。

        列对来自真实 workload 中同一 Scan 的等值共现（``_workload_pairs``），
        复合索引列作补充；有界 top-4，避免目录膨胀。联合 NDV 让相关列上的
        等值合取不再被独立性假设低估（如 ``a = b`` 时 ndv(a,b)=ndv(a)）。
        抽样 ANALYZE 不采：样本 singletons 外推到二维不可靠，宁可留空。
        """
        name_by_lower = {c.name.lower(): c.name for c in table.columns}
        candidates: list[tuple[int, tuple[str, str]]] = []
        for pair, count in self._workload_pairs.get(table.name.lower(), {}).items():
            if len(pair) == 2 and all(c in name_by_lower for c in pair):
                candidates.append((-count, pair))
        for idx in table.indexes.values():
            if len(idx.columns) >= 2:
                pair = tuple(sorted(c.lower() for c in idx.columns[:2]))
                if all(c in name_by_lower for c in pair):
                    candidates.append((0, pair))
        result: dict[str, int] = {}
        for _neg, pair in sorted(candidates, key=lambda item: (item[0], item[1]))[:4]:
            left, right = (name_by_lower[c] for c in pair)
            li, ri = table.column_index(left), table.column_index(right)
            seen: set[object] = set()
            for values in rows:
                a, b = values[li], values[ri]
                if a is None or b is None:
                    continue
                try:
                    seen.add((a, b))
                except TypeError:
                    seen.add((repr(a), repr(b)))
            result[f"{left.lower()}|{right.lower()}"] = len(seen)
        return result

    def _reindex(self, stmt: Reindex, txn: Transaction) -> Result:
        """按堆表当前内容重建索引：只保留当前可见的版本，回收稀疏页。"""
        table = self._catalog.get_table(stmt.table)
        self._snapshot_table_state(table, txn)
        rebuilt, entries_total = self._rebuild_indexes(table, txn)
        self._persist_catalog(txn)
        if rebuilt == 0:
            return Result(tag="REINDEX 0 indexes", notice="该表没有索引")
        return Result(
            affected=entries_total,
            tag=f"REINDEX {rebuilt} indexes ({entries_total} entries)",
        )

    def _rebuild_indexes(self, table, txn: Transaction) -> tuple[int, int]:
        """从堆表当前可见行重建该表的所有索引，返回 (索引数, 条目数)。"""
        heap = HeapFile(self._bp, table, self._txns)
        snapshot = list(heap.scan(txn))
        rebuilt = 0
        entries_total = 0
        for idx in table.indexes.values():
            entries: list[tuple[list, tuple[int, int]]] = []
            seen: Optional[set[tuple]] = set() if idx.unique else None
            for rid, values in snapshot:
                key = self._key_for(table, idx, values)
                if key is None:
                    continue
                if seen is not None:
                    # 树级唯一检查已关掉（索引项延迟回收后它分不清陈旧键），
                    # 这里从"当前可见行"重建，重复就是真冲突（ALTER TYPE
                    # 把 '1'/'01' 都转成 1 的用例靠这一句报错）。
                    normalized = tuple(key)
                    if normalized in seen:
                        raise self._duplicate_key_error(idx)
                    seen.add(normalized)
                entries.append((key, rid))
            tree = self._tree_for(table, idx)
            old_pages = tree.collect_pages()
            tree.rebuild(txn, entries)
            idx.root_page = tree.root_page
            # rebuild 先丢根再重新插入，旧树页不会再被目录或叶子链引用；
            # 提交后交给空闲页表复用。事务回滚时 freed_pages 直接丢弃，
            # 旧根仍由 WAL undo 指回原页。
            txn.freed_pages.update(old_pages)
            rebuilt += 1
            entries_total += len(entries)
        return rebuilt, entries_total

    def _cluster(self, stmt: Cluster, txn: Transaction) -> Result:
        """CLUSTER table (cols)：按列序重排整表，最大化页级 zone map 剪枝。

        物理路径与 VACUUM FULL 相同（可见行搬进空闲表低页的新链、索引整体
        重建、中间空洞吃回），只是写入顺序按排序键。PG 语义对齐：不能在
        事务块里执行（页链整体切换无法按语句回滚）。
        """
        if not txn.statement_scoped:
            # 显式事务块（BEGIN 之后）里执行 CLUSTER：页链切换无法按语句
            # 回滚，只能整事务回滚——PG 同样拒绝。
            raise NotSupportedError(
                "CLUSTER 不能在事务块里执行",
                detail="页链整体切换 + 索引重建无法按语句回滚",
                hint="COMMIT/ROLLBACK 之后单独执行 CLUSTER",
            )
        table = self._catalog.get_table(stmt.table)
        if not stmt.columns:
            raise NotSupportedError(
                "CLUSTER 需要列名列表",
                detail=f"表 {table.name} 的 CLUSTER 未指定排序列",
                hint="如 CLUSTER t (a, b)",
            )
        columns = [c.name.lower() for c in table.columns]
        key_columns = []
        for name in stmt.columns:
            if name not in columns:
                raise BinderError(
                    f"表 {table.name} 没有列 {name}",
                    hint=f"现有列：{', '.join(columns)}",
                )
            col = next(c for c in table.columns if c.name.lower() == name)
            if not (col.type.kind.is_numeric or col.type.kind.is_string):
                raise NotSupportedError(
                    f"CLUSTER 的排序列 {name} 必须是数值或字符串类型",
                    detail=f"{col.type.name} 的排序键无法安全比较",
                    hint="日期等其它类型暂不支持作为 CLUSTER 排序列",
                )
            key_columns.append(name)
        before = self._catalog_structure_fingerprint()
        self._snapshot_table_state(table, txn)
        heap = HeapFile(self._bp, table, self._txns)
        # CLUSTER 的产物就是聚集页：把页级指纹按新链重建（zone map 收窄到
        # 接近单值，共现/null-free 同步），否则刚排好的表要等下一次写入才有
        # 剪枝收益。列段（NDV 估计）与值集合无关，旧段继续有效。
        comparable = [
            c.name.lower()
            for c in table.columns
            if c.type.kind.is_numeric or c.type.kind.is_string
        ]
        fp = PageFingerprints(max_pages=FINGERPRINT_MAX_PAGES)
        if 0 < len(comparable) <= 6:
            fp.track_pairs(
                [
                    (a, b)
                    for i, a in enumerate(comparable)
                    for b in comparable[i + 1 :]
                ]
            )
        # shadow 必须是独立 TableDef（与 VACUUM FULL / ALTER TYPE 同源）：
        # 共享 TableDef 时 _append_page 会把新页续到旧链尾，链逻辑直接坏掉。
        shadow = TableDef(name=table.name, columns=table.columns)
        kept, dead, old_pages = heap.cluster_rebuild(
            txn, shadow, tuple(key_columns), fp=fp
        )
        table.root_page = shadow.root_page
        table.last_page = shadow.last_page
        table.row_count_hint = kept
        txn.freed_pages.update(old_pages)
        entry = self._ndv_stats.get(table.name.lower())
        if entry is not None and "columns" in entry:
            # 列段（NDV 估计）与值集合无关，旧段继续有效；只换页级指纹。
            entry["valid"] = True
            entry["fp"] = fp
        rebuilt, _entries = self._rebuild_indexes(table, txn)
        # 页级指纹已在重排时按新链重建（见上）；VACUUM FULL 的"整体失效"
        # 契约不适用于 CLUSTER——它的产物本身就是新指纹。反馈模型同步清空
        # （数据分布整体重写，旧观测作废）。
        self._feedback_invalidate(table.name)
        self._persist_if_structure_changed(before, txn)
        return Result(
            affected=kept,
            tag=(
                f"CLUSTER {table.name} on ({', '.join(key_columns)}): "
                f"{kept} rows, {rebuilt} indexes rebuilt"
            ),
        )

    def _vacuum(self, stmt: Vacuum, txn: Transaction) -> Result:
        """回收死版本。堆页重排会改变 RID，所以随后必须重建索引。

        并发模式下如果还有空闲的活跃事务，走保 RID 的 ``vacuum_online``：
        只回收对所有活跃快照都不可见的版本，槽位与索引项保持不变。
        """
        if stmt.shrink and not txn.statement_scoped:
            raise NotSupportedError(
                "VACUUM ... SHRINK 只能在自动提交下执行",
                detail="截尾要先把目录链搬到低页并重载目录，提交前的页链还不能动",
                hint="先 COMMIT，再单独执行 VACUUM ... SHRINK",
            )
        # ``RETAIN TIME`` 先解析成 LSN，后面和 ``RETAIN LSN`` 走完全同一条路径。
        retain = stmt.retain_lsn
        if stmt.retain_time is not None:
            if self._commit_clock is None:
                raise NotSupportedError(
                    "当前执行器没有接入提交账本，无法按时间保留",
                    detail="VACUUM RETAIN TIME 需要提交账本里的提交时刻",
                    hint="改用 VACUUM RETAIN LSN n，或用 Database 打开的连接执行",
                )
            retain = int(self._commit_clock(stmt.retain_time))
        # ``RETAIN INTERVAL '<时长>'`` 与库级自动保留共用同一套区间判据：
        # 截止点 = 现在 - 时长，按“区间保留”处理（点保留会漏掉窗口内插入
        # 又删除的行）。
        retention_us = self._history_retention_us
        retain_range = bool(getattr(stmt, "retain_interval", None))
        if stmt.retain_interval is not None:
            if stmt.full:
                raise NotSupportedError(
                    "VACUUM FULL 不能与 RETAIN INTERVAL 同时使用",
                    detail="FULL 会把每行重排成只剩根元组，保留窗口随之作废",
                    hint="要保住最近一段历史就省略 FULL",
                )
            if self._commit_stamp_clock is None:
                raise NotSupportedError(
                    "当前执行器没有接入提交账本，无法按区间保留",
                    detail="RETAIN INTERVAL 需要把“现在 - 时长”映射成提交 LSN",
                    hint="改用 VACUUM RETAIN LSN n 或 RETAIN TIME '<时间>'",
                )
            retention_us = int(stmt.retain_interval) * 1_000_000
        # ``VACUUM FULL`` 是显式的“重排成只剩根元组”，它自己就会丢掉所有旧
        # 版本；自动保留策略在这里让位，不把 FULL 变成一条永远失败的语句。
        if (
            not stmt.full
            and retain is None
            and retention_us > 0
            and self._history is not None
            and self._commit_stamp_clock is not None
        ):
            # 自动保留：下界停在“现在 - 保留时长”对应的提交点，而不是推进到
            # 最新。账本覆盖不到那么早、或算出的点早于当前下界时，退化成
            # “不动下界”（等价于 retain=floor），保留策略只是尽力，不让
            # VACUUM 因此失败。
            cutoff = time.time_ns() // 1000 - retention_us
            floor_lsn = self._history.floor_lsn
            try:
                auto = int(self._commit_stamp_clock(cutoff))
            except BinderError:
                # 截止点比账本里最老的提交还早：说明账本里所有提交都落在
                # 保留期内，一条都不该回收 → 下界原地不动。
                auto = floor_lsn
            commits = dict(self._txns.commit_log())
            latest = max(commits.values()) if commits else 0
            if auto is not None and commits and floor_lsn <= latest:
                if auto < floor_lsn:
                    auto = floor_lsn
                # 截止点落在最近提交之后 = 窗口内没有需要额外保留的版本，
                # 走原来的“推进到最新”路径，避免白跑一遍保 RID 回收。
                if auto < latest:
                    retain = auto
                    retain_range = True
        if stmt.full and retain is not None:
            raise NotSupportedError(
                "VACUUM FULL 不能与 RETAIN 同时使用",
                detail="FULL 会把每行重排成只剩一条根元组，RETAIN 要求保留目标点仍可见的旧版本",
                hint="要保住历史目标点就省略 FULL；要重排表就别带 RETAIN",
            )
        if txn.capture_row_undo and txn.savepoints:
            raise NotSupportedError(
                "逻辑保存点事务内不能执行 VACUUM",
                detail="VACUUM 会物理回收行 undo 仍依赖的旧版本，逻辑回滚无法还原",
                hint="先 COMMIT 或 ROLLBACK 整个事务；需要事务内 VACUUM 时改用 --physical-savepoints",
            )
        if self._bp.logical_abort and not txn.statement_scoped:
            # 并发写模式的整事务回滚也走逻辑路径：堆页/B+ 树页不记物理原像。
            # VACUUM 一旦重排页链、回收死版本，ROLLBACK 无法把旧版本变回来。
            # 自动提交的 VACUUM 没有外层 ROLLBACK，仍然允许（在线/离线路径都走）。
            raise NotSupportedError(
                "并发写模式下显式事务内不能执行 VACUUM",
                detail="VACUUM 会物理回收行 undo 仍依赖的旧版本，逻辑回滚无法还原",
                hint="先 COMMIT 或 ROLLBACK 整个事务，再单独执行 VACUUM；"
                "需要事务内 VACUUM 时改用默认串行模式",
            )
        window = getattr(stmt, "pages", None)
        if window is not None:
            # 按页增量回收只对单表有意义（游标是每表一份），而且它放弃
            # "复位页 + 重建索引"那一档，与 FULL / SHRINK / RETAIN 的语义
            # 两两冲突：FULL 要整表重排，SHRINK 要尾部页真的空出来，
            # RETAIN 要按目标点判可见性——这里一律拒绝而不是悄悄忽略。
            if not stmt.table:
                raise BinderError(
                    "VACUUM ... PAGES 必须指定表名",
                    detail="增量回收的游标按表保存，没有表名就不知道从哪继续",
                    hint="写成 VACUUM <表名> PAGES 64",
                )
            if stmt.full or stmt.shrink or retain is not None:
                raise NotSupportedError(
                    "VACUUM ... PAGES 不能与 FULL / SHRINK / RETAIN 同时使用",
                    detail="增量路径只做 tombstone + compact，不重排页、不重建索引；死根索引项同步摘除、空槽可复用",
                    hint="要整表整理就单独跑一次 VACUUM FULL；要截尾就单独跑 SHRINK",
                )
        tables = (
            [self._catalog.get_table(stmt.table)]
            if stmt.table
            else self._catalog.list_tables()
        )
        if self._history is not None:
            if retain is None:
                # VACUUM 开始之后回收掉的旧版本，任何不早于这个位置的目标点都
                # 不再需要（删除/覆盖都发生在这个位置之前）。保守抬到 WAL 的
                # 下一个 LSN，避免把正好在 VACUUM 里提交的版本算进可读窗口。
                self._history.advance(self._wal.next_lsn)
        # 显式 RETAIN LSN/TIME 仍只保护那一个目标点（语义不变）；
        # retain_range 只在“现在 - 时长”的区间语义下为真。
        retain_entries: Optional[dict[int, int]] = None
        if retain is not None:
            if self._history is None:
                raise NotSupportedError(
                    "当前执行器没有接入历史读窗口",
                    hint="通过 Database 打开数据库后再使用 VACUUM RETAIN",
                )
            entries = dict(self._txns.commit_log())
            if not entries:
                raise NotSupportedError(
                    "当前 WAL 窗口还没有可用的提交点",
                    hint="先执行一条写语句并提交，再用 VACUUM RETAIN 指定保留点",
                )
            latest = max(entries.values())
            floor = self._history.floor_lsn
            if retain < floor:
                raise BinderError(
                    "VACUUM RETAIN 的目标早于可用的历史窗口",
                    detail=f"目标 LSN={retain}，历史下界 LSN={floor}",
                    hint="用 SHOW HISTORY WINDOW 查看下界，换一个不早于下界的目标点",
                )
            if retain > latest:
                raise BinderError(
                    "VACUUM RETAIN 的目标晚于最近一次提交",
                    detail=f"目标 LSN={retain}，最近提交 LSN={latest}",
                    hint="先提交事务，或选择更早的 LSN",
                )
            # 物理回收前先把结构下界持久化到 retain；VACUUM 会保留该目标点
            # 仍可见的版本。先推进后回收，崩溃也不会让下界落后于已删数据。
            self._history.advance(retain)
            retain_entries = entries
        active_others = [
            t for t in self._txns.active_transactions() if t.xid != txn.xid
        ]
        # 只对“没有持有 DDL 目录锁/物理 undo”的空闲事务走在线模式；
        # DDL 的 abort 会按页面原像回滚，和在线回收整页写日志不能交错。
        # RETAIN 必须走保 RID 的在线路径：离线 vacuum 会把表重排成每行只剩
        # 当前根元组，历史目标点需要的旧版本会被直接丢掉。
        #
        # 注意下面的分支顺序：``window``（PAGES 增量）必须排在 ``online``
        # 之前。显式指定了 PAGES 就是调用方点名要走增量，增量本身又能与
        # 别人的快照共存；若让 online 先命中，并发模式下 PAGES 会被静默
        # 吞掉（曾经如此：测试里游标永远停在 INVALID_PAGE_ID）。
        online = retain is not None or (
            self._concurrent_dml
            and bool(active_others)
            and all(not t.catalog_hold and not t.undo_log for t in active_others)
        )
        before = self._catalog_structure_fingerprint()
        kept = dead = pages = 0
        online_tables = 0
        rebuild_tables = 0
        relocated_tables = 0
        for table in tables:
            self._snapshot_table_state(table, txn)
            heap = HeapFile(self._bp, table, self._txns)
            if stmt.full:
                k, d, p, moved = self._vacuum_full_table(table, heap, txn)
                rebuild_tables += 1
                relocated_tables += int(moved)
                # FULL 会把每行重排到新页：旧的页级 zone map / LIKE 指纹
                # 描述的页内容已经不存在，不失效就会过剪（错结果）。
                self._ndv_invalidate(table.name)
            elif window is not None:
                # 增量路径：只收这一窗页的死版本，不重排、不重建索引。
                # 第三项是从链上续下去的位置；走到链尾就绕回根页。
                visited_total = 0
                reclaimed_total = 0
                start = table.vacuum_cursor_page
                # 从链头起步时"走到链尾"就是整表扫完，不必再绕一圈；
                # 从链中间起步（上一窗停在这里）则链头那段还没扫过。
                wrapped = start == INVALID_PAGE_ID
                while visited_total < window:
                    visited, reclaimed, follow = heap.vacuum_pages(
                        txn,
                        active_others,
                        max_pages=window - visited_total,
                        start_page=start,
                    )
                    visited_total += visited
                    reclaimed_total += reclaimed
                    if visited == 0:
                        # 空表/链断了：这一轮没有可扫的页。
                        table.vacuum_cursor_page = INVALID_PAGE_ID
                        break
                    if follow == INVALID_PAGE_ID:
                        if not wrapped and visited_total < window:
                            # 这一窗是从链中间起步的，链头那一段还没轮到。
                            # 窗口还有余量就绕回根页接着扫——否则那批死行
                            # 要等下一整窗才被看见，`VACUUM t PAGES 64` 在
                            # 3 页的表上收不干净，很反直觉。
                            wrapped = True
                            start = INVALID_PAGE_ID
                            table.vacuum_cursor_page = INVALID_PAGE_ID
                            continue
                        # 整条链都扫完了：下一窗回到根页重新开始。
                        table.vacuum_cursor_page = INVALID_PAGE_ID
                        break
                    start = follow
                    table.vacuum_cursor_page = follow
                # 增量回收不数存活行、不重写整页，kept / pages 都记 0。
                k, d, p = 0, reclaimed_total, 0
            elif online:
                k, d, p = heap.vacuum_online(
                    txn,
                    active_others,
                    max_versions=self._vacuum_online_max_versions,
                    retain_lsn=retain or 0,
                    commit_lsns=retain_entries,
                    keep_versions_after_lsn=retain if retain_range else 0,
                )
                online_tables += 1
            else:
                k, d, p = heap.vacuum(txn)
                self._rebuild_indexes(table, txn)
                # 离线 VACUUM 会重排堆页（改变 RID）：live 行会跨页移动，
                # 已封页的 zone map/指纹随之过期。增量与在线路径不搬 live
                # 行，zone 保持有效，不在这里误杀。
                self._ndv_invalidate(table.name)
            kept += k
            dead += d
            pages += p
            # 这张表的死行已经回收掉，脏账清零；自动回收的阈值从零重新累计。
            # 账是内存提示值，即便这条 VACUUM 在显式事务里回滚，最多是让
            # 自动回收晚一点触发，不会丢数据。
            # 增量路径例外：它一次只收一间页，表里可能还有成片的死行没轮
            # 到，所以按实际收掉的版本数扣减，而不是清零（清零会让自动回收
            # 误以为这张表干净了，尾部那批死行再也等不到下一轮）。
            if window is None:
                table.rows_deleted_since_vacuum = 0
            else:
                table.rows_deleted_since_vacuum = max(
                    0, table.rows_deleted_since_vacuum - d
                )
        # 在线 VACUUM 可能只清死版本/索引陈旧项，不动 root_page/last_page/
        # 索引根；这时不必每次重写整份目录（否则每次 VACUUM 都会新建一条
        # 目录页链，文件随维护次数增长）。离线 VACUUM 会换 RID 和根页，
        # 指纹变化后仍会落盘。
        self._persist_if_structure_changed(before, txn)
        suffix = ", online" if online_tables else ""
        if window is not None:
            suffix += f", incremental {window} pages"
        if retain is not None:
            suffix += f", retain LSN {retain}"
        if relocated_tables:
            suffix += ", rebuilt into low pages"
        elif rebuild_tables:
            suffix += ", packed in place"
        if window is not None:
            # 增量路径不重排页、不数存活行，套用整表回收的说法会写出
            # "0 rows kept, 0 pages rewritten"这种误导性回执。
            return Result(
                affected=dead,
                tag=(
                    f"VACUUM {len(tables)} tables incremental "
                    f"({dead} versions reclaimed in a {window}-page window"
                    f"{suffix})"
                ),
            )
        return Result(
            affected=dead,
            tag=(
                f"VACUUM{' FULL' if rebuild_tables else ''} {len(tables)} tables "
                f"({kept} rows kept, {dead} versions reclaimed, "
                f"{pages} pages {'relocated' if relocated_tables else 'rewritten'}"
                f"{suffix})"
            ),
        )

    def _vacuum_catalog(self, stmt: VacuumCatalog, txn: Transaction) -> Result:
        """``VACUUM CATALOG``：不等下一次 DDL，立刻按页预算裁剪版本历史。

        裁剪会重写当前版本链头（水位字段）并释放整条旧链，回滚要按页原像
        还原，所以和 ``VACUUM ... SHRINK`` 一样只在自动提交下允许。
        """
        if not txn.statement_scoped:
            raise NotSupportedError(
                "VACUUM CATALOG 只能在自动提交下执行",
                detail="裁剪会重写当前版本链头并回收旧链，提交前的页链还不能动",
                hint="先 COMMIT，再单独执行 VACUUM CATALOG",
            )
        try:
            report = self._catalog.trim_history(txn, stmt.pages)
        except ValueError as exc:
            raise NotSupportedError(
                str(exc),
                detail="没有页预算就不知道该把窗口收到多小",
                hint="配置 --catalog-history-bytes，或用 VACUUM CATALOG TO <页数>",
            ) from exc
        budget = report["budget"]
        if report["freed"] == 0:
            tag = (
                f"VACUUM CATALOG {report['kept']} versions kept "
                f"(already within {budget} pages)"
            )
        else:
            tag = (
                f"VACUUM CATALOG {report['kept']} versions kept, "
                f"{report['freed']} pages reclaimed, "
                f"floor version {report['floor']}, budget {budget} pages"
            )
            if stmt.shrink:
                # 截尾在提交后由 Database 做（checkpoint + 搬目录链），
                # 这里只在标签里标一下，便于确认这次带没带 SHRINK。
                tag += ", shrink"
        return Result(
            affected=report["freed"],
            tag=tag,
            rows=[(report["kept"], report["freed"], report["floor"], budget)],
            columns=["versions_kept", "pages_reclaimed", "floor_version", "budget_pages"],
        )

    def _vacuum_full_table(
        self, table, heap: HeapFile, txn: Transaction
    ) -> tuple[int, int, int, bool]:
        """``VACUUM FULL`` 的单表实现：搬到空闲表低页组成的新堆链，再整体重建索引。

        与 ``ALTER TABLE ... TYPE`` 的 shadow heap 同源：可见行写进一棵临时
        ``TableDef`` 的新链，完成后一次性切换目录里的 ``root_page`` /
        ``last_page``，旧链登记 ``txn.freed_pages`` 等提交后复用。区别是这里
        不改列类型，只换页号，所以不需要重编码，也不需要 ``schema_version``
        换代——``root_page`` 是结构性字段而不是形状字段，TRUNCATE/REINDEX
        同样不新增目录版本。

        **只在低位空闲页足够时才搬**：``new_page`` 取全局最小空闲页，而旧链
        要到提交后才进空闲表，所以对一张已经躺在低页的表再做一次 FULL，会把
        它顶到高位（实测连续两次 FULL 让文件从 82 页回到 153 页）。因此先数
        ``pid < 链首页`` 的空闲页，不够就地退化成普通 ``VACUUM``（原地重排、
        摘空尾页），不搬。

        调用方已经做过 ``_snapshot_table_state``：回滚会把根指针指回旧链，
        ``freed_pages`` 随事务丢弃，旧页仍在。
        """
        chain = heap.collect_pages()
        free_ids = self._bp.free_page_ids()
        if chain:
            lower = sum(1 for pid in free_ids if pid < min(chain))
            needed = min(len(chain), heap.estimate_packed_pages(txn))
            if lower < needed:
                kept, dead, _pages = heap.vacuum(txn)
                self._rebuild_indexes(table, txn)
                return kept, dead, _pages, False
        shadow = TableDef(name=table.name, columns=table.columns)
        kept, dead, old_pages = heap.vacuum_rebuild(txn, shadow)
        table.root_page = shadow.root_page
        table.last_page = shadow.last_page
        table.row_count_hint = kept
        txn.freed_pages.update(old_pages)
        self._rebuild_indexes(table, txn)
        self._feedback_invalidate(table.name)
        return kept, dead, len(old_pages), True

    def _truncate(self, stmt: Truncate, txn: Transaction) -> Result:
        """清空一到多张表：复用最低旧堆页作空根，其余堆页提交后回收，索引随之重建为空。

        ``TRUNCATE a, b`` 在默认 ``RESTRICT`` 下允许一起清空有外键依赖的表，
        但只要某张被引用表的子表没有出现在同一列表中，就仍然拒绝。``CASCADE``
        会递归清空所有直接/间接引用这些表的子表，避免只清父表后留下悬空行。
        """
        tables = self._truncate_target_tables(stmt)
        if not stmt.cascade:
            self._truncate_restrict_check(tables)
            total = sum(self._truncate_one(table, txn) for table in tables)
        else:
            plan: dict[str, TableDef] = {}
            for table in tables:
                for dependent in self._truncate_cascade_plan(table):
                    plan[dependent.name] = dependent
            total = sum(self._truncate_one(table, txn) for table in plan.values())
        return Result(
            affected=total,
            columns=[ColumnMeta("count", TypeSpec(DataType.BIGINT))],
            rows=[(total,)],
            tag=f"TRUNCATE TABLE ({total} rows removed)",
        )

    def _truncate_target_tables(self, stmt: Truncate) -> list[TableDef]:
        """解析并去重 ``TRUNCATE`` 的目标表；重复表名视为语法错误。"""
        names = list(stmt.tables) or [stmt.table]
        tables: list[TableDef] = []
        seen: set[str] = set()
        for name in names:
            table = self._catalog.get_table(name)
            if table.name in seen:
                raise BinderError(
                    f"表 {table.name!r} 在 TRUNCATE 中被重复指定",
                    hint="每张表只能出现一次",
                )
            seen.add(table.name)
            tables.append(table)
        return tables

    def _truncate_restrict_check(self, tables: list[TableDef]) -> None:
        """默认 RESTRICT：所有引用目标表的子表都必须同时出现在目标列表。"""
        targets = {table.name for table in tables}
        for target in tables:
            for other in self._catalog.list_tables():
                for fk in other.foreign_keys.values():
                    if fk.ref_table != target.name:
                        continue
                    # 自引用表不能只靠“自己在列表里”绕过：TRUNCATE 单表时
                    # 仍然需要 CASCADE，避免删掉父行后子行悬空。
                    if other.name == target.name or other.name not in targets:
                        raise BinderError(
                            f"表 {target.name!r} 被外键 {fk.name!r} 引用，"
                            "不能直接 TRUNCATE",
                            hint=(
                                "把这些引用表加入同一条 TRUNCATE，"
                                "或使用 TRUNCATE ... CASCADE"
                            ),
                        )

    def _truncate_cascade_plan(self, table: TableDef) -> list[TableDef]:
        """按外键反向依赖收集需要一起清空的表，打破自引用环。"""
        seen = {table.name: table}
        pending = [table]
        while pending:
            parent = pending.pop()
            for other in self._catalog.list_tables():
                if other.name in seen:
                    continue
                if any(
                    fk.ref_table == parent.name
                    for fk in other.foreign_keys.values()
                ):
                    seen[other.name] = other
                    pending.append(other)
        return list(seen.values())

    def _truncate_one(self, table: TableDef, txn: Transaction) -> int:
        self._snapshot_table_state(table, txn)
        heap = HeapFile(self._bp, table, self._txns)
        removed = heap.truncate(txn)
        self._rebuild_indexes(table, txn)
        self._feedback_invalidate(table.name)
        self._persist_catalog(txn)
        # TRUNCATE 把整表重写掉，此前累积的死行一并消失。
        table.rows_deleted_since_vacuum = 0
        table.rows_modified_since_analyze = 0
        return removed

    def _catalog_version_at_time(self, timestamp: str) -> Optional[int]:
        try:
            moment = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        except ValueError:
            raise BinderError(
                f"无法解析 catalog 时间 {timestamp!r}",
                hint="要求 ISO-8601，例如 '2026-11-26T08:57:07+00:00'",
            )
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        normalized = moment.astimezone(timezone.utc).isoformat(timespec="microseconds")
        return self._catalog.version_at_or_before(normalized)

    def _history_version(self, catalog_version: Optional[int], catalog_time: Optional[str]) -> Optional[int]:
        if catalog_time is not None:
            return self._catalog_version_at_time(catalog_time)
        if catalog_version is not None and not self._catalog.version_exists(catalog_version):
            raise BinderError(
                f"catalog 版本 {catalog_version} 不在当前版本链上",
                hint="用 SHOW CATALOG VERSIONS 查可用版本；历史链默认保留最近 1000 个版本",
            )
        return catalog_version

    def _show_tables(self, stmt: ShowTables) -> Result:
        has_history = stmt.catalog_version is not None or stmt.catalog_time is not None
        version = self._history_version(stmt.catalog_version, stmt.catalog_time)
        if not has_history:
            rows = [
                (t.name, len(t.columns), t.row_count_hint)
                for t in self._catalog.list_tables()
            ]
            notice = ""
        elif version is None:
            rows = []
            notice = f"{stmt.catalog_time!r} 早于第一个 catalog 版本，没有表"
        else:
            rows = [
                (t.name, len(t.columns), t.row_count_hint)
                for t in self._catalog.tables_at(version)
            ]
            notice = (
                f"按目录版本 {version} 列出表；行数是该版本的 hint，不是旧数据页"
            )
        return Result(
            columns=[
                ColumnMeta("table", TypeSpec(DataType.TEXT)),
                ColumnMeta("columns", TypeSpec(DataType.INT)),
                ColumnMeta("rows", TypeSpec(DataType.BIGINT)),
            ],
            rows=rows,
            tag=f"SHOW {len(rows)}",
            notice=notice,
        )

    def _show_views(self, stmt: ShowViews) -> Result:
        has_history = stmt.catalog_version is not None or stmt.catalog_time is not None
        version = self._history_version(stmt.catalog_version, stmt.catalog_time)
        if not has_history:
            rows = [
                (name, " ".join(value for _kind, value in tokens))
                for name in self._catalog.view_names()
                for tokens in [self._catalog.get_view(name)]
            ]
            notice = ""
        elif version is None:
            rows = []
            notice = f"{stmt.catalog_time!r} 早于第一个 catalog 版本，没有视图"
        else:
            rows = [
                (view["name"], " ".join(value for _kind, value in view["tokens"]))
                for view in self._catalog.views_at(version)
            ]
            notice = f"按目录版本 {version} 列出视图；不读取旧数据页"
        return Result(
            columns=[
                ColumnMeta("view", TypeSpec(DataType.TEXT)),
                ColumnMeta("definition", TypeSpec(DataType.TEXT)),
            ],
            rows=rows,
            tag=f"SHOW {len(rows)}",
            notice=notice,
        )

    def _show_storage(self, stmt: ShowStorage) -> Result:
        """文件级空间账：能复用多少、文件尾能截掉多少。只读，不扫数据。"""
        columns = [
            ColumnMeta("metric", TypeSpec(DataType.TEXT)),
            ColumnMeta("value", TypeSpec(DataType.BIGINT)),
        ]
        if stmt.table is None:
            if self._disk is None:
                raise NotSupportedError(
                    "当前执行器没有接入磁盘管理器",
                    hint="通过 Database 打开数据库后再使用 SHOW STORAGE",
                )
            report = self._disk.space_report()
            catalog_report = self._catalog.storage_report()
            rows = list(report.items())
            rows.append(
                ("catalog_pages", catalog_report["catalog_pages"])
            )
            rows.append(
                ("catalog_bytes", catalog_report["catalog_pages"] * PAGE_SIZE)
            )
            rows.append(
                ("catalog_versions", catalog_report["catalog_versions"])
            )
            rows.append(
                ("catalog_history_pages", catalog_report["catalog_history_pages"])
            )
            rows.append(
                (
                    "catalog_history_bytes",
                    catalog_report["catalog_history_pages"] * PAGE_SIZE,
                )
            )
            rows.append(
                (
                    "catalog_history_limit",
                    catalog_report["catalog_history_limit"],
                )
            )
            rows.append(
                (
                    "catalog_history_floor_version",
                    catalog_report["catalog_history_floor_version"],
                )
            )
            rows.append(
                (
                    "catalog_history_budget_pages",
                    catalog_report["catalog_history_budget_pages"],
                )
            )
            return Result(
                columns=columns,
                rows=rows,
                tag="STORAGE",
                notice=(
                    "tail_free_pages 是关闭时能物理截掉的页数；"
                    "中间的空闲页只能靠复用或目录搬迁。目录链压在文件尾时，"
                    "关闭会先把它搬到低页再截尾；catalog_history_pages 是目录"
                    "版本历史占的页。catalog_history_limit 是当前生效的版本数"
                    "上限，catalog_history_floor_version 是还能按版本读的最老"
                    "一版，catalog_history_budget_pages 是页预算（0 = 未设）；"
                    "想立刻省空间用 VACUUM CATALOG [TO n] [SHRINK]"
                ),
            )
        table = self._catalog.get_table(stmt.table)
        heap_pages = HeapFile(self._bp, table, self._txns).collect_pages()
        rows: list[tuple[str, int]] = [
            ("heap_pages", len(heap_pages)),
            ("heap_bytes", len(heap_pages) * PAGE_SIZE),
        ]
        index_total = 0
        for name in sorted(table.indexes):
            pages = len(self._tree_for(table, table.indexes[name]).collect_pages())
            index_total += pages
            rows.append((f"index:{name}", pages))
        rows.append(("index_pages", index_total))
        rows.append(("table_pages", len(heap_pages) + index_total))
        # 堆根页下方的空闲页数：VACUUM FULL 只能"往下搬"，这是判断它有没有
        # 可能真的搬动的前提（门槛还要求 >= 打包页数上界，见 _vacuum_full_table）。
        free_below = 0
        if heap_pages:
            root = min(heap_pages)
            free_below = sum(
                1 for pid in self._bp.free_page_ids() if pid < root
            )
        rows.append(("free_below_heap_pages", free_below))
        # 自动回收的脏账：还没被 VACUUM 收掉的死行数（内存值，重启归零）。
        # 它只用来解释"为什么自动回收还没触发"，不是精确的物理版本数。
        rows.append(("dead_rows_since_vacuum", table.rows_deleted_since_vacuum))
        # 增量回收的游标：下一窗从哪一页开始。哨兵值 4294967295
        # （``INVALID_PAGE_ID``）表示上一轮已经走到链尾，再跑一次会从根页
        # 重新开始。
        rows.append(("vacuum_cursor_page", table.vacuum_cursor_page))
        return Result(
            columns=columns,
            rows=rows,
            tag="STORAGE",
            notice=(
                "按页链遍历统计堆与索引页数，成本与页数成正比；只读。"
                "free_below_heap_pages 是堆首页下方的空闲页，VACUUM FULL 只在这个"
                "数目不少于打包页数上界时才会真的把表搬下去；"
                "dead_rows_since_vacuum 是自上次 VACUUM 以来删掉/改写的行数"
                "（内存账，重启归零），自动回收按它判断要不要整表重排"
            ),
        )

    def _index_suggestion_entries(self, table: TableDef) -> list[tuple]:
        """计算一张表的索引建议条目（AutoIndexer 式评分 + 写放大代价）。

        返回 ``(columns, score, counts, sql, warning)``：单列条目 columns 是
        单元素列表；复合条目（两列等值共现 ≥3 次）columns 是两列列表。
        分值 = eq×3 + range×2 + in×1；churn > 行数 10% 时 warning 非空。
        """
        single_indexed = {
            column.lower()
            for idx in table.indexes.values()
            if len(idx.columns) == 1
            for column in [idx.columns[0]]
        }
        existing_prefixes = {
            tuple(c.lower() for c in idx.columns) for idx in table.indexes.values()
        }
        cols = self._workload.get(table.name.lower(), {})
        scored: list[tuple[list[str], int]] = []
        for column, counts in cols.items():
            if column in single_indexed:
                continue
            score = counts["eq"] * 3 + counts["range"] * 2 + counts["in"] * 1
            if score > 0:
                scored.append(([column], score))
        # 复合索引建议：AutoIndexer 式——两列等值在同一查询里高频共现时，
        # 复合索引比两个单列索引更省（一次索引定位而不是两次）；两侧都还没
        # 索引、且没有前缀覆盖已有索引的列对才建议，避免噪声。
        pairs = self._workload_pairs.get(table.name.lower(), {})
        pair_scored: list[tuple[list[str], int]] = []
        for pair, count in pairs.items():
            if count < 3:
                continue
            if pair[0] in single_indexed or pair[1] in single_indexed:
                continue
            if pair in existing_prefixes:
                continue
            pair_scored.append((list(pair), count * 3))
        scored.extend(pair_scored)
        # 等值前缀 + 范围后缀复合索引（DB2 AutoAdmin 式列序）：绑定器只识别
        # [等值列...] + [范围列] 这种前缀范围形状，因此建议按该列序输出。
        eq_range = self._workload_eq_range.get(table.name.lower(), {})
        for (eq_col, rng_col), count in eq_range.items():
            if count < 3:
                continue
            if eq_col in single_indexed or rng_col in single_indexed:
                continue
            if (eq_col, rng_col) in existing_prefixes:
                continue
            scored.append(([eq_col, rng_col], count * 3))
        churn = table.rows_modified_since_analyze
        row_count = table.row_count_hint or 0
        entries: list[tuple] = []
        for columns, score in sorted(scored, key=lambda kv: (-kv[1], kv[0])):
            counts = cols.get(columns[0], {"eq": 0, "range": 0, "in": 0})
            sql = (
                f"CREATE INDEX ix_{table.name}_"
                f"{'_'.join(columns)} ON {table.name} "
                f"({', '.join(columns)})"
            )
            warning = ""
            if row_count > 0 and churn > row_count * 0.1:
                warning = (
                    f"注意：表更新 churn 高（{churn}/{row_count}），"
                    "索引维护成本大，确认读写比"
                )
            entries.append((columns, score, counts, sql, warning))
        return entries

    def _show_column_pair_statistics(
        self, stmt: ShowColumnPairStatistics
    ) -> Result:
        """``SHOW COLUMN PAIR STATISTICS [FOR table]``：列对相关度只读视图。

        把全量 ANALYZE 采到的 ``pair_ndv`` 与单列 NDV 换算成相关因子
        ``corr = ndv_a·ndv_b / ndv(a,b)``，让规划器用它做的选择率修
        正可观测（与 Metis 式多维统计对应），只读、不改变执行计划。
        """
        tables = (
            [self._catalog.get_table(stmt.table)]
            if stmt.table
            else sorted(
                self._catalog.list_tables(), key=lambda t: t.name.lower()
            )
        )
        rows: list[tuple] = []
        for table in tables:
            for key, joint in sorted(table.pair_ndv.items()):
                if "|" not in key or joint <= 0:
                    continue
                a, b = key.split("|", 1)
                sa = table.column_stats.get(a)
                sb = table.column_stats.get(b)
                na = sa.n_distinct if sa else 0
                nb = sb.n_distinct if sb else 0
                corr = (
                    min(
                        max((na * nb) / joint, 1.0),
                        float(min(na, nb)),
                    )
                    if na > 0 and nb > 0
                    else 1.0
                )
                relation = (
                    "强相关" if corr >= 2.0 else "独立" if corr <= 1.05 else "相关"
                )
                rows.append((table.name, a, b, joint, f"{corr:.2f}", relation))
        return Result(
            rows=rows,
            columns=[
                ColumnMeta("table", TypeSpec(DataType.TEXT)),
                ColumnMeta("col_a", TypeSpec(DataType.TEXT)),
                ColumnMeta("col_b", TypeSpec(DataType.TEXT)),
                ColumnMeta("pair_ndv", TypeSpec(DataType.BIGINT)),
                ColumnMeta("corr", TypeSpec(DataType.TEXT)),
                ColumnMeta("relation", TypeSpec(DataType.TEXT)),
            ],
            tag=f"COLUMN PAIR STATISTICS: {len(rows)} 个列对",
        )

    def _show_query_feedback(self, stmt: ShowQueryFeedback) -> Result:
        """``SHOW QUERY FEEDBACK [FOR table]``：Bespoke-Card 式 EMA 选择率只读视图。"""
        entries = self._catalog.feedback.entries(stmt.table)
        return Result(
            rows=[(t, c, op, key, sel) for t, c, op, key, sel in entries],
            columns=[
                ColumnMeta("table", TypeSpec(DataType.TEXT)),
                ColumnMeta("column", TypeSpec(DataType.TEXT)),
                ColumnMeta("op", TypeSpec(DataType.TEXT)),
                ColumnMeta("value_bucket", TypeSpec(DataType.TEXT)),
                ColumnMeta("selectivity", TypeSpec(DataType.FLOAT)),
            ],
            tag=f"QUERY FEEDBACK: {len(entries)} 条观测",
        )

    def _show_ndv_calibration(self, stmt: ShowNdvCalibration) -> Result:
        """``SHOW NDV CALIBRATION [FOR table]``：AdaNDV 式 NDV 校正因子只读视图。"""
        entries = self._catalog.feedback.ndv_entries(stmt.table)
        return Result(
            rows=[(t, c, f"{f:.4f}", n) for t, c, f, n in entries],
            columns=[
                ColumnMeta("table", TypeSpec(DataType.TEXT)),
                ColumnMeta("column", TypeSpec(DataType.TEXT)),
                ColumnMeta("factor", TypeSpec(DataType.TEXT)),
                ColumnMeta("observations", TypeSpec(DataType.INT)),
            ],
            tag=f"NDV CALIBRATION: {len(entries)} 列已校准",
        )

    def _show_join_feedback(self, stmt: ShowJoinFeedback) -> Result:
        """``SHOW JOIN FEEDBACK [FOR table]``：连接基数 EMA 校正只读视图。"""
        entries = self._catalog.feedback.join_entries(stmt.table)
        return Result(
            rows=[(label, f"{f:.4f}", n) for label, f, n in entries],
            columns=[
                ColumnMeta("join_keys", TypeSpec(DataType.TEXT)),
                ColumnMeta("factor", TypeSpec(DataType.TEXT)),
                ColumnMeta("observations", TypeSpec(DataType.INT)),
            ],
            tag=f"JOIN FEEDBACK: {len(entries)} 组连接键已校准",
        )

    def _show_cost_calibration(self, stmt: ShowCostCalibration) -> Result:
        """``SHOW COST CALIBRATION [FOR op]``：算子 ms/cost 校准只读视图。"""
        entries = self._catalog.feedback.op_cost_entries(stmt.op)
        return Result(
            rows=[
                (op, f"{ratio:.6f}", n, f"{rel:.4f}")
                for op, ratio, n, rel in entries
            ],
            columns=[
                ColumnMeta("operator", TypeSpec(DataType.TEXT)),
                ColumnMeta("ms_per_cost", TypeSpec(DataType.TEXT)),
                ColumnMeta("observations", TypeSpec(DataType.INT)),
                ColumnMeta("relative_factor", TypeSpec(DataType.TEXT)),
            ],
            tag=f"COST CALIBRATION: {len(entries)} 类算子已校准",
        )

    def _show_plan_history(self, stmt: ShowPlanHistory) -> Result:
        """``SHOW PLAN HISTORY``：HBO 参数敏感执行历史只读视图。"""
        entries = self._catalog.feedback.hbo_entries()
        return Result(
            rows=[(k, n, s) for k, n, s in entries],
            columns=[
                ColumnMeta("template", TypeSpec(DataType.TEXT)),
                ColumnMeta("nodes", TypeSpec(DataType.INT)),
                ColumnMeta("samples", TypeSpec(DataType.INT)),
            ],
            tag=f"PLAN HISTORY: {len(entries)} 个查询模板已采集",
        )

    def _flush_feedback(self) -> Result:
        """``FLUSH [QUERY] FEEDBACK``：把内存反馈快照写入目录持久化。"""
        assert self._txn is not None
        self._persist_catalog(self._txn)
        return Result(
            rows=[("flushed",)],
            columns=[ColumnMeta("status", TypeSpec(DataType.TEXT))],
            tag="QUERY FEEDBACK: 已持久化到目录",
        )

    def _record_cost_calibration(
        self, plan: PlanNode, profile: dict[int, list]
    ) -> None:
        """Hybrid Cost Modeling：按 EXPLAIN ANALYZE 实测算子耗时校准代价系数。"""

        def walk(node: PlanNode) -> None:
            entry = profile.get(id(node))
            est = getattr(node, "estimated", None)
            if entry is not None and est is not None and est.total > 0 and entry[1] > 0:
                self._catalog.feedback.record_op_cost(
                    type(node).__name__,
                    actual_ms=(entry[0] / entry[1]) * 1000.0,
                    estimated_cost=est.total,
                )
            for child in node.children():
                walk(child)

        walk(plan)

    def _record_hbo(
        self, context: tuple[str, str, str], plan: PlanNode, profile: dict[int, list]
    ) -> None:
        """Presto HBO：记录每个计划节点的真实输出行数到参数敏感历史桶。"""
        node_rows: dict[str, float] = {}

        def walk(node: PlanNode) -> None:
            entry = profile.get(id(node))
            if entry is not None and entry[1] > 0:
                label = _hbo_node_label(node)
                node_rows[label] = float(entry[2]) / float(entry[1])
            for child in node.children():
                walk(child)

        walk(plan)
        self._catalog.feedback.record_hbo(*context, node_rows)

    def _show_tuning_history(self, stmt: ShowTuningHistory) -> Result:
        """``SHOW TUNING HISTORY``：代价门控调优决策的只读审计日志。"""
        rows = [
            (
                i,
                e["workload"],
                f"{e['before']:.1f}",
                f"{e['after']:.1f}",
                e["verdict"],
                e["applied"],
                e["rolled_back"],
            )
            for i, e in enumerate(self._tuning_history, 1)
        ]
        return Result(
            rows=rows,
            columns=[
                ColumnMeta("seq", TypeSpec(DataType.INT)),
                ColumnMeta("workload", TypeSpec(DataType.TEXT)),
                ColumnMeta("before_cost", TypeSpec(DataType.TEXT)),
                ColumnMeta("after_cost", TypeSpec(DataType.TEXT)),
                ColumnMeta("verdict", TypeSpec(DataType.TEXT)),
                ColumnMeta("applied", TypeSpec(DataType.TEXT)),
                ColumnMeta("rolled_back", TypeSpec(DataType.TEXT)),
            ],
            tag=f"TUNING HISTORY: {len(rows)} 条决策",
        )

    @staticmethod
    def _sql_template(sql: str) -> str:
        """把数字/字符串字面量归一化为 ``?``，得到查询模板。"""
        import re as _re

        return " ".join(
            _re.sub(
                r"'(?:''|[^'])*'|\b\d+(?:\.\d+)?\b", "?", sql, flags=_re.IGNORECASE
            ).upper().split()
        )

    @classmethod
    def _sql_template_distribution(
        cls, sqls: list[str], table: Optional[str] = None
    ) -> dict[str, int]:
        import re as _re

        counts: dict[str, int] = {}
        pattern = (
            _re.compile(rf"\b{_re.escape(table)}\b", _re.IGNORECASE)
            if table
            else None
        )
        for sql in sqls:
            if pattern is not None and not pattern.search(sql):
                continue
            tmpl = cls._sql_template(sql)
            counts[tmpl] = counts.get(tmpl, 0) + 1
        return counts

    @staticmethod
    def _jensen_shannon(p: dict[str, int], q: dict[str, int]) -> float:
        """模板分布的 Jensen-Shannon 散度（bit，[0, 1]）。"""
        keys = set(p) | set(q)
        if not keys:
            return 0.0
        total_p = sum(p.values())
        total_q = sum(q.values())
        if total_p == 0 or total_q == 0:
            return 0.0
        norm_p = {k: p.get(k, 0) / total_p for k in keys}
        norm_q = {k: q.get(k, 0) / total_q for k in keys}
        mid = {k: (norm_p[k] + norm_q[k]) / 2 for k in keys}

        def _kl(a: dict[str, float], b: dict[str, float]) -> float:
            return sum(
                a[k] * math.log2(a[k] / b[k]) for k in keys if a[k] > 0 and b[k] > 0
            )

        return 0.5 * _kl(norm_p, mid) + 0.5 * _kl(norm_q, mid)

    def _show_workload_drift(self, stmt: ShowWorkloadDrift) -> Result:
        """``SHOW WORKLOAD DRIFT USING '<baseline>' [FOR table]``：负载漂移检测。

        PACMMOD 2026 的 workload drift 研究指出：自适应组件一旦脱离原分布，
        旧反馈与索引决策会失效。这里把基线 workload 文件与当前执行窗口
        (``_workload_log``) 都归约为 SQL 模板分布，用 JSD 与 L1 距离量化漂移，
        并列出新增/消失的模板，给自驱顾问一个"信号是否仍可信"的只读判据。
        """
        import json
        from pathlib import Path as _Path

        baseline_sqls = []
        for line in _Path(stmt.baseline_path).read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                baseline_sqls.append(json.loads(line)["sql"])
        base = self._sql_template_distribution(baseline_sqls, stmt.table)
        curr = self._sql_template_distribution(self._workload_log, stmt.table)
        if not base or not curr:
            return Result(
                rows=[(sum(base.values()), sum(curr.values()), "0.0000", "0.0000", 0, 0, "样本不足")],
                columns=[
                    ColumnMeta("baseline_stmts", TypeSpec(DataType.INT)),
                    ColumnMeta("current_stmts", TypeSpec(DataType.INT)),
                    ColumnMeta("jsd", TypeSpec(DataType.TEXT)),
                    ColumnMeta("l1", TypeSpec(DataType.TEXT)),
                    ColumnMeta("new_templates", TypeSpec(DataType.INT)),
                    ColumnMeta("vanished_templates", TypeSpec(DataType.INT)),
                    ColumnMeta("verdict", TypeSpec(DataType.TEXT)),
                ],
                tag="WORKLOAD DRIFT: 基线或当前窗口无样本，无法判定",
            )
        jsd = self._jensen_shannon(base, curr)
        total_b, total_c = sum(base.values()), sum(curr.values())
        l1 = sum(
            abs(base.get(k, 0) / total_b - curr.get(k, 0) / total_c)
            for k in set(base) | set(curr)
        )
        new_templates = len(set(curr) - set(base))
        vanished = len(set(base) - set(curr))
        verdict = (
            "显著漂移" if jsd >= 0.30 else "轻度漂移" if jsd >= 0.10 else "稳定"
        )
        return Result(
            rows=[(
                total_b, total_c, f"{jsd:.4f}", f"{l1:.4f}",
                new_templates, vanished, verdict,
            )],
            columns=[
                ColumnMeta("baseline_stmts", TypeSpec(DataType.INT)),
                ColumnMeta("current_stmts", TypeSpec(DataType.INT)),
                ColumnMeta("jsd", TypeSpec(DataType.TEXT)),
                ColumnMeta("l1", TypeSpec(DataType.TEXT)),
                ColumnMeta("new_templates", TypeSpec(DataType.INT)),
                ColumnMeta("vanished_templates", TypeSpec(DataType.INT)),
                ColumnMeta("verdict", TypeSpec(DataType.TEXT)),
            ],
            tag=f"WORKLOAD DRIFT: JSD={jsd:.4f}（{verdict}）",
        )

    def _table_write_multiplier(self, table: TableDef) -> float:
        """由实测索引写账校准表的写放大系数（Oracle Automatic Indexing 式）。

        每个已建索引在每次行改动上通常维护一次，故
        ``Σ idx_write / (索引数 × churn)`` 衡量实际维护强度：
        UPDATE 只改某索引列时该比值 < 1，说明新增索引的实际写代价低于
        最坏估计；无观测时取 1.0（与旧口径一致），夹在 [0.25, 4.0]。
        """
        writes = self._index_writes.get(table.name.lower(), {})
        index_count = len(table.indexes)
        churn = max(1, table.rows_modified_since_analyze)
        if index_count == 0 or not writes:
            return 1.0
        observed = sum(writes.values()) / (index_count * churn)
        return min(max(observed, 0.25), 4.0)

    def _whatif_index_cost(
        self, queries: list[tuple[str, Query]], table: TableDef, columns: tuple[str, ...]
    ) -> float:
        """绑定器 what-if 模拟单张表上的一个虚拟索引（不建 B+ 树）。"""
        return self._whatif_indexes_cost(queries, {table.name.lower(): [columns]})

    def _whatif_indexes_cost(
        self,
        queries: list[tuple[str, Query]],
        specs: dict[str, list[tuple[str, ...]]],
    ) -> float:
        """绑定器 what-if 模拟：只在目录里短暂挂虚拟索引算代价，不建 B+ 树。

        绑定器只读 ``IndexDef.columns`` 识别索引访问路径，因此 ``root_page``
        留空即可；``finally`` 必定摘除，保证只读视图不留下目录副作用。
        ``specs`` 允许同时模拟跨表多个候选，供贪心子集选择累乘边际收益。
        """
        mounted: list[TableDef] = []
        try:
            for tname, column_sets in specs.items():
                if not column_sets:
                    continue
                table = self._catalog.get_table(tname)
                for idx_no, columns in enumerate(column_sets):
                    probe = f"__whatif_index_probe_{idx_no}__"
                    table.indexes[probe] = IndexDef(
                        name=probe, table=table.name, columns=columns
                    )
                mounted.append(table)
            return sum(self._workload_plan_cost(queries))
        finally:
            for table in mounted:
                for key in [k for k in table.indexes if k.startswith("__whatif_index_probe_")]:
                    table.indexes.pop(key, None)

    def _show_index_benefit(self, stmt: ShowIndexBenefit) -> Result:
        """``SHOW INDEX BENEFIT [FOR table] USING '<workload>'``：what-if 净收益。

        AutoIndexer / Anytime 式代价感知索引选择：单纯按谓词频次打分会误建
        读收益很小、写放大很大的索引。这里对候选索引逐个 what-if 模拟同一
        只读 workload 的估计总代价，读收益 ``before − after`` 再扣掉
        ``churn × 列数 × INDEX_WRITE_UNIT_COST``（与 CostEstimate.total 同量纲），
        净收益 > 0 才值得建。统计未采集的表按 UTune 不确定性门槛跳过。
        """
        queries = self._load_readonly_workload(stmt.workload_path)
        baseline = sum(self._workload_plan_cost(queries))
        tables = (
            [self._catalog.get_table(stmt.table)]
            if stmt.table
            else sorted(self._catalog.list_tables(), key=lambda t: t.name.lower())
        )
        rows: list[tuple] = []
        for table in tables:
            if table.stats_rows < 0:
                continue
            churn = max(0, table.rows_modified_since_analyze)
            for columns, score, _counts, _sql, warning in self._index_suggestion_entries(
                table
            ):
                if score < 3 or warning:
                    continue
                key = tuple(c.lower() for c in columns)
                after = self._whatif_index_cost(queries, table, key)
                read_gain = baseline - after
                unit = INDEX_WRITE_UNIT_COST * self._table_write_multiplier(table)
                write_penalty = churn * len(key) * unit
                net = read_gain - write_penalty
                rows.append(
                    (
                        table.name,
                        "+".join(columns),
                        score,
                        f"{baseline:.2f}",
                        f"{after:.2f}",
                        f"{read_gain:.2f}",
                        f"{write_penalty:.2f}",
                        f"{net:.2f}",
                        "建议建" if net > 0 else "不建议",
                    )
                )
        rows.sort(key=lambda r: (-float(r[7]), r[0], r[1]))
        return Result(
            rows=rows,
            columns=[
                ColumnMeta("table", TypeSpec(DataType.TEXT)),
                ColumnMeta("columns", TypeSpec(DataType.TEXT)),
                ColumnMeta("score", TypeSpec(DataType.INT)),
                ColumnMeta("before_cost", TypeSpec(DataType.TEXT)),
                ColumnMeta("after_cost", TypeSpec(DataType.TEXT)),
                ColumnMeta("read_gain", TypeSpec(DataType.TEXT)),
                ColumnMeta("write_penalty", TypeSpec(DataType.TEXT)),
                ColumnMeta("net_benefit", TypeSpec(DataType.TEXT)),
                ColumnMeta("verdict", TypeSpec(DataType.TEXT)),
            ],
            tag=f"INDEX BENEFIT: {len(rows)} 个候选（净收益 > 0 建议建）",
        )

    def _show_index_write_cost(self, stmt: ShowIndexWriteCost) -> Result:
        """``SHOW INDEX WRITE COST [FOR table]``：实测索引写放大账本。

        Oracle Automatic Indexing（PVLDB 18(12)）式的索引生命周期记账：
        ``idx_write`` 累计 INSERT/UPDATE 路径上的真实索引项维护次数，
        与 ``idx_scan`` 读命中并列，直接看出"只写不读"的负收益索引。
        ANALYZE 窗口与 ``idx_scan`` 同步清零。
        """
        tables = (
            [self._catalog.get_table(stmt.table)]
            if stmt.table
            else sorted(self._catalog.list_tables(), key=lambda t: t.name.lower())
        )
        rows: list[tuple] = []
        for table in tables:
            scans = self._index_usage.get(table.name.lower(), {})
            writes = self._index_writes.get(table.name.lower(), {})
            for idx in table.indexes.values():
                r = scans.get(idx.name.lower(), 0)
                w = writes.get(idx.name.lower(), 0)
                verdict = (
                    "只写不读" if w > 0 and r == 0
                    else "读写均衡" if w > 0 and r > 0
                    else "只读" if r > 0
                    else "窗口内未动"
                )
                rows.append((table.name, idx.name, r, w, verdict))
        rows.sort(key=lambda row: (-row[3], row[0], row[1]))
        return Result(
            rows=rows,
            columns=[
                ColumnMeta("table", TypeSpec(DataType.TEXT)),
                ColumnMeta("index", TypeSpec(DataType.TEXT)),
                ColumnMeta("idx_scan", TypeSpec(DataType.BIGINT)),
                ColumnMeta("idx_write", TypeSpec(DataType.BIGINT)),
                ColumnMeta("verdict", TypeSpec(DataType.TEXT)),
            ],
            tag=f"INDEX WRITE COST: {len(rows)} 个索引",
        )

    def _show_index_suggestions(self, stmt: ShowIndexSuggestion) -> Result:
        """``SHOW INDEX SUGGESTIONS [FOR table]``：workload 反馈驱动。

        建议规则（对齐 AIM/AutoIndexer 的"真实信号驱动"思想）：
        - 只对有谓词命中的列给建议；已有单列索引的列不重复建议；
        - 分值 = eq×3 + range×2 + in×1（等值对索引收益最大，范围次之）；
        - 分值 > 0 的列按分值降序输出，并给出可直接执行的 CREATE INDEX；
        - 成本意识（AIM 式写放大权衡）：输出估计索引条目数；表更新 churn
          高（``rows_modified_since_analyze`` > 行数 10%）时在建议后附写放大
          警告——索引维护成本与收益要一起看。
        """
        tables = []
        if stmt.table is not None:
            tables = [self._catalog.get_table(stmt.table)]
        else:
            tables = sorted(
                self._catalog.list_tables(), key=lambda t: t.name.lower()
            )
        rows: list[tuple] = []
        for table in tables:
            for columns, _score, counts, sql, warning in self._index_suggestion_entries(table):
                if len(columns) > 1:
                    eq_range_count = self._workload_eq_range.get(
                        table.name.lower(), {}
                    ).get(tuple(columns), 0)
                    usage = (
                        f"eq-range={eq_range_count}"
                        if eq_range_count
                        else f"eq-pair={self._workload_pairs.get(table.name.lower(), {}).get(tuple(sorted(columns)), 0)}"
                    )
                else:
                    usage = f"eq={counts['eq']} range={counts['range']} in={counts['in']}"
                rows.append(
                    (
                        table.name,
                        ", ".join(columns),
                        usage,
                        f"entries≈{table.row_count_hint or 0}",
                        sql if not warning else f"{sql}  -- {warning}",
                    )
                )
        return Result(
            rows=rows,
            columns=[
                ColumnMeta("table", TypeSpec(DataType.TEXT)),
                ColumnMeta("column", TypeSpec(DataType.TEXT)),
                ColumnMeta("usage", TypeSpec(DataType.TEXT)),
                ColumnMeta("entries", TypeSpec(DataType.TEXT)),
                ColumnMeta("suggestion", TypeSpec(DataType.TEXT)),
            ],
        )

    def _plan_fingerprint(self, node) -> tuple:
        """计划形状签名（QPR-detection 式查询指纹）：节点类型 + 表名。

        同一 SQL 的重复执行产生相同签名；数据增长/统计过期/索引被删都以
        "同一查询变慢"的形式暴露在这里。
        """
        if node is None:
            return ()
        if isinstance(node, Scan):
            return ("Scan", node.table or "")
        if isinstance(node, Join):
            return (
                "Join",
                node.kind,
                self._plan_fingerprint(node.left),
                self._plan_fingerprint(node.right),
            )
        child = getattr(node, "child", None)
        if child is not None:
            return (type(node).__name__, self._plan_fingerprint(child))
        children = getattr(node, "children", ())
        if isinstance(children, (tuple, list)):
            return (type(node).__name__,) + tuple(
                self._plan_fingerprint(c) for c in children
            )
        return (type(node).__name__,)

    def _note_plan_sample(self, fingerprint: tuple, elapsed_ms: float) -> None:
        """记录一次 EXPLAIN ANALYZE 的执行样本（每查询保留最近 8 个）。"""
        samples = self._plan_history.setdefault(fingerprint, [])
        samples.append(elapsed_ms)
        if len(samples) > 8:
            del samples[0]

    def _plan_regressions(self, table: str | None = None) -> list[tuple]:
        """检测回归：最新样本 > 历史中位数 2×（历史 ≥3 个样本）。

        返回 ``(fingerprint, latest_ms, median_ms, ratio)``；table 非空时只报
        计划里含该表的查询。
        """
        out: list[tuple] = []
        for fingerprint, samples in self._plan_history.items():
            if len(samples) < 4:
                continue
            prior = samples[:-1]
            latest = samples[-1]
            median = sorted(prior)[len(prior) // 2]
            if median <= 0:
                continue
            if latest > median * 2:
                # 按计划指纹里的真实表名精确过滤：直接对 str(fingerprint) 做子串
                # 匹配会让 "t" 命中 "Aggregate"/"Filter"，把别的表误算进来。
                if table is not None and table.lower() not in {
                    name.lower() for name in self._fingerprint_tables(fingerprint)
                }:
                    continue
                out.append((fingerprint, latest, median, latest / median))
        out.sort(key=lambda item: -item[3])
        return out

    @staticmethod
    def _fingerprint_tables(fingerprint: tuple) -> list[str]:
        """从计划指纹里收集表名（``("Scan", 表名)`` 节点）。"""
        tables: list[str] = []
        stack = [fingerprint]
        while stack:
            item = stack.pop()
            if isinstance(item, tuple):
                if item and item[0] == "Scan" and len(item) > 1:
                    tables.append(str(item[1]))
                stack.extend(item)
        return tables

    def _regression_diagnosis(self, fingerprint: tuple) -> str:
        """回归诊断（自驱库的闭环）：把回归归因到可执行的动作。

        计划变慢的三大来源——统计过期（churn ≥ 阈值 → 建议 ANALYZE）、
        统计未采集（→ 建议 ANALYZE）、其它（数据增长/索引变化，→ 建议
        SHOW INDEX SUGGESTIONS / CLUSTER SUGGESTIONS 复查）。诊断让回归
        哨兵不止报警，还指路。
        """
        tables: list[str] = []
        seen: set[str] = set()
        for name in self._fingerprint_tables(fingerprint):
            if name not in seen:
                seen.add(name)
                tables.append(name)
        for name in tables:
            table = self._catalog.get_table(name)
            if table is None:
                continue
            base = table.stats_rows
            if base < 0:
                return f"统计未采集，建议 ANALYZE {name}"
            if table.rows_modified_since_analyze >= max(50, int(base * 0.10)):
                return (
                    f"统计过期（churn {table.rows_modified_since_analyze}/"
                    f"{base}），建议 ANALYZE {name}"
                )
        return "数据增长或索引变化，建议复查索引/聚集建议"

    def _show_plan_regressions(self, stmt: ShowPlanRegressions) -> Result:
        """``SHOW PLAN REGRESSIONS [FOR table]``：查询计划回归检测。

        EXPLAIN ANALYZE 每次执行按计划形状记样本；同一查询最新执行时间
        > 历史中位数 2×（历史 ≥3 样本）时报回归。数据增长、统计过期、索引
        被删都会以"同一查询变慢"暴露——QPR-detection 的性能回归检测。
        每条回归附诊断（统计过期 → ANALYZE；其它 → 复查索引/聚集建议），
        让哨兵不止报警还指路。
        """
        rows: list[tuple] = []
        for fingerprint, latest, median, ratio in self._plan_regressions(
            stmt.table
        ):
            rows.append(
                (
                    " → ".join(str(part) for part in fingerprint if part != ""),
                    f"{median:.2f}",
                    f"{latest:.2f}",
                    f"{ratio:.1f}x",
                    self._regression_diagnosis(fingerprint),
                )
            )
        return Result(
            rows=rows,
            columns=[
                ColumnMeta("plan_shape", TypeSpec(DataType.TEXT)),
                ColumnMeta("median_ms", TypeSpec(DataType.TEXT)),
                ColumnMeta("latest_ms", TypeSpec(DataType.TEXT)),
                ColumnMeta("ratio", TypeSpec(DataType.TEXT)),
                ColumnMeta("diagnosis", TypeSpec(DataType.TEXT)),
            ],
            tag=f"PLAN REGRESSIONS: {len(rows)} 个查询变慢",
        )

    _WORKLOAD_KEYWORDS = frozenset(
        {"SELECT", "INSERT", "UPDATE", "DELETE", "WITH", "REPLACE"}
    )

    def _note_workload(self, sql: str) -> None:
        """workload capture 的记录层：查询/DML 语句文本进有界日志。

        Database.execute 入口调用；SHOW/EXPLAIN/SET/事务控制等噪声不进
        日志（replay 它们没有意义）。连续重复语句去重（循环重放场景）。
        """
        stripped = sql.strip()
        if not stripped:
            return
        head = stripped.split(None, 1)[0].upper()
        if head not in self._WORKLOAD_KEYWORDS:
            return
        if self._workload_log and self._workload_log[-1] == stripped:
            return
        self._workload_log.append(stripped)
        if len(self._workload_log) > 1000:
            del self._workload_log[0]

    def _capture_workload(self, stmt: CaptureWorkload) -> Result:
        """``CAPTURE WORKLOAD TO '<path>'``：把近期执行的查询/DML 落盘。

        JSONL（每行 ``{"sql": ...}``）；落盘后清空日志——一个 workload
        一份文件，多次 CAPTURE 不追加（避免重复重放）。
        ``HOLDOUT '<path>'`` 按语句文本 SHA-256 首字节的确定性 70/30 划分
        训练/留出集（"Breaking It Down" 式 held-out 评估：TUNE 用训练集信号，
        VERIFY/REPLAY 在未见语句上衡量泛化收益，防调优过拟合）。
        """
        import hashlib
        import json
        from pathlib import Path as _Path

        train: list[str] = []
        test: list[str] = []
        for sql in self._workload_log:
            if stmt.holdout_path is None:
                train.append(sql)
                continue
            # BY TEMPLATE 按归一化 SQL 模板哈希划分：同形状的不同字面量
            # 不会跨训练/留出集泄漏，留出集真正检验未见查询形状泛化能力。
            key = self._sql_template(sql) if stmt.holdout_by_template else sql
            if hashlib.sha256(key.encode("utf-8")).digest()[0] % 10 < 7:
                train.append(sql)
            else:
                test.append(sql)
        path = _Path(stmt.path)
        with path.open("w", encoding="utf-8") as fh:
            for sql in train:
                fh.write(json.dumps({"sql": sql}, ensure_ascii=False) + "\n")
        count = len(train)
        rows = [(stmt.path, count)]
        tag = f"CAPTURE WORKLOAD: {count} 条语句已写入 {stmt.path}"
        if stmt.holdout_path is not None:
            with _Path(stmt.holdout_path).open("w", encoding="utf-8") as fh:
                for sql in test:
                    fh.write(json.dumps({"sql": sql}, ensure_ascii=False) + "\n")
            rows.append((stmt.holdout_path, len(test)))
        tag = (
            f"CAPTURE WORKLOAD: {count + len(test)} 条，"
            f"训练 {count} → {stmt.path}，留出 {len(test)} → {stmt.holdout_path}"
            + ("（按模板）" if stmt.holdout_by_template else "")
        )
        self._workload_log = []
        return Result(
            rows=rows,
            columns=[
                ColumnMeta("path", TypeSpec(DataType.TEXT)),
                ColumnMeta("statements", TypeSpec(DataType.BIGINT)),
            ],
            tag=tag,
        )

    def _replay_workload(self, stmt: ReplayWorkload, txn: Transaction) -> Result:
        """``REPLAY WORKLOAD FROM '<path>'``：重放 workload 文件。

        逐条执行、每条计时；失败不中断（状态列报 ok/error）——调优前后
        的 A/B 对比靠同一批语句、同一数据快照，只差物理设计。
        ``REPORT`` 落盘逐条耗时 JSONL；``BASELINE`` 与先前报告逐条比对，
        按 1.2× 且 ≥0.05ms 的噪声门槛判改善/回归（"Breaking It Down"
        PVLDB 17(12) 式 advisor A/B 评估：不只看总耗时，还要抓住变慢的语句）。
        """
        import json
        from pathlib import Path as _Path

        baseline: list[dict] = []
        if stmt.baseline_path is not None:
            with _Path(stmt.baseline_path).open(encoding="utf-8") as fh:
                baseline = [json.loads(line) for line in fh if line.strip()]

        rows: list[tuple] = []
        report: list[dict] = []
        total_ms = 0.0
        ok = 0
        errors = 0
        before_total = 0.0
        improved = 0
        regressed = 0
        with _Path(stmt.path).open(encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                sql = json.loads(line)["sql"]
                started = time.perf_counter()
                try:
                    self.run(parse_sql(sql)[0], txn)
                    status = "ok"
                    ok += 1
                except Exception as exc:  # noqa: BLE001 —— 重放报告失败，不中断
                    status = f"error: {type(exc).__name__}"
                    errors += 1
                elapsed = (time.perf_counter() - started) * 1000
                total_ms += elapsed
                short = sql if len(sql) <= 60 else sql[:57] + "..."
                report.append(
                    {"sql": sql, "status": status, "ms": round(elapsed, 4)}
                )
                if baseline:
                    idx = len(report) - 1
                    if idx >= len(baseline):
                        raise NotSupportedError(
                            "A/B 基线语句数少于当前 workload",
                            detail=f"基线只有 {len(baseline)} 条，当前第 {idx + 1} 条无对照",
                            hint="用同一 workload 文件重新生成 BASELINE 报告",
                        )
                    ref = baseline[idx]
                    if ref["sql"] != sql or ref["status"] != status:
                        raise NotSupportedError(
                            "A/B 基线不匹配",
                            detail=f"第 {idx + 1} 条语句的 SQL 或状态与基线不同",
                            hint="在相同数据快照上以同一 workload 文件生成 BASELINE",
                        )
                    before = float(ref["ms"])
                    before_total += before
                    shown_after = round(elapsed, 2)
                    if (
                        before > shown_after + 0.05
                        and before > shown_after * 1.2
                    ):
                        note = "改善"
                        improved += 1
                    elif (
                        shown_after > before + 0.05
                        and shown_after > before * 1.2
                    ):
                        note = "回归"
                        regressed += 1
                    else:
                        note = "持平"
                    speedup = (
                        f"{before / shown_after:.2f}x" if shown_after > 0 else "∞"
                    )
                    rows.append(
                        (
                            short,
                            status,
                            f"{before:.2f}",
                            f"{shown_after:.2f}",
                            speedup,
                            note,
                        )
                    )
                else:
                    rows.append((short, status, f"{elapsed:.2f}"))
        if baseline and len(baseline) != len(report):
            raise NotSupportedError(
                "A/B 基线语句数多于当前 workload",
                detail=f"基线 {len(baseline)} 条，当前 {len(report)} 条",
                hint="用同一 workload 文件重新生成 BASELINE 报告",
            )
        if stmt.report_path is not None:
            with _Path(stmt.report_path).open("w", encoding="utf-8") as fh:
                for entry in report:
                    fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
        if baseline:
            tag = (
                f"REPLAY WORKLOAD: {len(report)} 条，ok {ok}，error {errors}，"
                f"A/B 基线 {before_total:.1f} → {total_ms:.1f} ms，"
                f"改善 {improved} / 回归 {regressed}"
            )
            columns = [
                ColumnMeta("sql", TypeSpec(DataType.TEXT)),
                ColumnMeta("status", TypeSpec(DataType.TEXT)),
                ColumnMeta("before_ms", TypeSpec(DataType.TEXT)),
                ColumnMeta("after_ms", TypeSpec(DataType.TEXT)),
                ColumnMeta("speedup", TypeSpec(DataType.TEXT)),
                ColumnMeta("note", TypeSpec(DataType.TEXT)),
            ]
        else:
            tag = (
                f"REPLAY WORKLOAD: {len(rows)} 条，ok {ok}，error {errors}，"
                f"总耗时 {total_ms:.1f} ms"
            )
            columns = [
                ColumnMeta("sql", TypeSpec(DataType.TEXT)),
                ColumnMeta("status", TypeSpec(DataType.TEXT)),
                ColumnMeta("ms", TypeSpec(DataType.TEXT)),
            ]
        return Result(
            rows=rows[:100],
            columns=columns,
            tag=tag,
        )

    def _show_unused_indexes(self, stmt: ShowUnusedIndexes) -> Result:
        """``SHOW UNUSED INDEXES [FOR table]``：索引使用反馈驱动。

        AutoIndexer 的另一半（建索引 vs 删索引）：``_index_usage`` 累计每个
        索引被 IndexScan/IndexRangeScan 命中的次数（idx_scan），ANALYZE 时
        清零。从未被命中的非约束索引（主键/唯一约束索引删了表就废了，不建议）
        建议 DROP——索引只写不读是纯写放大。统计窗口未开（从未 ANALYZE）的
        表不报：不知道用没用过，不误删。
        """
        tables = []
        if stmt.table is not None:
            tables = [self._catalog.get_table(stmt.table)]
        else:
            tables = sorted(
                self._catalog.list_tables(), key=lambda t: t.name.lower()
            )
        rows: list[tuple] = []
        for table in tables:
            if table.stats_rows < 0:
                continue  # 统计窗口未开：idx_scan 计数没有意义
            usage = self._index_usage.get(table.name.lower(), {})
            for idx in table.indexes.values():
                if idx.constraint_kind is not None or idx.unique:
                    continue  # 约束/唯一索引：删了约束或唯一性就没了，不建议
                scans = usage.get(idx.name.lower(), 0)
                if scans > 0:
                    continue
                rows.append(
                    (
                        table.name,
                        idx.name,
                        scans,
                        f"DROP INDEX {idx.name}",
                    )
                )
        return Result(
            rows=rows,
            columns=[
                ColumnMeta("table", TypeSpec(DataType.TEXT)),
                ColumnMeta("index", TypeSpec(DataType.TEXT)),
                ColumnMeta("idx_scan", TypeSpec(DataType.BIGINT)),
                ColumnMeta("suggestion", TypeSpec(DataType.TEXT)),
            ],
        )

    def _tune_regressions(self, stmt: Tune, txn: Transaction) -> Result:
        """``TUNE REGRESSIONS [FOR table]``：回归诊断驱动的统计自愈。

        QPR-detection 哨兵发现"同一计划突然变慢"后，诊断若指向统计未采集/
        过期，直接对受影响表 ``ANALYZE``，并清掉该计划的旧样本——避免旧慢
        样本让哨兵在统计已刷新后继续重复报警。其它归因（数据增长/索引变化）
        不盲目重采，明确列出待复查建议。
        """
        regressions = self._plan_regressions(stmt.table)
        rows: list[tuple] = []
        refreshed: set[str] = set()
        fixed_shapes = 0
        manual = 0
        for fingerprint, latest, median, ratio in regressions:
            diagnosis = self._regression_diagnosis(fingerprint)
            if "建议 ANALYZE" in diagnosis:
                fixed_shapes += 1
                names = self._fingerprint_tables(fingerprint)
                targets = [
                    name for name in names
                    if self._catalog.get_table(name) is not None
                    and name.lower() not in refreshed
                ]
                if not targets:
                    continue
                for name in targets:
                    self._analyze(Analyze(name), txn=txn)
                    refreshed.add(name.lower())
                    rows.append((name, diagnosis, "已 ANALYZE"))
                self._plan_history.pop(fingerprint, None)
            else:
                manual += 1
                rows.append(("-", diagnosis, "需人工复查"))
        return Result(
            rows=rows,
            columns=[
                ColumnMeta("table", TypeSpec(DataType.TEXT)),
                ColumnMeta("diagnosis", TypeSpec(DataType.TEXT)),
                ColumnMeta("action", TypeSpec(DataType.TEXT)),
            ],
            tag=(
                f"TUNE REGRESSIONS: {len(refreshed)} 张表统计已重采，"
                f"{fixed_shapes} 个回归形状已清除，{manual} 条需人工复查"
            ),
        )

    def _tune(self, stmt: Tune, txn: Transaction) -> Result:
        """``TUNE INDEXES / TUNE CLUSTER / TUNE STATISTICS [FOR table]``：把
        SHOW 建议真正落成动作（AutoIndexer 式自动索引落地的最小版本）。

        - TUNE INDEXES：统计新鲜（已 ANALYZE 且 churn < 自动统计阈值——UTune
          式不确定性门槛，统计过期时收益估计不可靠，宁可不动）且分值 ≥ 3
          的建议真的建索引；已有索引的列不动；建完清空该表 workload 统计
          （信号已消费，避免重复建）；同时削掉统计窗口内从未命中的非约束
          索引（删索引的另一半，唯一/约束索引不动，本轮刚建的不删）；
        - TUNE CLUSTER：对 SHOW CLUSTER SUGGESTIONS 命中的列执行 CLUSTER；
        - TUNE STATISTICS：把"统计未采集/过期"诊断落成ANALYZE，只重采过期表；
        - 事务块内拒绝（索引/页链结构变更无法按语句回滚，同 CLUSTER）。
        """
        if not txn.statement_scoped:
            raise NotSupportedError(
                "TUNE 不能在事务块里执行",
                detail="建索引/重排页链的结构变更无法按语句回滚",
                hint="COMMIT/ROLLBACK 之后单独执行 TUNE",
            )
        if stmt.verify_path is not None:
            if stmt.kind != "indexes":
                raise NotSupportedError(
                    "VERIFY 仅支持 TUNE INDEXES",
                    detail="聚集重排与统计重采的代价 A/B 门控尚未接入",
                    hint="用 TUNE INDEXES ... VERIFY '<workload>'",
                )
            return self._tune_indexes_verified(stmt, txn)
        if stmt.kind == "regressions":
            return self._tune_regressions(stmt, txn)
        if stmt.kind == "cluster":
            return self._tune_cluster(stmt, txn)
        if stmt.kind == "statistics":
            return self._tune_statistics(stmt, txn)
        return self._tune_indexes(stmt, txn)

    def _tune_indexes(
        self,
        stmt: Tune,
        txn: Transaction,
        *,
        selected: Optional[set[tuple[str, tuple[str, ...]]]] = None,
    ) -> Result:
        tables = []
        if stmt.table is not None:
            tables = [self._catalog.get_table(stmt.table)]
        else:
            tables = sorted(
                self._catalog.list_tables(), key=lambda t: t.name.lower()
            )
        applied: list[str] = []
        skipped: list[str] = []
        dropped: list[str] = []
        for table in tables:
            # 不确定性门槛（UTune 式）：统计没采集或已过期时，索引收益估计
            # （entries≈行数、写放大账）都不可靠——宁可不动，先 ANALYZE。
            base = table.stats_rows
            if base < 0:
                skipped.append(f"{table.name}（统计未采集，先 ANALYZE）")
                continue
            if table.rows_modified_since_analyze >= max(50, int(base * 0.10)):
                skipped.append(f"{table.name}（统计过期，先 ANALYZE）")
                continue
            created_now: set[str] = set()
            for columns, score, _counts, sql, warning in self._index_suggestion_entries(table):
                if score < 3:
                    continue
                if warning:
                    # 写放大不可控：AutoIndexer 式代价门槛拦住，宁可先不动
                    skipped.append(f"{table.name}.{'+'.join(columns)}（churn 高）")
                    continue
                if selected is not None and (
                    table.name.lower(), tuple(c.lower() for c in columns)
                ) not in selected:
                    continue
                name = f"ix_{table.name}_{'_'.join(columns)}"
                self._create_index(
                    CreateIndex(
                        name=name,
                        table=table.name,
                        columns=columns,
                    ),
                    txn,
                )
                created_now.add(name.lower())
                applied.append(f"{table.name}.{'+'.join(columns)}（score={score}）")
            # 信号已消费：清空该表 workload 统计，避免下个 TUNE 重复建
            self._workload.pop(table.name.lower(), None)
            self._workload_eq_range.pop(table.name.lower(), None)
            # AutoIndexer 的另一半：削掉统计窗口内从未被命中的非约束索引
            # （只写不读是纯写放大）；唯一/约束索引不动；本轮刚建的索引
            # 还没机会被用，不删。统计新鲜度已在表级门槛保证。
            usage = self._index_usage.get(table.name.lower(), {})
            for idx in list(table.indexes.values()):
                if idx.constraint_kind is not None or idx.unique:
                    continue
                if idx.name.lower() in created_now:
                    continue
                if usage.get(idx.name.lower(), 0) > 0:
                    continue
                self._drop_index(
                    DropIndex(name=idx.name),
                    txn,
                )
                dropped.append(f"{table.name}.{idx.name}")
        return Result(
            rows=[(name,) for name in applied]
            + [(f"跳过：{name}",) for name in skipped]
            + [(f"删除：{name}",) for name in dropped],
            columns=[ColumnMeta("tuned", TypeSpec(DataType.TEXT))],
            tag=(
                f"TUNE INDEXES: {len(applied)} 个索引已建，"
                f"{len(skipped)} 个跳过，{len(dropped)} 个未用索引已删"
            ),
        )

    def _greedy_index_candidates(
        self,
        queries: list[tuple[str, Query]],
        tables: list[TableDef],
        budget: int,
        tolerance: Optional[float] = None,
    ) -> tuple[list[tuple[str, tuple[str, ...]]], Optional[str]]:
        """Anytime/AutoIndexer 式贪心 what-if 子集选择。

        每轮从剩余候选中挑边际估计代价下降最大的一个，至多 ``budget`` 个、
        且只保留边际收益 > 0 的候选；多次模拟共享同一只读 workload，不建真实
        B+ 树。这样避免"全量建议一把梭"造成的过度建索引。
        ``tolerance``（Esc, VLDB 2025）：边际收益 ≤ 首轮收益 × tolerance 时
        提前停止，避免收益递减段继续付写放大与 what-if 成本。
        ``prefix dominance``（AutoAdmin/DB2 索引合并）：已选复合索引
        ``(a,b)`` 覆盖其前缀 ``(a)`` 的读收益，剔除被支配候选以省预算。
        """
        pool: list[tuple[str, tuple[str, ...]]] = []
        for table in tables:
            base = table.stats_rows
            if base < 0 or table.rows_modified_since_analyze >= max(50, int(base * 0.10)):
                continue
            for columns, score, _counts, _sql, warning in self._index_suggestion_entries(
                table
            ):
                if score >= 3 and not warning:
                    pool.append(
                        (table.name.lower(), tuple(c.lower() for c in columns))
                    )
        chosen: list[tuple[str, tuple[str, ...]]] = []
        remaining = list(pool)
        specs: dict[str, list[tuple[str, ...]]] = {}
        current = sum(self._workload_plan_cost(queries))
        first_gain: Optional[float] = None
        early_notice = None
        prune_notices: list[str] = []
        for _ in range(budget):
            # 复合索引覆盖前缀候选：剪掉被支配项，避免浪费预算与额外写放大
            before = len(remaining)
            remaining = [
                item for item in remaining
                if not any(
                    ct == item[0]
                    and len(cc) > len(item[1])
                    and cc[: len(item[1])] == item[1]
                    for ct, cc in chosen
                )
            ]
            if len(remaining) < before:
                prune_notices.append(
                    f"前缀支配剪枝：剔除 {before - len(remaining)} 个被复合索引覆盖的候选"
                )
            best: Optional[tuple[float, tuple[str, tuple[str, ...]]]] = None
            for item in remaining:
                tname, cols = item
                trial = {k: list(v) for k, v in specs.items()}
                trial.setdefault(tname, []).append(cols)
                gain = current - self._whatif_indexes_cost(queries, trial)
                table = self._catalog.get_table(tname)
                churn = max(0, table.rows_modified_since_analyze)
                penalty = (
                    churn
                    * len(cols)
                    * INDEX_WRITE_UNIT_COST
                    * self._table_write_multiplier(table)
                )
                net_gain = gain - penalty
                if net_gain > 0 and (
                    best is None
                    or net_gain > best[0] + 1e-9
                    or (abs(net_gain - best[0]) <= 1e-9 and item < best[1])
                ):
                    best = (net_gain, item)
            if best is None:
                break
            if (
                tolerance is not None
                and tolerance > 0
                and first_gain is not None
                and best[0] <= first_gain * tolerance
            ):
                early_notice = (
                    f"Esc 早停：第 {len(chosen) + 1} 轮边际收益 {best[0]:.2f} "
                    f"≤ tolerance={tolerance} × 首轮收益 {first_gain:.2f}"
                    f"（预算 {budget}，后续 {len(remaining) - 1} 个候选不再评估）"
                )
                break
            chosen.append(best[1])
            tname, cols = best[1]
            specs.setdefault(tname, []).append(cols)
            current -= best[0]
            remaining.remove(best[1])
            if first_gain is None:
                first_gain = best[0]
        notices = prune_notices + ([early_notice] if early_notice else [])
        return chosen, "；".join(notices) or None

    def _tune_indexes_verified(self, stmt: Tune, txn: Transaction) -> Result:
        """``TUNE INDEXES ... VERIFY '<workload>'``：代价 A/B 门控与回滚。

        "Breaking It Down" (PVLDB 17(12)) 与 QPR-detection 的方法论落到
        调优动作本身：先在同一只读 workload 上用绑定器算总估计代价
        ``Σ plan.estimated.total``（确定性，不受机器噪声影响），执行
        ``TUNE INDEXES`` 后再算一次；若代价退化超过 5%（例如误删了正在
        服务的非约束索引），把本次所有非约束索引变更回滚到调优前快照。
        ``REPORT`` 落盘逐条前后代价供核查。
        """
        import json
        from pathlib import Path as _Path

        queries = self._load_readonly_workload(stmt.verify_path)
        # UTune / workload-drift 不确定性提示：若 VERIFY 用的只读 workload 与
        # 当前执行窗口观测到的查询模板显著漂移（JSD ≥ 0.30），这次 A/B 的
        # 结论对真实负载代表性不足；STRICT DRIFT 下拒绝，否则给 notice 提醒。
        verify_select = self._sql_template_distribution([sql for sql, _ in queries])
        current_select = self._sql_template_distribution(
            [sql for sql in self._workload_log if sql.lstrip().upper().startswith("SELECT")]
        )
        drift_notice = None
        if verify_select and current_select:
            drift = self._jensen_shannon(verify_select, current_select)
            if drift >= 0.30:
                detail = (
                    f"SQL 模板分布 JSD={drift:.4f} ≥ 0.30，A/B 结论不代表真实负载"
                )
                hint = "先执行该 workload 的语句或重新 CAPTURE WORKLOAD，再运行 TUNE"
                if stmt.strict_drift:
                    raise NotSupportedError(
                        "VERIFY workload 与当前执行窗口显著漂移",
                        detail=detail,
                        hint=hint,
                    )
                drift_notice = f"注意：VERIFY workload 与当前窗口显著漂移（{detail}）；{hint}"
        before_list = self._workload_plan_cost(queries)
        before_cost = sum(before_list)

        selected = None
        early_notice = None
        if stmt.budget is not None:
            tables = (
                [self._catalog.get_table(stmt.table)]
                if stmt.table
                else sorted(
                    self._catalog.list_tables(), key=lambda t: t.name.lower()
                )
            )
            chosen, early_notice = self._greedy_index_candidates(
                queries, tables, stmt.budget, stmt.tolerance
            )
            selected = set(chosen)

        # 只快照非约束索引：TUNE INDEXES 不碰 PRIMARY/UNIQUE 约束索引
        snapshot = {
            table.name.lower(): {
                idx.name.lower(): (idx.name, idx.columns, idx.unique)
                for idx in table.indexes.values()
                if idx.constraint_kind is None
            }
            for table in self._catalog.list_tables()
        }
        workload_snapshot = (
            deepcopy(self._workload),
            deepcopy(self._workload_pairs),
            deepcopy(self._workload_eq_range),
        )
        result = self._tune_indexes(stmt, txn, selected=selected)
        after_list = self._workload_plan_cost(queries)
        after_cost = sum(after_list)
        regressed = before_cost > 0 and after_cost > before_cost * 1.05
        rows = list(result.rows)
        rolled_back: list[str] = []
        if regressed:
            # 回滚时把被消费的 workload 信号一并还原，避免后续 TUNE 误以为已处理
            self._workload, self._workload_pairs = (
                deepcopy(workload_snapshot[0]),
                deepcopy(workload_snapshot[1]),
            )
            self._workload_eq_range = deepcopy(workload_snapshot[2])
            for table in self._catalog.list_tables():
                key = table.name.lower()
                old = snapshot.get(key, {})
                now = {
                    idx.name.lower(): idx
                    for idx in table.indexes.values()
                    if idx.constraint_kind is None
                }
                for name, idx in now.items():
                    if name not in old:
                        self._drop_index(DropIndex(name=idx.name), txn)
                        rolled_back.append(f"回滚建索引：{table.name}.{idx.name}")
                for name, (idx_name, columns, unique) in old.items():
                    if name not in now:
                        self._create_index(
                            CreateIndex(
                                name=idx_name,
                                table=table.name,
                                columns=list(columns),
                                unique=unique,
                            ),
                            txn,
                        )
                        rolled_back.append(f"回滚删索引：{table.name}.{idx_name}")
            rows.extend((name,) for name in rolled_back)
        if stmt.report_path is not None:
            with _Path(stmt.report_path).open("w", encoding="utf-8") as fh:
                for (sql, _q), b, a in zip(queries, before_list, after_list):
                    fh.write(
                        json.dumps(
                            {
                                "sql": sql,
                                "before_cost": round(b, 4),
                                "after_cost": round(a, 4),
                            },
                            ensure_ascii=False,
                        )
                        + "\n"
                    )
        verdict = (
            f"退化已回滚 {len(rolled_back)} 项"
            if regressed
            else "保留"
        )
        self._tuning_history.append(
            {
                "workload": stmt.verify_path or "",
                "before": before_cost,
                "after": after_cost,
                "verdict": verdict,
                "applied": ", ".join(
                    str(r[0])
                    for r in result.rows
                    if not str(r[0]).startswith(("跳过：", "删除："))
                ),
                "rolled_back": ", ".join(rolled_back),
            }
        )
        if len(self._tuning_history) > 100:
            del self._tuning_history[0]
        return Result(
            rows=rows,
            columns=result.columns,
            tag=(
                f"{result.tag}；A/B 估计代价 {before_cost:.1f} → {after_cost:.1f}"
                f"（{verdict}）"
            ),
            notice="；".join(x for x in (drift_notice, early_notice) if x) or None,
        )

    def _load_readonly_workload(self, path: str) -> list[tuple[str, Query]]:
        """读入 CAPTURE 格式的 workload JSONL，只接受只读 SELECT 语句。"""
        import json
        from pathlib import Path as _Path

        queries: list[tuple[str, Query]] = []
        for line in _Path(path).read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            sql = json.loads(line)["sql"]
            parsed = parse_sql(sql)[0]
            if not isinstance(parsed, Query):
                raise NotSupportedError(
                    "VERIFY workload 只接受只读 SELECT 语句",
                    detail=f"遇到 {type(parsed).__name__}：{sql[:60]}",
                    hint="先过滤出只读查询再比较调优前后代价",
                )
            queries.append((sql, parsed))
        return queries

    def _workload_plan_cost(self, queries: list[tuple[str, Query]]) -> list[float]:
        """对每条查询绑定当前目录并取根计划节点估计代价（rows+cpu）。"""
        return [self.binder.bind_query(q)[0].estimated.total for _sql, q in queries]

    def _tune_statistics(self, stmt: Tune, txn: Transaction) -> Result:
        """``TUNE STATISTICS [FOR table] [INVALIDATE FEEDBACK]``：统计维护。

        UTune 式不确定性感知的最后一环：``SHOW PLAN REGRESSIONS`` 与
        ``TUNE INDEXES`` 都会指出"统计过期，先 ANALYZE"，此前需人工执行；
        这里按同一新鲜度判据只重采未采集/过期的表，新鲜表跳过，避免全库
        ANALYZE 的 IO 放大。重采顺带刷新 ``pair_ndv`` 列对统计；
        ``INVALIDATE FEEDBACK`` 另清空目标表的 EMA 反馈（分布大变时旧观测
        不再可信，与 ``TRUNCATE/CLUSTER`` 的既有失效契约一致）。
        """
        tables = []
        if stmt.table is not None:
            tables = [self._catalog.get_table(stmt.table)]
        else:
            tables = sorted(
                self._catalog.list_tables(), key=lambda t: t.name.lower()
            )
        rows: list[tuple] = []
        refreshed = 0
        for table in tables:
            # 与 _tune_indexes / _autostats_touch 同一新鲜度判据：
            # 未采集，或自上次 ANALYZE 改动 ≥ max(50, 10%×统计行数)。
            base = table.stats_rows
            churn = table.rows_modified_since_analyze
            if base < 0:
                reason = "统计未采集"
                stale = True
            elif churn >= max(50, int(base * 0.10)):
                reason = f"统计过期（churn {churn}/{base}）"
                stale = True
            else:
                reason = "统计新鲜"
                stale = False
            if not stale:
                rows.append((table.name, reason, "跳过"))
                continue
            self._analyze(Analyze(table.name), txn)
            rows.append((table.name, reason, "已重采"))
            refreshed += 1
        if stmt.invalidate_feedback:
            # ANALYZE 之后清反馈：让下一轮估计只依赖新统计，不夹带旧观测
            for table in tables:
                self._catalog.feedback.invalidate_table(table.name)
            rows = [
                (row[0], row[1], row[2], "已清空") for row in rows
            ]
        columns = [
            ColumnMeta("table", TypeSpec(DataType.TEXT)),
            ColumnMeta("reason", TypeSpec(DataType.TEXT)),
            ColumnMeta("action", TypeSpec(DataType.TEXT)),
        ]
        tag = (
            f"TUNE STATISTICS: {refreshed} 张表已重采，"
            f"{len(tables) - refreshed} 张跳过"
        )
        if stmt.invalidate_feedback:
            columns.append(ColumnMeta("feedback", TypeSpec(DataType.TEXT)))
            tag += f"；反馈已清空 {len(tables)} 张表"
        return Result(
            rows=rows,
            columns=columns,
            tag=tag,
        )

    def _tune_cluster(self, stmt: Tune, txn: Transaction) -> Result:
        tables = []
        if stmt.table is not None:
            tables = [self._catalog.get_table(stmt.table)]
        else:
            tables = sorted(
                self._catalog.list_tables(), key=lambda t: t.name.lower()
            )
        applied: list[str] = []
        for table in tables:
            for column in self._cluster_suggestion_columns(table):
                self._cluster(
                    Cluster(table=table.name, columns=[column]),
                    txn,
                )
                applied.append(f"{table.name} ({column})")
        return Result(
            rows=[(name,) for name in applied],
            columns=[ColumnMeta("clustered", TypeSpec(DataType.TEXT))],
            tag=f"TUNE CLUSTER: {len(applied)} 张表已重排",
        )

    def _show_cluster_suggestions(self, stmt: ShowClusterSuggestion) -> Result:
        """``SHOW CLUSTER SUGGESTIONS [FOR table]``：聚集度反馈驱动。

        对谓词高频命中的数值列检查页级 zone map 聚集度：页内 zone 平均
        宽度 / 全表值域跨度 > 0.5 说明行在该列上散落（乱序插入/更新打散），
        建议 ``CLUSTER table (col)`` 重排——PACMMOD 2026 workload-aware
        incremental reclustering 的一次性全量版本。信号两类：范围谓词命中
        与等值高频命中（eq ≥ 3：连接键/点查列——连接键散落时按连接键聚集
        两侧都受益）。
        """
        tables = []
        if stmt.table is not None:
            tables = [self._catalog.get_table(stmt.table)]
        else:
            tables = sorted(
                self._catalog.list_tables(), key=lambda t: t.name.lower()
            )
        rows: list[tuple] = []
        for table in tables:
            workload = self._workload.get(table.name.lower(), {})
            for column in self._cluster_suggestion_columns(table):
                counts = workload.get(column, {"range": 0, "eq": 0})
                rows.append(
                    (
                        table.name,
                        column,
                        f"eq={counts['eq']} range={counts['range']}",
                        f"CLUSTER {table.name} ({column})",
                    )
                )
        return Result(
            rows=rows,
            columns=[
                ColumnMeta("table", TypeSpec(DataType.TEXT)),
                ColumnMeta("column", TypeSpec(DataType.TEXT)),
                ColumnMeta("hits", TypeSpec(DataType.TEXT)),
                ColumnMeta("suggestion", TypeSpec(DataType.TEXT)),
            ],
        )

    def _cluster_suggestion_columns(self, table: TableDef) -> list[str]:
        """聚集度建议列：谓词高频命中且页 zone 平均宽度/值域跨度 > 0.5。

        两类信号：范围谓词命中（range > 0）或等值高频命中（eq ≥ 3——连接键
        与点查列；连接键散落时哈希连接构建侧缓存局部性差，按连接键聚集
        两侧都受益，PACMMOD 2026 workload-aware reclustering 的连接场景）。
        """
        cols = self._workload.get(table.name.lower(), {})
        entry = self._ndv_stats.get(table.name.lower())
        fp = entry.get("fp") if entry is not None else None
        if fp is None or not entry.get("valid"):
            return []
        out: list[str] = []
        for column, counts in cols.items():
            if counts["range"] <= 0 and counts["eq"] < 3:
                continue
            zones = [
                page_zones[column]
                for page_zones in fp.sealed_zones.values()
                if column in page_zones
            ]
            if len(zones) < 4:
                continue
            try:
                widths = [hi - lo for lo, hi in zones]
                span = max(hi for _lo, hi in zones) - min(
                    lo for lo, _hi in zones
                )
            except TypeError:
                continue  # 非数值列（TEXT）的 zone 宽度不好定义，跳过
            if span <= 0:
                continue
            if sum(widths) / len(widths) / span > 0.5:
                out.append(column)
        return out

    def _show_statistics(self, stmt: ShowStatistics) -> Result:
        has_history = stmt.catalog_version is not None or stmt.catalog_time is not None
        version = self._history_version(stmt.catalog_version, stmt.catalog_time)
        notice = ""
        if not has_history:
            if stmt.table is None:
                tables = sorted(self._catalog.list_tables(), key=lambda t: t.name)
            else:
                tables = [self._catalog.get_table(stmt.table)]
        elif version is None:
            if stmt.table is not None:
                raise TableNotFoundError(
                    f"表 {stmt.table!r} 在 {stmt.catalog_time!r} 及之前不存在",
                    hint="用 SHOW CATALOG VERSIONS 查 created_at",
                )
            tables = []
            notice = f"{stmt.catalog_time!r} 早于第一个 catalog 版本，没有统计"
        else:
            if stmt.table is None:
                tables = self._catalog.tables_at(version)
            else:
                found = self._catalog.table_at(version, stmt.table)
                if found is None:
                    raise TableNotFoundError(
                        f"表 {stmt.table!r} 在 catalog 版本 {version} 不存在",
                        hint="用 SHOW TABLES AT CATALOG VERSION n 查该版本的表",
                    )
                tables = [found]
            notice = f"按目录版本 {version} 读取列统计；不代表旧数据页的当前内容"
        rows = []
        for table in tables:
            for column in table.columns:
                stats = table.column_stats.get(column.name)
                rows.append(
                    (
                        table.name,
                        column.name,
                        table.stats_rows,
                        stats.n_distinct if stats is not None else 0,
                        stats.null_frac if stats is not None else 0.0,
                        "" if stats is None or stats.min_value is None else str(stats.min_value),
                        "" if stats is None or stats.max_value is None else str(stats.max_value),
                        len(stats.histogram) if stats is not None else 0,
                        table.stats_sample_rows,
                    )
                )
        return Result(
            columns=[
                ColumnMeta("table", TypeSpec(DataType.TEXT)),
                ColumnMeta("column", TypeSpec(DataType.TEXT)),
                ColumnMeta("rows", TypeSpec(DataType.BIGINT)),
                ColumnMeta("n_distinct", TypeSpec(DataType.BIGINT)),
                ColumnMeta("null_frac", TypeSpec(DataType.FLOAT)),
                ColumnMeta("min", TypeSpec(DataType.TEXT)),
                ColumnMeta("max", TypeSpec(DataType.TEXT)),
                ColumnMeta("buckets", TypeSpec(DataType.BIGINT)),
                ColumnMeta("sample_rows", TypeSpec(DataType.BIGINT)),
            ],
            rows=rows,
            tag=f"STATISTICS {len(rows)}",
            notice=notice,
        )

    def _show_commit_log(self, stmt: ShowCommitLog) -> Result:
        from ..errors import BinderError

        if stmt.limit is not None and stmt.limit < 0:
            raise BinderError(
                "SHOW COMMIT LOG LIMIT 必须是非负整数",
                hint="LIMIT 0 返回空结果；省略 LIMIT 查看全部",
            )
        from_lsn = None
        to_lsn = None
        if stmt.from_time is not None or stmt.to_time is not None:
            if self._commit_clock is None:
                raise NotSupportedError(
                    "当前执行器没有接入提交账本，无法按时间过滤提交日志",
                    detail="SHOW COMMIT LOG BETWEEN 需要把时间解析成提交 LSN",
                    hint="去掉 BETWEEN，或用 Database 打开的连接执行",
                )
            from_lsn = int(self._commit_clock(stmt.from_time))
            to_lsn = int(self._commit_clock(stmt.to_time))
            if from_lsn > to_lsn:
                raise BinderError(
                    "SHOW COMMIT LOG BETWEEN 的起点晚于终点",
                    detail=f"起点 LSN={from_lsn}，终点 LSN={to_lsn}",
                    hint="把两个时间字面量对调，或缩小范围",
                )
        entries = list(self._txns.commit_log_with_time(None))
        if from_lsn is not None and to_lsn is not None:
            entries = [
                item for item in entries if from_lsn <= item[1] <= to_lsn
            ]
        if stmt.limit is not None:
            # 与原来的 ``SHOW COMMIT LOG LIMIT n`` 一致：取**最近** n 条，
            # 不是最老 n 条。LIMIT 0 显式返回空。
            entries = [] if stmt.limit == 0 else entries[-stmt.limit :]
        rows = [
            (xid, lsn, format_commit_time(stamp))
            for xid, lsn, stamp in entries
        ]
        return Result(
            columns=[
                ColumnMeta("xid", TypeSpec(DataType.BIGINT)),
                ColumnMeta("commit_lsn", TypeSpec(DataType.BIGINT)),
                ColumnMeta("commit_time", TypeSpec(DataType.TEXT)),
            ],
            rows=rows,
            tag=f"COMMITS {len(rows)}",
            notice=(
                "commit_time 是 UTC 的提交时刻，可直接用于 "
                "AS OF SYSTEM TIME '<时间>'；unknown 表示该条早于账本 v2"
            ),
        )

    def _show_history_window(self, stmt: ShowHistoryWindow) -> Result:
        if self._history is None:
            raise NotSupportedError(
                "当前执行器没有接入历史读窗口",
                detail="SHOW HISTORY WINDOW 需要 checkpoint / VACUUM / DDL 水位",
                hint="通过 Database 打开数据库后再查询",
            )
        entries = self._txns.commit_log_with_time()
        latest = max((lsn for _xid, lsn, _stamp in entries), default=None)
        stamps = [stamp for _xid, _lsn, stamp in entries if stamp]
        earliest_time = format_commit_time(min(stamps)) if stamps else "unknown"
        latest_time = format_commit_time(max(stamps)) if stamps else "unknown"
        checkpoint = self._history.checkpoint_lsn
        floor = self._history.floor_lsn
        rows = [
            (
                checkpoint,
                floor,
                latest,
                len(entries),
                earliest_time,
                latest_time,
            )
        ]
        return Result(
            columns=[
                ColumnMeta("checkpoint_lsn", TypeSpec(DataType.BIGINT)),
                ColumnMeta("floor_lsn", TypeSpec(DataType.BIGINT)),
                ColumnMeta("latest_commit_lsn", TypeSpec(DataType.BIGINT)),
                ColumnMeta("commits", TypeSpec(DataType.BIGINT)),
                ColumnMeta("earliest_commit_time", TypeSpec(DataType.TEXT)),
                ColumnMeta("latest_commit_time", TypeSpec(DataType.TEXT)),
            ],
            rows=rows,
            tag="HISTORY WINDOW",
            notice=(
                "LSN 窗口是 [floor_lsn, latest_commit_lsn]；时间窗口是 "
                "[earliest_commit_time, latest_commit_time]，unknown 表示账本里"
                "还没有可用的提交时刻"
            ),
        )

    def _show_columns(self, stmt: ShowColumns) -> Result:
        if stmt.catalog_time is not None:
            version = self._catalog_version_at_time(stmt.catalog_time)
            if version is None:
                raise TableNotFoundError(
                    f"表 {stmt.table!r} 在 {stmt.catalog_time!r} 及之前不存在",
                    hint="时间不早于本库第一个 catalog 版本；用 SHOW CATALOG VERSIONS 查 created_at",
                )
            table = self._catalog.table_at(version, stmt.table)
            if table is None:
                raise TableNotFoundError(
                    f"表 {stmt.table!r} 在 {stmt.catalog_time!r} 对应的版本 {version} 不存在",
                    hint="该时间点是其他表的 schema 版本；用 SHOW CATALOG VERSIONS 查版本历史",
                )
        elif stmt.catalog_version is None:
            table = self._catalog.get_table(stmt.table)
        else:
            table = self._catalog.table_at(stmt.catalog_version, stmt.table)
            if table is None:
                floor = self._catalog.history_floor_version
                if stmt.catalog_version < floor:
                    raise TableNotFoundError(
                        f"catalog 版本 {stmt.catalog_version} 已被裁剪",
                        detail=(
                            f"当前保留窗口是 {floor}..{self._catalog.catalog_version}"
                            f"（生效上限 {self._catalog.history_limit} 版）"
                        ),
                        hint=(
                            "查 SHOW STORAGE 的 catalog_history_floor_version 看水位；"
                            "要保留更老版本就调大 --catalog-history-limit/--catalog-history-bytes"
                        ),
                    )
                raise TableNotFoundError(
                    f"表 {stmt.table!r} 在 catalog 版本 {stmt.catalog_version} 不存在",
                    hint="用 SHOW CATALOG VERSIONS 查可用版本；版本号从 1 开始",
                )
        rows = [
            (
                column.name,
                column.type.name,
                "YES" if column.nullable else "NO",
                "YES" if column.primary_key else "NO",
                "" if column.default is None else repr(column.default),
            )
            for column in table.columns
        ]
        return Result(
            columns=[
                ColumnMeta("column", TypeSpec(DataType.TEXT)),
                ColumnMeta("type", TypeSpec(DataType.TEXT)),
                ColumnMeta("nullable", TypeSpec(DataType.TEXT)),
                ColumnMeta("primary_key", TypeSpec(DataType.TEXT)),
                ColumnMeta("default", TypeSpec(DataType.TEXT)),
            ],
            rows=rows,
            tag=f"COLUMNS {len(rows)}",
        )

    def _show_catalog_diff(self, stmt: ShowCatalogDiff) -> Result:
        """两版 catalog 的 schema 差异；只比 DDL 形状。"""
        current = int(self._catalog.catalog_version)
        base = current if stmt.base_version is None else int(stmt.base_version)
        target = current if stmt.target_version is None else int(stmt.target_version)
        floor = int(self._catalog.history_floor_version)
        for label, version in (("起点", base), ("终点", target)):
            if version < 0:
                raise BinderError(
                    f"SHOW CATALOG DIFF 的{label}版本不能为负数",
                    hint="版本号用 SHOW CATALOG VERSIONS 查看；HEAD 表示当前版本",
                )
            if not self._catalog.version_exists(version):
                raise BinderError(
                    f"SHOW CATALOG DIFF 的{label}版本 {version} 不在可读窗口内",
                    detail=(
                        f"可读窗口是 [{floor}, {current}]；"
                        "更早的版本已被裁剪水位回收"
                    ),
                    hint="用 SHOW CATALOG VERSIONS 确认版本号，或调大 catalog_history_limit",
                )
        base_tables = self._catalog.tables_at(base)
        base_views = self._catalog.views_at(base)
        target_tables = self._catalog.tables_at(target)
        target_views = self._catalog.views_at(target)
        if stmt.as_migration:
            statements = render_migration(
                base_tables, base_views, target_tables, target_views
            )
            manual = sum(
                1 for line in statements if line.startswith(MANUAL_PREFIX)
            )
            review = sum(
                1 for line in statements if line.startswith(REVIEW_PREFIX)
            )
            return Result(
                columns=[ColumnMeta("statement", TypeSpec(DataType.TEXT))],
                rows=[(line,) for line in statements],
                tag=f"CATALOG MIGRATION {base} -> {target} ({len(statements)})",
                notice=(
                    f"其中 {manual} 行必须人工处理、{review} 行需要人工确认；"
                    "脚本只生成当前支持的 DDL 形态，不猜语法"
                    if manual or review
                    else "脚本只生成当前支持的 DDL 形态，不猜语法"
                ),
            )
        rows = diff_catalogs(base_tables, base_views, target_tables, target_views)
        return Result(
            columns=[
                ColumnMeta("object_kind", TypeSpec(DataType.TEXT)),
                ColumnMeta("object_name", TypeSpec(DataType.TEXT)),
                ColumnMeta("change", TypeSpec(DataType.TEXT)),
                ColumnMeta("detail", TypeSpec(DataType.TEXT)),
            ],
            rows=rows,
            tag=f"CATALOG DIFF {base} -> {target} ({len(rows)})",
            notice=(
                "两版 schema 相同"
                if not rows
                else (
                    "只比 DDL 形状：ANALYZE / TRUNCATE / REINDEX 改写的页号与统计不算差异"
                )
            ),
        )

    def _show_catalog_versions(self, stmt: ShowCatalogVersions) -> Result:
        if stmt.limit is not None and stmt.limit < 0:
            raise BinderError(
                "SHOW CATALOG VERSIONS LIMIT 必须是非负整数",
                hint="LIMIT 0 返回空结果；LIMIT ALL 查看窗口内全部版本",
            )
        floor = self._catalog.history_floor_version
        total = max(0, self._catalog.catalog_version - floor + 1)
        defaulted = not stmt.all_versions and stmt.limit is None
        if stmt.all_versions:
            limit: Optional[int] = None
        elif stmt.limit is not None:
            limit = stmt.limit
        else:
            limit = DEFAULT_SHOW_VERSIONS
        history = (
            self._catalog.history(limit) if limit is not None else self._catalog.history()
        )
        rows = [
            (
                item["catalog_version"],
                ", ".join(table["name"] for table in item["tables"]),
                ", ".join(view["name"] for view in item["views"]),
                len(item["tables"]) + len(item["views"]),
                int(item.get("pages", 0) or 0),
                int(item.get("pages", 0) or 0) * PAGE_SIZE,
                item.get("created_at", ""),
            )
            for item in history
        ]
        return Result(
            columns=[
                ColumnMeta("catalog_version", TypeSpec(DataType.INT)),
                ColumnMeta("tables", TypeSpec(DataType.TEXT)),
                ColumnMeta("views", TypeSpec(DataType.TEXT)),
                ColumnMeta("objects", TypeSpec(DataType.INT)),
                ColumnMeta("pages", TypeSpec(DataType.INT)),
                ColumnMeta("bytes", TypeSpec(DataType.BIGINT)),
                ColumnMeta("created_at", TypeSpec(DataType.TEXT)),
            ],
            rows=rows,
            tag=(
                f"CATALOG VERSIONS {len(rows)} of {total}"
                if defaulted and len(rows) < total
                else f"CATALOG VERSIONS {len(rows)}"
            ),
            notice=(
                (
                    f"默认只显示最近 {DEFAULT_SHOW_VERSIONS} 个版本；"
                    "要更多用 LIMIT n，要全部用 LIMIT ALL"
                    "（每行都要解压那一版目录，代价与版本数×表数成正比）"
                )
                if defaulted and len(rows) < total
                else ""
            ),
        )

    @staticmethod
    def _walk_plan(node: PlanNode):
        yield node
        for child in node.children():
            yield from Executor._walk_plan(child)

    def _explain_robust(self, stmt: Explain) -> Result:
        """``EXPLAIN ROBUST <query>``：PAR²QO 式选择率敏感性画像（只读）。

        在均衡探测点 ``[0.25, 0.5, 1, 2, 4]`` 缩放谓词选择率，重新绑定同一
        查询并记录每点估计代价、计划形状与访问路径；最大代价遗憾比
        ``max/min`` 超过 1.5 判"敏感"，提示该计划对统计误差不稳。只探测不执行。
        """
        if stmt.analyze:
            raise NotSupportedError(
                "EXPLAIN ROBUST 不能与 ANALYZE 同用",
                hint="用 EXPLAIN ROBUST <SELECT ...> 做只读敏感性画像",
            )
        if not isinstance(stmt.statement, Query):
            raise NotSupportedError(
                "EXPLAIN ROBUST 只支持 SELECT 查询",
                detail=f"遇到 {type(stmt.statement).__name__}",
            )
        points = (0.25, 0.5, 1.0, 2.0, 4.0)
        rows: list[tuple] = []
        try:
            for scale in points:
                self._catalog._selectivity_scale = scale
                plan, _cols = self.binder.bind_query(stmt.statement)
                nodes = list(self._walk_plan(plan))
                shape = "->".join(type(n).__name__ for n in nodes)
                indexes = sorted({
                    str(getattr(n, "index_name", ""))
                    for n in nodes
                    if getattr(n, "index_name", None)
                })
                rows.append(
                    (
                        scale,
                        f"{plan.estimated.total:.1f}",
                        shape,
                        ", ".join(indexes) or "-",
                        "",
                    )
                )
        finally:
            self._catalog._selectivity_scale = 1.0
        costs = [float(r[1]) for r in rows]
        best, worst = min(costs), max(costs)
        regret = worst / best if best > 0 else 1.0
        verdict = "稳定" if regret <= 1.5 else "敏感"
        rows = [(r[0], r[1], r[2], r[3], verdict) for r in rows]
        return Result(
            rows=rows,
            columns=[
                ColumnMeta("scale", TypeSpec(DataType.FLOAT)),
                ColumnMeta("estimated_cost", TypeSpec(DataType.TEXT)),
                ColumnMeta("plan_shape", TypeSpec(DataType.TEXT)),
                ColumnMeta("indexes", TypeSpec(DataType.TEXT)),
                ColumnMeta("verdict", TypeSpec(DataType.TEXT)),
            ],
            tag=(
                f"EXPLAIN ROBUST: {len(points)} 个选择率探测点，"
                f"代价 {best:.1f}~{worst:.1f}，遗憾比 {regret:.2f}x（{verdict}）"
            ),
        )

    def _explain(self, stmt: Explain) -> Result:
        if stmt.robust:
            return self._explain_robust(stmt)
        inner = stmt.statement
        if isinstance(inner, Query):
            context = self._hbo_context_for(inner)
            self._catalog.feedback.set_hbo_context(*context)
            try:
                plan, cols = self.binder.bind_query(inner)
                self._apply_hbo_to_plan(plan, self._catalog.feedback.hbo_lookup())
            finally:
                self._catalog.feedback.clear_hbo_context()
            if stmt.analyze:
                assert self._txn is not None
                profile: dict[int, list] = {}
                self._profile = profile
                self._profile_pruned = {}
                self._active_ctes = dict(self.binder.ctes)
                started = time.perf_counter()
                count = 0
                try:
                    for _row in self._execute(plan, self._txn):
                        count += 1
                finally:
                    pruned = self._profile_pruned
                    self._profile = None
                    self._profile_pruned = {}
                    self._active_ctes = {}
                    elapsed = (time.perf_counter() - started) * 1000
                    self._record_feedback(plan, profile)
                    self._record_ndv_feedback(plan, profile)
                    self._record_join_feedback(plan, profile)
                    self._record_cost_calibration(plan, profile)
                    self._record_hbo(context, plan, profile)
                    # 计划回归检测（QPR-detection 式）：按计划形状记执行样本
                    self._note_plan_sample(self._plan_fingerprint(plan), elapsed)
                cal = {
                    name: self._catalog.feedback.op_cost_factor(name)
                    for name in _plan_node_names(plan)
                }
                lines = list(
                    _describe_plan(plan, profile=profile, pruned=pruned, calibration=cal)
                )
                lines.extend(_plan_quality_warnings(plan, profile))
                lines.extend(_plan_order_inversion_warnings(plan, profile))
                if self._hash_spill_events:
                    lines.append(
                        f"Spill: Grace hash join 分区={HASH_JOIN_SPILL_PARTITIONS}"
                        f"（落盘事件 {self._hash_spill_events}）"
                    )
                lines.append(
                    f"Execution: {elapsed:.2f} ms, {count} rows"
                )
            else:
                lines = list(_describe_plan(plan))
            text = "\n".join(lines)
            return Result(
                columns=[ColumnMeta("plan", TypeSpec(DataType.TEXT))],
                rows=[(line,) for line in lines],
                tag="EXPLAIN",
                notice=text,
            )
        return Result(
            columns=[ColumnMeta("plan", TypeSpec(DataType.TEXT))],
            rows=[(f"{type(inner).__name__}（该语句没有可展示的查询计划）",)],
            tag="EXPLAIN",
        )

    # ------------------------------------------------------------------
    # DML
    # ------------------------------------------------------------------

    def _insert(self, stmt: Insert, txn: Transaction) -> Result:
        self._mv_guard(stmt.table, "INSERT")
        table = self._catalog.get_table(stmt.table)
        self._mv_pending = self._mv_insert_pending(stmt, table)
        self._snapshot_table_state(table, txn)
        before = self._catalog_structure_fingerprint()
        heap = HeapFile(self._bp, table, self._txns)
        if stmt.query is not None:
            return self._insert_select(stmt, table, heap, txn, before)
        if stmt.ctes:
            # 即使 VALUES 不读表，CTE 里的 SQL 也必须被解析/绑定，不能静默跳过
            self.binder.bind_ctes(stmt.ctes)
            self._active_ctes = dict(self.binder.ctes)
        else:
            self._active_ctes = {}

        empty_schema = Schema([])
        schema = Schema(
            [SchemaColumn(table.name, c.name, c.type) for c in table.columns]
        )
        ret_fns, ret_cols = self.binder.bind_returning(stmt.returning, schema)
        conflict_index = self._resolve_conflict_index(table, stmt)
        assignment_fns = (
            self._compile_conflict_assignments(table, stmt.on_conflict_update)
            if stmt.on_conflict_update
            else []
        )
        conflict_where_fn = None
        if stmt.on_conflict_where is not None:
            conflict_where_fn, _ = self.binder.compile(
                stmt.on_conflict_where,
                self._conflict_schema(table),
                allow_agg=False,
            )
        returned: list[tuple] = []
        count = 0
        updated_rids: set[RID] = set()

        if stmt.default_values:
            prepared = self._prepare_values(
                table, None, [column.default for column in table.columns]
            )
            delta, returning_row = self._insert_row(
                table,
                heap,
                txn,
                prepared,
                do_nothing=stmt.on_conflict_nothing,
                on_conflict_update=stmt.on_conflict_update,
                conflict_index=conflict_index,
                assignment_fns=assignment_fns,
                conflict_where_fn=conflict_where_fn,
                ret_fns=ret_fns,
                updated_rids=updated_rids,
            )
            count += delta
            if returning_row is not None:
                returned.append(returning_row)
        else:
            for row_exprs in stmt.rows:
                values: list[Any] = []
                for expr in row_exprs:
                    fn, _ = self.binder.compile(expr, empty_schema, allow_agg=False)
                    values.append(fn(EvalContext(())))

                prepared = self._prepare_values(table, stmt.columns, values)
                delta, returning_row = self._insert_row(
                    table,
                    heap,
                    txn,
                    prepared,
                    do_nothing=stmt.on_conflict_nothing,
                    on_conflict_update=stmt.on_conflict_update,
                    conflict_index=conflict_index,
                    assignment_fns=assignment_fns,
                    conflict_where_fn=conflict_where_fn,
                    ret_fns=ret_fns,
                    updated_rids=updated_rids,
                )
                count += delta
                if returning_row is not None:
                    returned.append(returning_row)

        self._persist_if_structure_changed(before, txn)
        self._active_ctes = {}
        self._autostats_touch(table, count)
        return Result(
            columns=ret_cols,
            rows=returned,
            affected=count,
            tag=f"INSERT {count}",
        )

    def _conflict_index_for(
        self, table: TableDef, columns: Optional[list[str]]
    ) -> Optional[IndexDef]:
        """把 ``ON CONFLICT (col, ...)`` 映射到唯一索引。"""
        if columns is None:
            return None
        wanted = list(columns)
        for idx in table.indexes.values():
            if idx.unique and list(idx.columns) == wanted:
                if idx.deferrable:
                    raise NotSupportedError(
                        "可延迟唯一约束不能作为 ON CONFLICT 的仲裁者",
                        hint="PostgreSQL 要求冲突仲裁索引必须是非延迟唯一索引",
                    )
                for name in wanted:
                    table.column_index(name)
                return idx
        raise BinderError(
            "ON CONFLICT 的目标没有匹配的唯一索引",
            detail=f"目标列：{', '.join(wanted)}",
            hint="先在该列组合上建 UNIQUE 索引，或省略冲突目标",
        )

    def _conflict_index_for_constraint(
        self, table: TableDef, name: str
    ) -> IndexDef:
        """把 ``ON CONFLICT ON CONSTRAINT name`` 映射到唯一索引。"""
        wanted = name.lower()
        for idx in table.indexes.values():
            if idx.unique and idx.name.lower() == wanted:
                if idx.deferrable:
                    raise NotSupportedError(
                        "可延迟唯一约束不能作为 ON CONFLICT 的仲裁者",
                        hint="PostgreSQL 要求冲突仲裁索引必须是非延迟唯一索引",
                    )
                return idx
        available = sorted(idx.name for idx in table.indexes.values() if idx.unique)
        raise BinderError(
            "ON CONFLICT ON CONSTRAINT 没找到唯一约束",
            detail=f"约束名：{name}",
            hint=(
                "可用唯一约束：" + ", ".join(available)
                if available
                else "该表没有唯一约束"
            ),
        )

    def _resolve_conflict_index(
        self, table: TableDef, stmt: Insert
    ) -> Optional[IndexDef]:
        """统一解析三种冲突目标：无目标 / 列组合 / 约束名。"""
        if stmt.conflict_constraint is not None:
            return self._conflict_index_for_constraint(
                table, stmt.conflict_constraint
            )
        if stmt.conflict_columns is not None:
            return self._conflict_index_for(table, stmt.conflict_columns)
        if not stmt.on_conflict_nothing and stmt.on_conflict_update is None:
            return None
        unique = [idx for idx in table.indexes.values() if idx.unique]
        if unique and all(idx.deferrable for idx in unique):
            raise NotSupportedError(
                "可延迟唯一约束不能作为 ON CONFLICT 的仲裁者",
                hint="为该表建立非延迟唯一索引，或改用显式冲突目标",
            )
        return None

    def _find_conflict_rid(
        self,
        table: TableDef,
        values: list[Any],
        txn: Transaction,
        conflict_index: Optional[IndexDef] = None,
    ) -> Optional[RID]:
        """返回与插入值冲突的已存在根 RID。"""
        indexes = (
            [conflict_index]
            if conflict_index is not None
            else list(table.indexes.values())
        )
        conflict = self._find_unique_conflict(
            table, values, txn, indexes=indexes
        )
        return conflict[1] if conflict is not None else None

    def _conflict_schema(self, table: TableDef) -> Schema:
        """旧行 + ``excluded`` 行的复合 schema，用于 upsert 赋值/WHERE。

        两套列名相同，因此给 Schema 一个默认 qualifier：未限定列名落到
        目标表（旧行），只有 ``excluded.col`` 才访问待插入行。
        """
        old_cols = [
            SchemaColumn(table.name, c.name, c.type) for c in table.columns
        ]
        excluded_cols = [
            SchemaColumn("excluded", c.name, c.type) for c in table.columns
        ]
        return Schema(old_cols + excluded_cols, default_qualifier=table.name)

    def _compile_assignment(
        self, table: TableDef, index: int, expr: Expr, schema: Schema
    ) -> Any:
        """编译 UPDATE / ON CONFLICT 的赋值；DEFAULT 直接取目录中的列默认值。"""
        if isinstance(expr, DefaultValue):
            value = table.columns[index].default
            return lambda _ctx, captured=value: captured
        fn, _ = self.binder.compile(expr, schema, allow_agg=False)
        return fn

    def _compile_conflict_assignments(
        self,
        table: TableDef,
        assignments: Optional[list[tuple[str, Expr]]],
    ) -> list[tuple[int, Any]]:
        if assignments is None:
            return []
        schema = self._conflict_schema(table)
        compiled: list[tuple[int, Any]] = []
        for name, expr in assignments:
            index = table.column_index(name)
            compiled.append(
                (index, self._compile_assignment(table, index, expr, schema))
            )
        return compiled

    def _apply_conflict_update(
        self,
        table: TableDef,
        heap: HeapFile,
        txn: Transaction,
        rid: RID,
        old_values: list[Any],
        excluded_values: list[Any],
        assignment_fns: list[tuple[int, Any]],
    ) -> list[Any]:
        old_tuple = tuple(old_values)
        # 赋值表达式可以引用旧行（默认 qualifier）和 excluded.col；
        # 两者在同一个 tuple 里连续排放，列下标由 _conflict_schema 决定。
        ctx = EvalContext(old_tuple + tuple(excluded_values))
        new_values = list(old_tuple)
        for index, fn in assignment_fns:
            new_values[index] = fn(ctx)
        return self._rewrite_row(table, heap, txn, rid, old_tuple, new_values)

    def _rewrite_row(
        self,
        table: TableDef,
        heap: HeapFile,
        txn: Transaction,
        rid: RID,
        old_values: Iterable[Any],
        new_values: list[Any],
        _updating: Optional[set[tuple[str, RID]]] = None,
        *,
        latest: bool = False,
    ) -> list[Any]:
        """UPDATE 与 upsert 共用的行重写入口：校验、维护索引、写堆。

        ``latest=True`` 用于并发 DML 的自动提交 UPDATE：调用方已经在行锁上
        等待并重读过最新已提交版本，写堆也必须按同一版本落地。
        """
        old_tuple = tuple(old_values)
        txn.touched_tables.add(table.name)
        prepared = self._prepare_values(table, None, new_values)
        self._check_checks(table, prepared)
        self._check_foreign_keys(table, prepared, txn)
        updating = _updating if _updating is not None else set()
        ident = (table.name, rid)
        if ident in updating:
            return prepared
        updating.add(ident)
        pending = self._plan_referenced_updates(
            table, old_tuple, prepared, txn, rid, updating
        )

        changed_indexes = [
            idx
            for idx in table.indexes.values()
            if self._key_for(table, idx, old_tuple)
            != self._key_for(table, idx, prepared)
        ]
        # 行锁：改这一行之前独占；随后 `heap.update` 里的版本检查才可靠。
        self._lock_row(table, rid, txn, wait=latest)
        # 键锁：改唯一键时，新旧两个键都要独占（别人可能正插/删同一个键）。
        for idx in changed_indexes:
            self._lock_key(table, idx, self._key_for(table, idx, old_tuple), txn)
            self._lock_key(table, idx, self._key_for(table, idx, prepared), txn)
        for idx in changed_indexes:
            self._check_update_unique(table, idx, old_tuple, prepared, txn, rid)

        heap.update(txn, rid, prepared, ri=latest)
        # 旧版本留在原地等 VACUUM 回收，这里只记一笔死行账（见
        # ``_autovacuum_touch``）。放在重写入口而不是各调用点，级联重写、
        # ON DELETE SET NULL/DEFAULT 也一并记上。
        self._autovacuum_touch(table, 1)

        for idx in changed_indexes:
            tree = self._tree_for(table, idx)
            new_key = self._key_for(table, idx, prepared)
            if new_key is not None:
                # 旧键的索引项不摘（等 VACUUM 回收），但同一 rid 可能已经有一条
                # 同键的陈旧项（键改回原值），重复插会造出 (key, rid) 重复项，
                # 让索引扫描把同一行返回两次。
                if rid not in tree.lookup(txn, new_key):
                    tree.insert(txn, new_key, rid)
                    self._note_index_write(table.name, idx.name)
            idx.root_page = tree.root_page
        self._track_deferred_fk_row(table, rid, txn)
        for child, child_rid, child_old, child_new in pending:
            child_heap = HeapFile(self._bp, child, self._txns)
            self._rewrite_row(
                child,
                child_heap,
                txn,
                child_rid,
                child_old,
                child_new,
                _updating=updating,
            )
        return prepared

    def _plan_referenced_updates(
        self,
        table: TableDef,
        old_values: tuple[Any, ...],
        new_values: list[Any],
        txn: Transaction,
        rid: RID,
        updating: set[tuple[str, RID]],
    ) -> list[tuple[TableDef, RID, list[Any], list[Any]]]:
        """收集被引用键变化影响的行；RESTRICT 立即报错，CASCADE 延后重写。"""
        pending: dict[tuple[str, RID], tuple[TableDef, RID, list[Any], list[Any]]] = {}
        for child in self._catalog.list_tables():
            for fk in child.foreign_keys.values():
                if fk.ref_table != table.name:
                    continue
                if all(
                    old_values[table.column_index(name)]
                    == new_values[table.column_index(name)]
                    for name in fk.ref_columns
                ):
                    continue
                old_key = tuple(
                    old_values[table.column_index(name)]
                    for name in fk.ref_columns
                )
                if any(value is None for value in old_key):
                    continue
                child_heap = HeapFile(self._bp, child, self._txns)
                for child_rid, child_values in self._fk_child_rows(
                    child, fk, old_key, txn, child_heap
                ):
                    child_ident = (child.name, child_rid)
                    if child_ident in updating:
                        continue
                    if fk.on_update not in ("CASCADE", "SET NULL", "SET DEFAULT"):
                        if (
                            fk.on_update == "NO ACTION"
                            and self._fk_is_deferred(fk, txn)
                        ):
                            txn.deferred_ref_checks.add(
                                (child.name, fk.name, old_key)
                            )
                            continue
                        raise ForeignKeyViolationError(
                            f"外键约束 {fk.name!r} 阻止更新被引用行",
                            detail=(
                                f"表 {child.name} 中仍有行引用 "
                                f"{table.name}.{fk.ref_columns} = {old_key}"
                            ),
                            hint="先 DELETE/UPDATE 引用行，或使用 ON UPDATE CASCADE/SET NULL/SET DEFAULT",
                        )
                    entry = pending.get(child_ident)
                    if entry is None:
                        child_new = list(child_values)
                        entry = (child, child_rid, child_values, child_new)
                        pending[child_ident] = entry
                    else:
                        child_new = entry[3]
                    action_columns = (
                        fk.on_update_columns
                        if fk.on_update in ("SET NULL", "SET DEFAULT")
                        else ()
                    ) or fk.columns
                    for local_name, ref_name in zip(fk.columns, fk.ref_columns):
                        index = child.column_index(local_name)
                        if (
                            fk.on_update == "SET NULL"
                            and local_name in action_columns
                        ):
                            child_new[index] = None
                        elif (
                            fk.on_update == "SET DEFAULT"
                            and local_name in action_columns
                        ):
                            child_new[index] = child.columns[index].default
                        else:
                            child_new[index] = new_values[
                                table.column_index(ref_name)
                            ]
        return list(pending.values())

    def _insert_select(
        self, stmt: Insert, table, heap, txn: Transaction, before
    ) -> Result:
        if stmt.ctes:
            plan, out_cols = self.binder.bind_query(
                Query(select=stmt.query, ctes=stmt.ctes)
            )
        else:
            plan, out_cols = self.binder.bind_select(stmt.query)
        target_width = (
            len(stmt.columns) if stmt.columns is not None else len(table.columns)
        )
        if len(out_cols) != target_width:
            raise BinderError(
                "INSERT ... SELECT 的列数与目标列不一致",
                detail=f"SELECT 返回 {len(out_cols)} 列，目标需要 {target_width} 列",
            )

        # 先物化来源：INSERT INTO t SELECT * FROM t 不能边读边写，
        # 否则扫描器会把刚插入的新行也读出来，形成无限增长。
        self._active_ctes = dict(self.binder.ctes) if stmt.ctes else {}
        source_rows = [tuple(row) for row in self._execute(plan, txn)]
        schema = Schema(
            [SchemaColumn(table.name, c.name, c.type) for c in table.columns]
        )
        ret_fns, ret_cols = self.binder.bind_returning(stmt.returning, schema)
        conflict_index = self._resolve_conflict_index(table, stmt)
        assignment_fns = (
            self._compile_conflict_assignments(table, stmt.on_conflict_update)
            if stmt.on_conflict_update
            else []
        )
        conflict_where_fn = None
        if stmt.on_conflict_where is not None:
            conflict_where_fn, _ = self.binder.compile(
                stmt.on_conflict_where,
                self._conflict_schema(table),
                allow_agg=False,
            )
        returned: list[tuple] = []
        count = 0
        updated_rids: set[RID] = set()
        for values in source_rows:
            prepared = self._prepare_values(table, stmt.columns, list(values))
            delta, returning_row = self._insert_row(
                table,
                heap,
                txn,
                prepared,
                do_nothing=stmt.on_conflict_nothing,
                on_conflict_update=stmt.on_conflict_update,
                conflict_index=conflict_index,
                assignment_fns=assignment_fns,
                conflict_where_fn=conflict_where_fn,
                ret_fns=ret_fns,
                updated_rids=updated_rids,
            )
            count += delta
            if returning_row is not None:
                returned.append(returning_row)

        self._persist_if_structure_changed(before, txn)
        self._active_ctes = {}
        self._autostats_touch(table, count)
        return Result(
            columns=ret_cols,
            rows=returned,
            affected=count,
            tag=f"INSERT {count}",
        )

    def _insert_row(
        self,
        table: TableDef,
        heap: HeapFile,
        txn: Transaction,
        prepared: list[Any],
        *,
        do_nothing: bool,
        on_conflict_update: bool,
        conflict_index: Optional[IndexDef],
        assignment_fns: list[tuple[int, Any]],
        conflict_where_fn: Optional[Any],
        ret_fns: list[Any],
        updated_rids: Optional[set[RID]] = None,
    ) -> tuple[int, Optional[tuple]]:
        """统一写入一条 INSERT 候选行。

        所有 INSERT（VALUES / SELECT）都必须经过这里，避免两条路径在
        NOT NULL、唯一索引和 ON CONFLICT 处理上各自漂移。
        返回 (affected_delta, returning_row)；DO NOTHING 跳过时返回 (0, None)。
        """
        if do_nothing:
            # 有冲突目标时只跳过该索引上的冲突；其它唯一索引仍必须报错。
            # 没有目标时保持 PostgreSQL 的"任意唯一冲突都跳过"语义。
            if conflict_index is not None:
                conflict = self._find_unique_conflict(
                    table, prepared, txn, indexes=(conflict_index,)
                )
                if conflict is not None:
                    return 0, None
                self._check_constraints(table, prepared, txn)
            else:
                # 唯一冲突是预期内的跳过，因此先跳过唯一检查；NOT NULL 仍要检查。
                self._check_constraints(table, prepared, txn, skip_unique=True)
                if self._has_unique_conflict(table, prepared, txn):
                    return 0, None
        elif on_conflict_update:
            rid = self._find_conflict_rid(table, prepared, txn, conflict_index)
            old_values = heap.get(txn, rid) if rid is not None else None
            if old_values is not None:
                if conflict_where_fn is not None and not _truthy(
                    conflict_where_fn(
                        EvalContext(tuple(old_values) + tuple(prepared))
                    )
                ):
                    return 0, None
                if updated_rids is not None:
                    if rid in updated_rids:
                        raise ConstraintViolationError(
                            "ON CONFLICT DO UPDATE 不能在一条语句中重复影响同一行",
                            hint="同一条 INSERT 的候选行不能重复命中同一个冲突键",
                        )
                    updated_rids.add(rid)
                prepared = self._apply_conflict_update(
                    table, heap, txn, rid, old_values, prepared, assignment_fns
                )
                returning_row = (
                    tuple(fn(EvalContext(tuple(prepared))) for fn in ret_fns)
                    if ret_fns
                    else None
                )
                self._ndv_invalidate(table.name)
                return 1, returning_row
            # 冲突目标上没有可更新行：按普通插入处理，其它唯一索引冲突
            # 会在 _check_constraints 中抛出来。
            self._check_constraints(table, prepared, txn)
        else:
            self._check_constraints(table, prepared, txn)

        self._check_foreign_keys(table, prepared, txn)
        txn.touched_tables.add(table.name)
        rid = heap.insert(txn, prepared)
        if updated_rids is not None:
            updated_rids.add(rid)
        if self._mv_pending is not None and self._mv_pending["eligible"]:
            self._mv_pending["rows"].append(tuple(prepared))
        self._ndv_observe(table.name, prepared)
        entry = self._ndv_stats.get(table.name.lower())
        if entry is not None and entry["valid"] and "fp" in entry:
            page_id = rid[0]
            fp = entry["fp"]
            for name, value in zip(entry["names"], prepared):
                fp.observe(page_id, name, value)
            pairs = fp.tracked_pairs()
            if pairs:
                # 相关列对共现 zone：登记该行在每对已点名列上的 (v1, v2)。
                values_by_name = dict(zip(entry["names"], prepared))
                for pair in pairs:
                    fp.observe_pair(page_id, pair, values_by_name[pair[0]], values_by_name[pair[1]])
        for idx in table.indexes.values():
            tree = self._tree_for(table, idx)
            key = self._key_for(table, idx, prepared)
            if key is None:
                continue
            # 键锁：唯一性判断依赖"物理索引项"，而并发的 DELETE 会立刻摘掉它。
            self._lock_key(table, idx, key, txn)
            tree.insert(txn, key, rid)
            self._note_index_write(table.name, idx.name)
            idx.root_page = tree.root_page
        self._track_deferred_fk_row(table, rid, txn)
        returning_row = (
            tuple(fn(EvalContext(tuple(prepared))) for fn in ret_fns)
            if ret_fns
            else None
        )
        return 1, returning_row

    def _has_unique_conflict(self, table, values, txn: Transaction) -> bool:
        """ON CONFLICT DO NOTHING 的前置检查：任一唯一索引上已有同样的键。"""
        return self._find_unique_conflict(table, values, txn) is not None

    def _indexed_dml_targets(
        self,
        table: TableDef,
        where: Optional[Expr],
        txn: Transaction,
        heap: HeapFile,
        *,
        ri: bool,
    ) -> Optional[list[tuple[RID, Optional[list[Any]]]]]:
        """把单列 ``col = 常量`` 的 DML 目标改走索引，避免全表扫描。

        返回 ``None`` 表示这条 WHERE 不适合索引下推（调用方继续全扫）；
        返回列表（可能为空）表示已经用索引物化完目标，调用方不要再扫堆。
        ``UPDATE/DELETE`` 仍会在物化后重新执行 ``where_fn``，所以这里只负责
        缩小候选集合，不改变谓词语义。
        """
        if not isinstance(where, BinaryOp) or where.op != "=":
            return None
        left, right = where.left, where.right
        if isinstance(right, ColumnRef) and isinstance(left, Literal):
            left, right = right, left
        if not isinstance(left, ColumnRef) or not isinstance(right, Literal):
            return None
        if left.table is not None and left.table.lower() != table.name:
            return None
        column_name = left.name.lower()
        if not table.has_column(column_name):
            return None
        column = table.column(column_name)
        index = table.index_for_columns((column_name,))
        if index is None:
            return None
        if right.value is None:
            return None
        try:
            key_value = column.type.coerce(right.value)
        except (TypeError, ValueError):
            return None

        targets: list[tuple[RID, Optional[list[Any]]]] = []
        seen_roots: set[RID] = set()
        for rid in self._tree_for(table, index).lookup(txn, [key_value]):
            if rid in seen_roots:
                continue
            seen_roots.add(rid)
            values = heap.get(txn, rid, ri=ri)
            if values is None:
                # 自动提交 UPDATE 的 ri=True 目标物化发生在行锁之前：此刻
                # 版本链头可能正被另一个事务改写（xmin 尚未 COMMIT），
                # get 会返回 None。不能据此把目标丢掉——否则 _update 拿到
                # 空列表、affected=0，热点自增直接少一次（实测 800→799）。
                # 保留 RID 作为“待复核目标”，_update 会在等行锁后用 fresh
                # 值再判可见性和完整 WHERE；显式快照事务保持原语义跳过。
                if ri:
                    targets.append((rid, None))
                continue
            # 索引项可能陈旧（DELETE/UPDATE 不立即摘项，等 VACUUM 回收）：
            # 以堆里的当前版本复核键，避免把已经改走键的行当成命中。
            if self._key_for(table, index, values) != [key_value]:
                continue
            targets.append((rid, values))
        return targets

    def _update(self, stmt: Update, txn: Transaction) -> Result:
        self._mv_guard(stmt.table, "UPDATE")
        table = self._catalog.get_table(stmt.table)
        self._snapshot_table_state(table, txn)
        before = self._catalog_structure_fingerprint()
        heap = HeapFile(self._bp, table, self._txns)
        if stmt.ctes:
            self.binder.bind_ctes(stmt.ctes)
            self._active_ctes = dict(self.binder.ctes)
        else:
            self._active_ctes = {}

        assignment_fns: list[tuple[int, Any]] = []
        target_schema = Schema(
            [SchemaColumn(table.name, c.name, c.type) for c in table.columns],
            default_qualifier=table.name,
        )
        schema_columns = list(target_schema.columns)
        source_table = None
        source_rows: list[list[Any]] = []
        if stmt.from_table is not None:
            if stmt.from_table.lower() == table.name:
                raise BinderError(
                    "UPDATE ... FROM 的源表不能与目标表同名",
                    hint="给源表使用不同的表名或先物化到临时表",
                )
            source_table = self._catalog.get_table(stmt.from_table)
            schema_columns.extend(
                SchemaColumn(source_table.name, c.name, c.type)
                for c in source_table.columns
            )
            source_rows = [
                list(values)
                for _rid, values in HeapFile(
                    self._bp, source_table, self._txns
                ).scan(txn)
            ]
        schema = Schema(schema_columns, default_qualifier=table.name)
        for name, expr in stmt.assignments:
            index = table.column_index(name)
            assignment_fns.append(
                (index, self._compile_assignment(table, index, expr, schema))
            )

        where_fn = None
        if stmt.where is not None:
            where_fn, _ = self.binder.compile(stmt.where, schema, allow_agg=False)

        ret_fns, ret_cols = self.binder.bind_returning(
            stmt.returning, target_schema
        )
        returned: list[tuple] = []
        updated = 0
        # 并发 DML 的自动提交 UPDATE：行锁上等待后必须重读"最新已提交版本"。
        # 否则语句快照仍停在等锁前，SET v = v + 1 会把对方刚提交的增量覆盖掉，
        # 或者被 heap.update 的 first-updater-wins 再判成一次 40001。
        latest = self._concurrent_dml and txn.statement_scoped
        # 必须先物化目标行：更新会向堆里追加新版本，边扫边写会让扫描器
        # 不断看到刚写进去的新版本（root RID 不变），从而反复更新同一行。
        # 同一个 root RID 只能作为一次 UPDATE 目标。并发更新时，旧版本页
        # 与新版本页不是同一份快照：ri=True 的扫描可能先看到旧页（xmax 尚未
        # 写），再看到新页（xmin 已提交），把同一逻辑行的两个物理版本都算
        # 成可见。若不去重，SET v=v+1 会对同一行执行两次，热点基准出现
        # “800 次更新最后 v=801”。
        #
        # 单列等值条件优先走索引：UPDATE ... WHERE id = ? 若仍全表扫描，
        # 热点行更新会被 8000 行的堆扫描拖成几十毫秒，行锁争用会被放大。
        indexed = (
            self._indexed_dml_targets(
                table, stmt.where, txn, heap, ri=latest
            )
            if source_table is None
            else None
        )
        if indexed is not None:
            targets = indexed
        else:
            targets = []
            seen_roots: set[RID] = set()
            for rid, values in heap.scan(txn, ri=latest):
                if rid in seen_roots:
                    continue
                seen_roots.add(rid)
                targets.append((rid, values))
        for rid, old_values in targets:
            # 索引物化时若版本链头正被并发写者改到一半，old_values 会是
            # None。此时不做预过滤，等行锁后拿到 fresh 值再判 WHERE。
            old_tuple = tuple(old_values) if old_values is not None else None
            ctx = None
            if old_tuple is not None:
                if source_table is None:
                    ctx = EvalContext(old_tuple)
                    if where_fn is not None and not _truthy(where_fn(ctx)):
                        continue
                else:
                    for source_values in source_rows:
                        candidate = EvalContext(old_tuple + tuple(source_values))
                        if where_fn is None or _truthy(where_fn(candidate)):
                            ctx = candidate
                            break
                    if ctx is None:
                        continue
            if latest:
                # 先等到这一行的写锁，再从版本链头取最新已提交版本重算。
                self._lock_row(table, rid, txn, wait=True)
                fresh = heap.get(txn, rid, ri=True)
                if fresh is None:
                    continue
                old_tuple = tuple(fresh)
                if source_table is None:
                    ctx = EvalContext(old_tuple)
                    if where_fn is not None and not _truthy(where_fn(ctx)):
                        continue
                else:
                    ctx = None
                    for source_values in source_rows:
                        candidate = EvalContext(old_tuple + tuple(source_values))
                        if where_fn is None or _truthy(where_fn(candidate)):
                            ctx = candidate
                            break
                    if ctx is None:
                        continue
            elif old_tuple is None:  # pragma: no cover - 非 latest 不会产生空目标
                continue
            assert ctx is not None
            new_values = list(old_tuple)
            for index, fn in assignment_fns:
                new_values[index] = fn(ctx)
            prepared = self._rewrite_row(
                table, heap, txn, rid, old_tuple, new_values, latest=latest
            )
            if ret_fns:
                returned.append(
                    tuple(fn(EvalContext(tuple(prepared))) for fn in ret_fns)
                )
            updated += 1

        self._persist_if_structure_changed(before, txn)
        self._active_ctes = {}
        self._autostats_touch(table, updated)
        return Result(
            columns=ret_cols,
            rows=returned,
            affected=updated,
            tag=f"UPDATE {updated}",
        )

    def _delete(self, stmt: Delete, txn: Transaction) -> Result:
        self._mv_guard(stmt.table, "DELETE")
        table = self._catalog.get_table(stmt.table)
        self._snapshot_table_state(table, txn)
        before = self._catalog_structure_fingerprint()
        heap = HeapFile(self._bp, table, self._txns)
        if stmt.ctes:
            self.binder.bind_ctes(stmt.ctes)
            self._active_ctes = dict(self.binder.ctes)
        else:
            self._active_ctes = {}

        where_fn = None
        target_schema = Schema(
            [SchemaColumn(table.name, c.name, c.type) for c in table.columns],
            default_qualifier=table.name,
        )
        schema_columns = list(target_schema.columns)
        source_table = None
        source_rows: list[list[Any]] = []
        if stmt.using_table is not None:
            if stmt.using_table.lower() == table.name:
                raise BinderError(
                    "DELETE ... USING 的源表不能与目标表同名",
                    hint="给源表使用不同的表名或先物化到临时表",
                )
            source_table = self._catalog.get_table(stmt.using_table)
            schema_columns.extend(
                SchemaColumn(source_table.name, c.name, c.type)
                for c in source_table.columns
            )
            source_rows = [
                list(values)
                for _rid, values in HeapFile(
                    self._bp, source_table, self._txns
                ).scan(txn)
            ]
        schema = Schema(schema_columns, default_qualifier=table.name)
        if stmt.where is not None:
            where_fn, _ = self.binder.compile(stmt.where, schema, allow_agg=False)

        ret_fns, ret_cols = self.binder.bind_returning(
            stmt.returning, target_schema
        )
        returned: list[tuple] = []
        deleted = 0
        deleted_rids: set[tuple[str, RID]] = set()
        processing: set[tuple[str, RID]] = set()
        deferred: dict[
            tuple[str, RID], tuple[TableDef, RID, list[Any], list[Any]]
        ] = {}
        indexed = (
            self._indexed_dml_targets(table, stmt.where, txn, heap, ri=False)
            if source_table is None
            else None
        )
        targets = indexed if indexed is not None else list(heap.scan(txn))
        for rid, values in targets:
            old_tuple = tuple(values)
            if source_table is None:
                ctx = EvalContext(old_tuple)
                if where_fn is not None and not _truthy(where_fn(ctx)):
                    continue
            else:
                matched = False
                for source_values in source_rows:
                    candidate = EvalContext(old_tuple + tuple(source_values))
                    if where_fn is None or _truthy(where_fn(candidate)):
                        matched = True
                        break
                if not matched:
                    continue
            ident = (table.name, rid)
            if ident in deleted_rids or ident in processing:
                continue
            processing.add(ident)
            self._cascade_delete_children(
                table, values, txn, deleted_rids, processing, deferred
            )
            self._lock_row(table, rid, txn)
            self._lock_index_keys(table, values, txn, rid)
            txn.touched_tables.add(table.name)
            if ret_fns:
                returned.append(
                    tuple(fn(EvalContext(old_tuple)) for fn in ret_fns)
                )
            heap.delete(txn, rid)
            txn.deferred_fk_rows.discard((table.name, rid))
            processing.discard(ident)
            deleted_rids.add(ident)
            deleted += 1

        for ident, (child, child_rid, child_old, child_new) in deferred.items():
            if ident in deleted_rids:
                continue
            self._snapshot_table_state(child, txn)
            child_heap = HeapFile(self._bp, child, self._txns)
            self._rewrite_row(
                child,
                child_heap,
                txn,
                child_rid,
                child_old,
                child_new,
            )

        self._persist_if_structure_changed(before, txn)
        self._active_ctes = {}
        self._autostats_touch(table, deleted)
        self._autovacuum_touch(table, deleted)
        return Result(
            columns=ret_cols,
            rows=returned,
            affected=deleted,
            tag=f"DELETE {deleted}",
        )

    # ------------------------------------------------------------------
    # 约束与索引辅助
    # ------------------------------------------------------------------

    def _prepare_values(
        self, table: TableDef, columns: Optional[list[str]], values: list[Any]
    ) -> list[Any]:
        if columns is None:
            if len(values) != len(table.columns):
                raise BinderError(
                    f"列数不匹配：表 {table.name} 有 {len(table.columns)} 列，"
                    f"提供了 {len(values)} 个值"
                )
            supplied = list(values)
        else:
            if len(values) != len(columns):
                raise BinderError("VALUES 里的值个数与列清单不一致")
            supplied = [None] * len(table.columns)
            filled = [False] * len(table.columns)
            for name, value in zip(columns, values):
                index = table.column_index(name)
                supplied[index] = value
                filled[index] = True
            for i, col in enumerate(table.columns):
                if not filled[i]:
                    if col.default is not None:
                        supplied[i] = col.default
                    elif not col.nullable:
                        raise NotNullViolationError(
                            f"列 {col.name} 不允许 NULL 且没有默认值"
                        )

        prepared: list[Any] = []
        for col, value in zip(table.columns, supplied):
            if value is None:
                if not col.nullable:
                    raise NotNullViolationError(
                        f"列 {col.name} 是 NOT NULL，不能插入 NULL",
                        hint="给一个值，或在建表时声明 DEFAULT",
                    )
                prepared.append(None)
                continue
            coerced = col.type.coerce(value)
            prepared.append(coerced)
        return prepared

    def _find_unique_conflict(
        self,
        table: TableDef,
        values: Iterable[Any],
        txn: Transaction,
        *,
        indexes: Optional[Iterable[IndexDef]] = None,
        ignore_rid: Optional[RID] = None,
    ) -> Optional[tuple[IndexDef, RID]]:
        """返回第一个违反唯一约束的索引和占用者 RID；没有冲突返回 None。

        INSERT、UPDATE、upsert 和 DO NOTHING 都走这一个查询入口，
        避免各路径对"NULL 不进索引""忽略当前行"的理解出现分歧。

        索引项可能陈旧（DELETE/UPDATE 不再当场摘项，等 VACUUM 回收），所以
        命中后必须回堆里看**当前可见版本**：行已删/本事务已删 → 不算占用；
        行还在但键已改走 → 也是陈旧项。唯一性只能按 heap 可见性判，不能只看
        "索引里还有没有这个键"。
        """
        candidates = indexes if indexes is not None else table.indexes.values()
        heap = HeapFile(self._bp, table, self._txns)
        for idx in candidates:
            if not idx.unique:
                continue
            if self._index_is_deferred(idx, txn):
                continue
            key = self._key_for(table, idx, values)
            if key is None:
                continue
            tree = self._tree_for(table, idx)
            for rid in tree.lookup(txn, key):
                if rid == ignore_rid:
                    continue
                occupant = heap.get(txn, rid)
                if occupant is None:
                    continue
                if self._key_for(table, idx, occupant) != key:
                    continue
                return idx, rid
        return None

    def _duplicate_key_error(self, idx: IndexDef) -> DuplicateKeyError:
        return DuplicateKeyError(
            f"唯一约束冲突：索引 {idx.name}",
            detail=f"列 {', '.join(idx.columns)} 上已存在相同的值",
        )

    def _check_update_unique(
        self,
        table: TableDef,
        idx: IndexDef,
        old_values: Iterable[Any],
        new_values: Iterable[Any],
        txn: Transaction,
        rid: RID,
    ) -> None:
        """UPDATE/upsert 改变唯一索引键时，先查新键是否被别的行占用。"""
        if not idx.unique:
            return
        old_key = self._key_for(table, idx, old_values)
        new_key = self._key_for(table, idx, new_values)
        if new_key is None or old_key == new_key:
            return
        conflict = self._find_unique_conflict(
            table,
            new_values,
            txn,
            indexes=(idx,),
            ignore_rid=rid,
        )
        if conflict is not None:
            raise self._duplicate_key_error(conflict[0])

    def _fk_is_deferred(self, fk: ForeignKeyDef, txn: Transaction) -> bool:
        if not fk.deferrable:
            return False
        mode = txn.constraint_modes.get(fk.name)
        if mode is not None:
            return mode == "DEFERRED"
        return fk.initially_deferred

    def _index_is_deferred(self, idx: IndexDef, txn: Transaction) -> bool:
        if not idx.deferrable:
            return False
        mode = txn.constraint_modes.get(idx.name)
        if mode is not None:
            return mode == "DEFERRED"
        return idx.initially_deferred


    def _set_constraints(
        self, stmt: SetConstraints, txn: Transaction
    ) -> Result:
        all_fks = [
            fk
            for table in self._catalog.tables.values()
            for fk in table.foreign_keys.values()
        ]
        all_indexes = [
            idx
            for table in self._catalog.tables.values()
            for idx in table.indexes.values()
            if idx.constraint_kind is not None
        ]
        if stmt.all_constraints:
            fk_targets = [fk for fk in all_fks if fk.deferrable]
            index_targets = [idx for idx in all_indexes if idx.deferrable]
            names = {fk.name for fk in fk_targets} | {
                idx.name for idx in index_targets
            }
            only_names = None
        else:
            names = {name.lower() for name in stmt.names}
            fk_targets = [fk for fk in all_fks if fk.name in names]
            index_targets = [
                idx for idx in all_indexes if idx.name in names
            ]
            found = {fk.name for fk in fk_targets} | {
                idx.name for idx in index_targets
            }
            missing = names - found
            if missing:
                available = sorted(
                    {fk.name for fk in all_fks}
                    | {idx.name for idx in all_indexes}
                )
                raise BinderError(
                    f"约束 {sorted(missing)[0]!r} 不存在",
                    hint="可用约束："
                    + (", ".join(available) or "（空）"),
                )
            non_deferrable = [
                fk for fk in fk_targets if not fk.deferrable
            ] + [
                idx for idx in index_targets if not idx.deferrable
            ]
            if non_deferrable:
                raise NotSupportedError(
                    f"约束 {non_deferrable[0].name!r} 不是 DEFERRABLE",
                    hint="只有声明 DEFERRABLE 的约束可以切换检查时机",
                )
            only_names = names

        if not stmt.deferred:
            self.validate_deferred_foreign_keys(
                txn, only_names=only_names
            )
            self.validate_deferred_unique_constraints(
                txn, only_names=only_names
            )

        mode = "DEFERRED" if stmt.deferred else "IMMEDIATE"
        for fk in fk_targets:
            txn.constraint_modes[fk.name] = mode
        for idx in index_targets:
            txn.constraint_modes[idx.name] = mode
        return Result(
            tag="SET CONSTRAINTS",
            notice=(
                f"已将 {len(fk_targets) + len(index_targets)} 个约束"
                f"设为 {mode}"
            ),
        )

    def _track_deferred_fk_row(
        self, table: TableDef, rid: RID, txn: Transaction
    ) -> None:
        if any(
            self._fk_is_deferred(fk, txn)
            for fk in table.foreign_keys.values()
        ):
            txn.deferred_fk_rows.add((table.name, rid))

    def _parent_key_exists(
        self,
        table: TableDef,
        columns: tuple[str, ...],
        key: tuple[Any, ...],
        txn: Transaction,
    ) -> bool:
        """提交时判断被引用键是否仍存在；优先走唯一索引。"""
        heap = HeapFile(self._bp, table, self._txns)
        positions = [table.column_index(name) for name in columns]
        index = next(
            (
                idx
                for idx in table.indexes.values()
                if idx.unique and tuple(idx.columns) == tuple(columns)
            ),
            None,
        )
        if index is not None:
            tree = self._tree_for(table, index)
            for rid in tree.lookup(txn, list(key)):
                values = heap.get(txn, rid, ri=True)
                if values is not None and all(
                    values[pos] == value
                    for pos, value in zip(positions, key)
                ):
                    return True
        for _rid, values in heap.scan(txn, ri=True):
            if all(
                values[pos] == value
                for pos, value in zip(positions, key)
            ):
                return True
        return False

    def validate_deferred_unique_constraints(
        self, txn: Transaction, *, only_names: Optional[set[str]] = None
    ) -> None:
        """提交前补检延迟 UNIQUE / PRIMARY KEY，失败由事务层 abort。

        [Review-Fix] 只扫本事务写过的表：没有写过的表不可能被本事务弄成重复。
        之前的实现是"每张表都全扫一遍"，并且被自动提交路径对**每条语句**
        （包括 SELECT）调用，读操作因此变成了 O(全库行数) 的全表扫描。
        """
        if not txn.touched_tables:
            return
        for table in self._catalog.list_tables():
            if table.name not in txn.touched_tables:
                continue
            deferred = [
                idx
                for idx in table.indexes.values()
                if idx.deferrable
                and self._index_is_deferred(idx, txn)
                and (only_names is None or idx.name in only_names)
            ]
            if not deferred:
                continue
            heap = HeapFile(self._bp, table, self._txns)
            seen: dict[str, set[tuple]] = {
                idx.name: set() for idx in deferred
            }
            for _rid, values in heap.scan(txn):
                for idx in deferred:
                    key = self._key_for(table, idx, values)
                    if key is None:
                        continue
                    normalized = tuple(key)
                    if normalized in seen[idx.name]:
                        raise DuplicateKeyError(
                            f"延迟唯一约束 {idx.name!r} 在提交时仍有重复值",
                            detail=f"列 {', '.join(idx.columns)}",
                        )
                    seen[idx.name].add(normalized)

    def validate_deferred_foreign_keys(
        self, txn: Transaction, *, only_names: Optional[set[str]] = None
    ) -> None:
        """提交前补检延迟外键，失败由事务层 abort。

        ``only_names`` 用于 ``SET CONSTRAINTS ... IMMEDIATE``：只强制检查指定
        约束；提交时传 ``None``，检查所有延迟外键。
        """
        for table_name, rid in list(txn.deferred_fk_rows):
            try:
                table = self._catalog.get_table(table_name)
            except TableNotFoundError:
                continue
            values = HeapFile(self._bp, table, self._txns).get(txn, rid, ri=True)
            if values is None:
                continue
            self._check_foreign_keys(
                table, list(values), txn, force=True, only_names=only_names
            )

        for child_name, fk_name, key in list(txn.deferred_ref_checks):
            if only_names is not None and fk_name not in only_names:
                continue
            try:
                child = self._catalog.get_table(child_name)
            except TableNotFoundError:
                continue
            fk = child.foreign_keys.get(fk_name)
            if fk is None:
                continue
            try:
                ref_table = self._catalog.get_table(fk.ref_table)
            except TableNotFoundError:
                continue
            if self._parent_key_exists(
                ref_table, fk.ref_columns, key, txn
            ):
                continue
            heap = HeapFile(self._bp, child, self._txns)
            for _rid, _values in self._fk_child_rows(
                child, fk, key, txn, heap
            ):
                raise ForeignKeyViolationError(
                    f"外键约束 {fk.name!r} 在提交时仍被引用",
                    detail=(
                        f"表 {child.name} 中仍有行引用 "
                        f"{ref_table.name}.{fk.ref_columns} = {key}"
                    ),
                    hint="先删除/更新引用行，或在同一事务中恢复被引用键",
                )

    def _check_foreign_keys(
        self,
        table: TableDef,
        values: list[Any],
        txn: Transaction,
        *,
        force: bool = False,
        only_names: Optional[set[str]] = None,
    ) -> None:
        """MATCH SIMPLE：任一本地列为 NULL 就跳过；MATCH FULL 要求全空或全非空。

        ``DEFERRABLE INITIALLY DEFERRED``（或当前事务被 ``SET CONSTRAINTS``
        改成延迟）的外键在 DML 路径跳过检查，由提交前的
        ``validate_deferred_foreign_keys`` 用 ``force=True`` 统一补检。
        """
        for fk in table.foreign_keys.values():
            if only_names is not None and fk.name not in only_names:
                continue
            if not force and self._fk_is_deferred(fk, txn):
                continue
            local_key = tuple(
                values[table.column_index(name)] for name in fk.columns
            )
            if fk.match_type == "FULL":
                if all(value is None for value in local_key):
                    continue
                if any(value is None for value in local_key):
                    raise ForeignKeyViolationError(
                        f"外键约束 {fk.name!r} 的 MATCH FULL 不允许部分 NULL",
                        detail=(
                            f"表 {table.name} 的 {fk.columns} 要么全为 NULL，"
                            "要么全部非 NULL"
                        ),
                        hint="补齐所有外键列，或将它们全部置为 NULL",
                    )
            elif any(value is None for value in local_key):
                continue
            ref_table = self._catalog.get_table(fk.ref_table)
            ref_positions = [ref_table.column_index(name) for name in fk.ref_columns]
            found = False
            if ref_table.name == table.name:
                # 自引用：候选行本身也参与匹配，允许 ``(id, parent_id) = (1, 1)``
                # 这种 PostgreSQL 接受的自引用行。
                candidate_key = tuple(
                    values[pos] for pos in ref_positions
                )
                found = candidate_key == local_key
            ref_heap = HeapFile(self._bp, ref_table, self._txns)
            # 被引用列一定有 UNIQUE / PRIMARY 索引；优先用索引点查，
            # 避免每次写入都扫描整张被引用表。索引项可能指向已不可见的
            # 旧版本，所以仍以 heap.get 的可见性结果为准；点查未命中时
            # 再退回全表扫描，保证索引异常时也不会漏判。
            ref_index = next(
                (
                    idx
                    for idx in ref_table.indexes.values()
                    if idx.unique
                    and tuple(idx.columns) == tuple(fk.ref_columns)
                ),
                None,
            )
            if ref_index is not None:
                tree = self._tree_for(ref_table, ref_index)
                for rid in tree.lookup(txn, list(local_key)):
                    ref_values = ref_heap.get(txn, rid, ri=True)
                    if ref_values is not None and all(
                        ref_values[pos] == value
                        for pos, value in zip(ref_positions, local_key)
                    ):
                        # FOR KEY SHARE：校验期间父行不能被改/删，否则会出现
                        # "子行插入成功、父行同时被删"的悬空引用。
                        self._lock_parent_row(ref_table, rid, txn)
                        found = True
                        break
            if not found:
                for _rid, ref_values in ref_heap.scan(txn, ri=True):
                    if all(
                        ref_values[pos] == value
                        for pos, value in zip(ref_positions, local_key)
                    ):
                        self._lock_parent_row(ref_table, _rid, txn)
                        found = True
                        break
            if not found:
                raise ForeignKeyViolationError(
                    f"外键约束 {fk.name!r} 违反",
                    detail=(
                        f"表 {table.name} 的 {fk.columns} 找不到 "
                        f"{ref_table.name}.{fk.ref_columns} 中的对应行"
                    ),
                    hint="先插入/更新被引用行，或检查外键列的值",
                )

    def _lock_index_keys(
        self, table: TableDef, values: list[Any], txn: Transaction, rid: RID
    ) -> None:
        """DELETE/UPDATE 时只**锁键**，不物理摘索引项。

        为什么不能当场摘：MVCC 里删除/更新在提交前，别的快照仍应看到旧版本。
        索引项一摘，并发读者走索引扫描就找不到这一行（键锁只防重复键，不解决
        读可见性）。所以索引项与 heap 里的死版本一起，等到 VACUUM 重建索引时
        再回收；这期间唯一性判断改按 heap 可见性做（见 ``_find_unique_conflict``），
        索引扫描也要用堆里的当前版本复核键（见 ``_index_lookup`` / ``_index_range``）。
        """
        for idx in table.indexes.values():
            key = self._key_for(table, idx, values)
            if key is not None:
                # 删/改索引键前锁键：否则并发 INSERT 看不到这次未提交的删除，
                # 删除方一回滚，索引里就出现两个相同的键。
                self._lock_key(table, idx, key, txn)

    def _fk_child_rows(
        self,
        child: TableDef,
        fk: ForeignKeyDef,
        key: tuple[Any, ...],
        txn: Transaction,
        child_heap: HeapFile,
    ) -> Iterator[tuple[RID, list[Any]]]:
        """按本地外键列查找子行；有精确匹配索引时走点查，否则全表扫描。"""
        child_index = next(
            (
                idx
                for idx in child.indexes.values()
                if tuple(idx.columns) == tuple(fk.columns)
            ),
            None,
        )
        if child_index is not None:
            tree = self._tree_for(child, child_index)
            for rid in tree.lookup(txn, list(key)):
                child_values = child_heap.get(txn, rid, ri=True)
                if child_values is None:
                    continue
                if all(
                    child_values[child.column_index(name)] == value
                    for name, value in zip(fk.columns, key)
                ):
                    yield rid, child_values
            return
        for rid, child_values in child_heap.scan(txn, ri=True):
            child_key = tuple(
                child_values[child.column_index(name)] for name in fk.columns
            )
            if any(value is None for value in child_key):
                continue
            if child_key == key:
                yield rid, child_values

    def _cascade_delete_children(
        self,
        table: TableDef,
        values: list[Any],
        txn: Transaction,
        deleted: set[tuple[str, RID]],
        processing: set[tuple[str, RID]],
        deferred: dict[tuple[str, RID], tuple[TableDef, RID, list[Any], list[Any]]],
    ) -> None:
        """按 ON DELETE 动作递归处理子行；SET DEFAULT 延后到父行删除后执行。"""
        for child in self._catalog.list_tables():
            for fk in child.foreign_keys.values():
                if fk.ref_table != table.name:
                    continue
                key = tuple(
                    values[table.column_index(name)] for name in fk.ref_columns
                )
                if any(value is None for value in key):
                    continue
                child_heap = HeapFile(self._bp, child, self._txns)
                matches: list[tuple[RID, list[Any]]] = []
                for rid, child_values in self._fk_child_rows(
                    child, fk, key, txn, child_heap
                ):
                    ident = (child.name, rid)
                    if ident in deleted or ident in processing:
                        continue
                    matches.append((rid, child_values))
                if not matches:
                    continue
                if fk.on_delete == "SET NULL":
                    self._snapshot_table_state(child, txn)
                    for child_rid, child_values in matches:
                        ident = (child.name, child_rid)
                        if ident in deleted or ident in processing:
                            continue
                        child_new = list(child_values)
                        action_columns = fk.on_delete_columns or fk.columns
                        for name in action_columns:
                            child_new[child.column_index(name)] = None
                        self._rewrite_row(
                            child,
                            child_heap,
                            txn,
                            child_rid,
                            child_values,
                            child_new,
                            _updating=set(processing),
                        )
                    continue
                if fk.on_delete == "SET DEFAULT":
                    for child_rid, child_values in matches:
                        ident = (child.name, child_rid)
                        if ident in deleted or ident in processing:
                            continue
                        entry = deferred.get(ident)
                        if entry is None:
                            child_new = list(child_values)
                            entry = (child, child_rid, child_values, child_new)
                            deferred[ident] = entry
                        else:
                            child_new = entry[3]
                        action_columns = fk.on_delete_columns or fk.columns
                        for name in action_columns:
                            index = child.column_index(name)
                            child_new[index] = child.columns[index].default
                    continue
                if fk.on_delete != "CASCADE":
                    if (
                        fk.on_delete == "NO ACTION"
                        and self._fk_is_deferred(fk, txn)
                    ):
                        txn.deferred_ref_checks.add(
                            (child.name, fk.name, key)
                        )
                        continue
                    raise ForeignKeyViolationError(
                        f"外键约束 {fk.name!r} 阻止删除被引用行",
                        detail=(
                            f"表 {child.name} 中仍有行引用 "
                            f"{table.name}.{fk.ref_columns} = {key}"
                        ),
                        hint="先 DELETE/UPDATE 引用行，或使用 ON DELETE CASCADE/SET NULL/SET DEFAULT",
                    )
                for child_rid, child_values in matches:
                    ident = (child.name, child_rid)
                    if ident in deleted or ident in processing:
                        continue
                    processing.add(ident)
                    self._snapshot_table_state(child, txn)
                    self._cascade_delete_children(
                        child, child_values, txn, deleted, processing, deferred
                    )
                    self._lock_row(child, child_rid, txn)
                    self._lock_index_keys(child, child_values, txn, child_rid)
                    txn.touched_tables.add(child.name)
                    child_heap.delete(txn, child_rid)
                    self._autovacuum_touch(child, 1)
                    txn.deferred_fk_rows.discard((child.name, child_rid))
                    processing.discard(ident)
                    deleted.add(ident)

    def _check_constraints(
        self,
        table: TableDef,
        values: list[Any],
        txn: Transaction,
        *,
        skip_unique: bool = False,
    ) -> None:
        self._check_checks(table, values)
        if skip_unique:
            # ON CONFLICT DO NOTHING：唯一冲突由调用方判断并跳过，
            # 但 NOT NULL / CHECK 之类的约束仍然必须报错。
            return
        # 唯一性判断之前先锁键：唯一性读的是"物理索引项"，而并发事务可能正在
        # 插/删同一个键（未提交）。不加锁时会把"别人还没提交的键"当成真冲突
        # 报 23505——对方一旦回滚，这个 23505 就是错的。加了键锁，未提交冲突
        # 变成 40001（重试），已提交冲突才是 23505。
        for idx in table.indexes.values():
            if idx.unique:
                self._lock_key(table, idx, self._key_for(table, idx, values), txn)
        conflict = self._find_unique_conflict(table, values, txn)
        if conflict is not None:
            raise self._duplicate_key_error(conflict[0])

    def _tree_for(self, table: TableDef, idx: IndexDef) -> BPlusTree:
        # KeyCodec 会自动在末尾追加 RID 两列，这里只给索引列的类型
        if self._internal_cache_version != self._catalog.schema_version:
            self._internal_page_cache.clear()
            self._internal_cache_version = self._catalog.schema_version
        specs = [table.column(c).type for c in idx.columns]
        return BPlusTree(
            self._bp,
            KeyCodec(specs),
            idx.root_page,
            # 不再让 B+ 树自己判唯一：索引项现在延迟到 VACUUM 才回收，
            # 树里可能存在"已删除/键已改走"的陈旧键，树级 lookup 分不清
            # 它是否还该算占用。唯一性统一由 `_find_unique_conflict` 按
            # heap 可见性判定（键锁负责并发窗口）。
            unique=False,
            name=idx.name,
            internal_cache=self._internal_page_cache,
            # 根页号跨语句共享：索引定义对象就是那个"根页单元"，根锁由目录
            # 按索引共享；否则 A 分裂根后 B 用旧实例回写会覆盖新根。
            root_cell=idx,
            root_lock=self._catalog.index_root_lock(table.name, idx.name),
        )

    def _key_for(
        self, table: TableDef, idx: IndexDef, values: Iterable[Any]
    ) -> Optional[list]:
        """索引的"列值部分"。RID 由 B+ 树自己在插入/删除时拼在后面。"""
        values = list(values)
        key: list = []
        for cname in idx.columns:
            value = values[table.column_index(cname)]
            if value is None:
                return None  # NULL 不进索引
            key.append(value)
        return key


# ---------------------------------------------------------------------------
# 辅助
# ---------------------------------------------------------------------------


def _ctx_for_aggregate(row: tuple) -> EvalContext:
    return EvalContext(row)


def _estimate_distinct_count(
    *,
    observed: int,
    singletons: int,
    sampled: int,
    total: int,
) -> int:
    """把样本里的 distinct 个数外推成全表的 distinct 个数。

    抽样时直接数样本里的不同值会系统性低估：样本里 200 个互不相同的值，
    全表可能是 2000 个；反之 500 个值各出现 4 次时，10% 的样本里几乎每个
    值都只出现一次，直接数会得到 169 这种既非 500 也非 2000 的数。

    这里照 PostgreSQL ``analyze.c`` 的 ``compute_scalar_stats`` 分三种情形：

    * ``f1 == d``（样本里没有任何重复值）→ 当作唯一列，返回总行数。
      "没见到重复"是唯一的证据，外推成"还有更多不同的值"更可能对。
    * ``f1 == 0``（每个观察到的值都出现两次以上）→ 假定样本已经覆盖了
      全部取值，直接返回 ``observed``。
    * 其余情形用 Haas–Stokes 估计量 ``D = n*d / (n - f1 + f1*n/N)``。

    别把它换成更直觉的 ``d + f1*(N-n)/n``：那个式子假定每个未见过的值
    恰好一份，在"值少、每个重复几次"的列上会把 500 估成 1500 以上，
    而 Haas–Stokes 的形式同时考虑了"单例可能是抽样假象"。

    全量 ANALYZE（``sampled == total``）时不外推，直接返回 ``observed``。
    """
    if sampled <= 0 or total <= 0:
        return 0
    if sampled >= total:
        return int(observed)
    if observed <= 0:
        return 0
    if singletons >= observed:
        # 样本里全是单例：判为唯一列。
        return int(total)
    denominator = sampled - singletons + singletons * sampled / total
    if denominator <= 0:
        return int(min(total, observed))
    estimate = sampled * observed / denominator
    # 外推值不可能超过总行数，也不该小于已观察到的个数。
    return int(min(total, max(observed, round(estimate))))


def _truthy(value: Any) -> bool:
    return bool(value) if value is not None else False


def _sort_key(value: Any, descending: bool, nulls_first: Optional[bool]):
    # None 使用 PostgreSQL 默认：ASC 时 NULL 最后，DESC 时 NULL 最前。
    if nulls_first is None:
        nulls_first = descending
    null_rank = 1 if nulls_first == descending else 0
    if value is None:
        return (null_rank, None)
    return (1 - null_rank, value)


def _window_order(rows: list[tuple], window_pass) -> list[int]:
    """算出窗口内的行遍历顺序：先按分区键分段，段内按 ORDER BY 排序。

    返回的是"行下标序列"。分区键先比、排序键后比，这样同分区的行一定
    连续——一次排序就能同时满足分段与段内有序，不用先切段再逐段排。
    """
    order = list(range(len(rows)))
    if not window_pass.partition_fns and not window_pass.order_specs:
        return order

    partition_fns = window_pass.partition_fns
    order_specs = window_pass.order_specs

    # 稳定排序：从最后一个键往前排，分区键放在最前面比（等价于"先分段再
    # 段内排序"）。分区键一律按升序、NULL 排最后。
    for fn, descending, nulls_first in reversed(order_specs):
        order.sort(
            key=lambda i, f=fn, d=descending, n=nulls_first: _sort_key(
                f(EvalContext(rows[i])), d, n
            ),
            reverse=descending,
        )
    if partition_fns:
        order.sort(
            key=lambda i: tuple(
                _sort_key(fn(EvalContext(rows[i])), False, False)
                for fn in partition_fns
            )
        )
    return order


def _partition_spans(rows: list[tuple], order: list[int], window_pass):
    """把排好序的下标序列切成"分区键相同"的连续区间，产出 (start, end)。"""
    if not order:
        return
    if not window_pass.partition_fns:
        yield 0, len(order)
        return
    partition_fns = window_pass.partition_fns
    start = 0
    previous = tuple(fn(EvalContext(rows[order[0]])) for fn in partition_fns)
    for position in range(1, len(order)):
        current = tuple(fn(EvalContext(rows[order[position]])) for fn in partition_fns)
        if current != previous:
            yield start, position
            start = position
            previous = current
    yield start, len(order)


def _run_window_pass(
    rows: list[tuple],
    order: list[int],
    start: int,
    end: int,
    window_pass,
    extras: list[list[Any]],
) -> None:
    """算一个分区内所有窗口调用的值，写进 ``extras[行下标]``。

    ``start``/``end`` 是 ``order`` 上的半开区间；分区内的行在 ``order`` 里
    已经按 ORDER BY 有序（没有 ORDER BY 时保持输入顺序）。
    """
    members = order[start:end]
    count = len(members)
    for call in window_pass.calls:
        values = _window_values(rows, members, call, window_pass)
        for position, row_index in enumerate(members):
            extras[row_index].append(values[position])


def _window_values(
    rows: list[tuple], members: list[int], call, window_pass
) -> list[Any]:
    """一个窗口调用在一段分区上的全部结果，顺序与 ``members`` 一致。"""
    kind = call.kind
    count = len(members)
    if kind == "ROW_NUMBER":
        return list(range(1, count + 1))
    if kind in ("RANK", "DENSE_RANK"):
        return _ranking_values(rows, members, call, window_pass, dense=kind == "DENSE_RANK")
    if kind in ("PERCENT_RANK", "CUME_DIST"):
        return _distribution_values(rows, members, window_pass, cume=kind == "CUME_DIST")
    if kind == "NTILE":
        buckets = int(call.arg_fn(EvalContext(rows[members[0]]))) if members else 1
        if buckets <= 0:
            raise BinderError("NTILE 的参数必须是正整数")
        return [min(buckets, i * buckets // count + 1) for i in range(count)]
    if kind in ("LAG", "LEAD"):
        return _lag_lead_values(rows, members, call, kind == "LEAD")
    if kind == "NTH_VALUE":
        if not members:
            return []
        frame = window_pass.frame
        if frame is None and window_pass.order_specs:
            # 带 ORDER BY 而无显式帧时 SQL 默认 RANGE UNBOUNDED PRECEDING TO CURRENT ROW。
            frame = ("RANGE", "unbounded_preceding", 0, "current", 0)
        values = []
        for i in range(count):
            indices = _frame_indices(frame, rows, members, i, window_pass) if frame else list(range(count))
            if call.ignore_nulls:
                non_null = [
                    v
                    for v in (
                        call.arg_fn(EvalContext(rows[members[idx]])) for idx in indices
                    )
                    if v is not None
                ]
                values.append(
                    non_null[call.offset - 1] if call.offset <= len(non_null) else None
                )
            else:
                values.append(
                    call.arg_fn(EvalContext(rows[members[indices[call.offset - 1]]]))
                    if call.offset <= len(indices)
                    else None
                )
        return values
    if kind == "FIRST_VALUE":
        if not members:
            return []
        if window_pass.frame is not None:
            values = []
            for i in range(count):
                indices = _frame_indices(window_pass.frame, rows, members, i, window_pass)
                if call.ignore_nulls:
                    found = None
                    for idx in indices:
                        value = call.arg_fn(EvalContext(rows[members[idx]]))
                        if value is not None:
                            found = value
                            break
                    values.append(found)
                else:
                    values.append(
                        call.arg_fn(EvalContext(rows[members[indices[0]]])) if indices else None
                    )
            return values
        first = call.arg_fn(EvalContext(rows[members[0]]))
        return [first] * count
    if kind == "LAST_VALUE":
        if not members:
            return []
        frame = window_pass.frame
        if frame is None and window_pass.order_specs:
            # 带 ORDER BY 而无显式帧时 SQL 默认 RANGE UNBOUNDED PRECEDING TO CURRENT ROW。
            frame = ("RANGE", "unbounded_preceding", 0, "current", 0)
        if frame is not None:
            values = []
            for i in range(count):
                indices = _frame_indices(frame, rows, members, i, window_pass)
                if call.ignore_nulls:
                    found = None
                    for idx in reversed(indices):
                        value = call.arg_fn(EvalContext(rows[members[idx]]))
                        if value is not None:
                            found = value
                            break
                    values.append(found)
                else:
                    values.append(
                        call.arg_fn(EvalContext(rows[members[indices[-1]]])) if indices else None
                    )
            return values
        last = call.arg_fn(EvalContext(rows[members[-1]]))
        return [last] * count
    return _window_aggregate_values(rows, members, call, window_pass)


def _frame_bounds(frame, rows, members, position, window_pass) -> tuple[int, int]:
    """显式帧在 ``position`` 处的半开区间 [lo, hi)（相对 members）。"""
    if frame[0] == "RANGE":
        return _range_span(frame, rows, members, position, window_pass.order_specs)
    return _frame_span(frame, position, len(members))


def _frame_indices(frame, rows, members, position, window_pass) -> list[int]:
    """显式帧经 EXCLUDE 过滤后参与聚合的 member 下标。"""
    lo, hi = _frame_bounds(frame, rows, members, position, window_pass)
    exclude = frame[5] if len(frame) > 5 else None
    if exclude is None or lo >= hi:
        return list(range(lo, hi))
    order_specs = window_pass.order_specs

    def peer_key(idx: int) -> tuple:
        ctx = EvalContext(rows[members[idx]])
        return tuple(_sort_key(fn(ctx), d, n) for fn, d, n in order_specs)

    if exclude == "current_row":
        drop = {position} if lo <= position < hi else set()
    elif not order_specs:
        drop = {position}
    else:
        key = peer_key(position)
        start, end = position, position + 1
        while start > 0 and peer_key(start - 1) == key:
            start -= 1
        while end < len(members) and peer_key(end) == key:
            end += 1
        drop = set(range(start, end))
        if exclude == "ties":
            drop.discard(position)
    return [i for i in range(lo, hi) if i not in drop]


def _frame_span(frame: tuple, position: int, count: int) -> tuple[int, int]:
    """显式 ROWS 帧在 ``position`` 处的半开区间 [lo, hi)（相对 members）。"""
    _, start_kind, start_n, end_kind, end_n = frame[:5]
    if start_kind == "unbounded_preceding":
        lo = 0
    elif start_kind == "preceding":
        lo = max(0, position - start_n)
    elif start_kind == "current":
        lo = position
    elif start_kind == "following":
        lo = position + start_n
    else:
        lo = position
    if end_kind == "unbounded_following":
        hi = count
    elif end_kind == "preceding":
        hi = max(0, position - end_n + 1)
    elif end_kind == "current":
        hi = position + 1
    elif end_kind == "following":
        hi = position + end_n + 1
    else:
        hi = position
    return lo, max(lo, min(count, hi))


def _range_span(frame: tuple, rows, members, position: int, order_specs) -> tuple[int, int]:
    """显式 RANGE 帧在 ``position`` 处的半开区间 [lo, hi)（相对 members）。

    RANGE 按 ORDER BY 列的**值**划帧：``CURRENT ROW`` 含当前行的全部并列行，
    ``<n> PRECEDING/FOLLOWING`` 是相对当前行值加减 n 的数值区间；降序时
    先取负号再按升序比较，NULL 按 NULLS FIRST/LAST 落在 ±∞，与并列行同帧。
    无数值偏移时按**全部** ORDER BY 列组成的tuple 定界，并列要求全列相等。
    """
    count = len(members)
    _, start_kind, start_n, end_kind, end_n = frame[:5]
    if not any(k in ("preceding", "following") for k in (start_kind, end_kind)):
        keys = [
            tuple(
                _asc_order_key(fn(EvalContext(rows[i])), d, n)
                for fn, d, n in order_specs
            )
            for i in members
        ]
        current = keys[position]
        lo = 0
        if start_kind == "current":
            while lo < count and keys[lo] < current:
                lo += 1
        hi = lo
        if end_kind == "unbounded_following":
            hi = count
        elif end_kind == "current":
            while hi < count and keys[hi] <= current:
                hi += 1
        return lo, max(lo, min(count, hi))
    order_fn, descending, nulls_first = order_specs[0]
    nulls_first = descending if nulls_first is None else nulls_first
    inf = math.inf

    def order_key(value):
        if value is None:
            return -inf if nulls_first else inf
        if isinstance(value, bool):
            value = int(value)
        return -value if descending else value

    keys = [order_key(order_fn(EvalContext(rows[i]))) for i in members]
    current = keys[position]

    def bound(kind: str, n):
        if kind == "unbounded_preceding":
            return -inf
        if kind == "unbounded_following":
            return inf
        if kind == "current":
            return current
        return current + (-n if kind == "preceding" else n)

    lo_bound = bound(start_kind, start_n)
    hi_bound = bound(end_kind, end_n)
    lo = 0
    while lo < count and keys[lo] < lo_bound:
        lo += 1
    hi = lo
    while hi < count and keys[hi] <= hi_bound:
        hi += 1
    return lo, max(lo, min(count, hi))


def _ranking_values(rows, members, call, window_pass, *, dense: bool) -> list[Any]:
    """RANK 有并列跳号（1,1,3），DENSE_RANK 不跳（1,1,2）。"""
    if not window_pass.order_specs:
        # 没有 ORDER BY 时整段互为并列。
        return [1] * len(members)
    keys = [
        tuple(
            _sort_key(fn(EvalContext(rows[i])), d, n)
            for fn, d, n in window_pass.order_specs
        )
        for i in members
    ]
    values: list[Any] = []
    rank = 0
    dense_rank = 0
    previous = object()
    for position, key in enumerate(keys):
        if key != previous:
            rank = position + 1
            dense_rank += 1
            previous = key
        values.append(dense_rank if dense else rank)
    return values


class _ReverseOrder:
    """把可比较值包装成降序比较，供多列 RANGE 帧的元组键使用。"""

    __slots__ = ("value",)

    def __init__(self, value):
        self.value = value

    def __eq__(self, other):
        return isinstance(other, _ReverseOrder) and self.value == other.value

    def __lt__(self, other):
        return other.value < self.value

    def __le__(self, other):
        return other.value <= self.value


def _asc_order_key(value: Any, descending: bool, nulls_first: Optional[bool]):
    """归一化成"升序即正确行序"的列键，与 ``_window_order`` 的排序一致。"""
    nf = descending if nulls_first is None else nulls_first
    null_rank = 0 if nf else 1
    if value is None:
        return (null_rank, None)
    return (1 - null_rank, _ReverseOrder(value) if descending else value)


def _distribution_values(rows, members, window_pass, *, cume: bool) -> list[float]:
    """PERCENT_RANK = (rank-1)/(n-1)，CUME_DIST = 当前 peer 组末位/n。"""
    count = len(members)
    if not window_pass.order_specs:
        return [1.0] * count if cume else [0.0] * count
    keys = [
        tuple(
            _sort_key(fn(EvalContext(rows[i])), d, n)
            for fn, d, n in window_pass.order_specs
        )
        for i in members
    ]
    ranks = [0] * count
    values = [0.0] * count
    rank = 0
    group_start = 0
    for position in range(count):
        if position == 0 or keys[position] != keys[position - 1]:
            rank = position + 1
            group_start = position
        ranks[position] = rank
        if position + 1 == count or keys[position + 1] != keys[position]:
            end = float(position + 1)
            for j in range(group_start, position + 1):
                values[j] = end / count
    if cume:
        return values
    if count <= 1:
        return [0.0] * count
    return [(r - 1) / (count - 1) for r in ranks]


def _lag_lead_values(rows, members, call, is_lead: bool) -> list[Any]:
    """LAG/LEAD：取相对偏移那一行的值，越界时用默认值（缺省 NULL）。"""
    values: list[Any] = []
    count = len(members)
    for position in range(count):
        if call.ignore_nulls and call.offset > 0:
            step = 1 if is_lead else -1
            seen = 0
            target = position + step
            found = None
            while 0 <= target < count:
                value = call.arg_fn(EvalContext(rows[members[target]]))
                if value is not None:
                    seen += 1
                    if seen == call.offset:
                        found = value
                        break
                target += step
            if seen == call.offset:
                values.append(found)
            elif call.default_fn is not None:
                values.append(call.default_fn(EvalContext(rows[members[position]])))
            else:
                values.append(None)
        else:
            target = position + call.offset if is_lead else position - call.offset
            if 0 <= target < count:
                values.append(call.arg_fn(EvalContext(rows[members[target]])))
            elif call.default_fn is not None:
                values.append(call.default_fn(EvalContext(rows[members[position]])))
            else:
                values.append(None)
    return values


def _window_aggregate_values(rows, members, call, window_pass) -> list[Any]:
    """窗口聚合，按 SQL 默认帧 RANGE UNBOUNDED PRECEDING TO CURRENT ROW。

    两条容易写错的语义，都在这里落实：

    * 没有 ORDER BY 时，整个分区里的行互为并列（peer），当前行看到的是
      **整个分区**——所以 ``COUNT(*) OVER ()`` 每行都是总行数，不是 1,2,3。
    * 有 ORDER BY 时帧到"当前行的最后一个并列行"为止——所以
      ``SUM(v) OVER (ORDER BY g)`` 里 g 相同的几行看到同一个累计值。

    实现上按并列组推进：先把整组并行的行喂进累加器，再把此刻的累计值
    写给组内每一行。一次遍历，O(n)。
    """
    acc = _Accumulator(
        AggSpec(call.kind, call.arg_fn, call.distinct, call.result_type)
    )
    values: list[Any] = []

    if window_pass.frame is not None:
        # 显式帧：每行按自己的帧切片重新累加，帧为空时给出空累加器结果。
        frame = window_pass.frame
        for position, row_index in enumerate(members):
            row_acc = _Accumulator(
                AggSpec(call.kind, call.arg_fn, call.distinct, call.result_type)
            )
            for idx in _frame_indices(frame, rows, members, position, window_pass):
                row_acc.update(EvalContext(rows[members[idx]]))
            values.append(row_acc.result())
        return values

    if not window_pass.order_specs:
        # 无 ORDER BY：整个分区是一个并列组。
        for row_index in members:
            acc.update(EvalContext(rows[row_index]))
        return [acc.result()] * len(members)

    order_specs = window_pass.order_specs

    def peer_key(row_index: int) -> tuple:
        ctx = EvalContext(rows[row_index])
        return tuple(_sort_key(fn(ctx), d, n) for fn, d, n in order_specs)

    position = 0
    while position < len(members):
        key = peer_key(members[position])
        end = position + 1
        while end < len(members) and peer_key(members[end]) == key:
            end += 1
        for row_index in members[position:end]:
            acc.update(EvalContext(rows[row_index]))
        value = acc.result()
        values.extend([value] * (end - position))
        position = end
    return values


def _describe_plan(
    node: PlanNode,
    depth: int = 0,
    profile: Optional[dict[int, list]] = None,
    pruned: Optional[dict[int, int]] = None,
    calibration: Optional[dict[str, float]] = None,
) -> Iterator[str]:
    prefix = "  " * depth
    line = prefix + node.describe()
    if node.estimated is not None:
        est = node.estimated
        line += (
            f" (rows≈{est.rows:.0f} cpu≈{est.cpu:.0f} "
            f"confidence={est.confidence}"
        )
        if est.reason:
            line += f"; reason={est.reason}"
        line += ")"
    if profile is not None:
        entry = profile.get(id(node))
        if entry is None:
            line += " (never executed)"
        else:
            total_ms, calls, rows = entry
            line += (
                f" (actual time={total_ms / calls:.2f} ms rows={rows} "
                f"loops={calls})"
            )
    if pruned is not None:
        skipped = pruned.get(id(node))
        if skipped:
            line += f" pages_pruned={skipped}"
    if calibration:
        rel = calibration.get(type(node).__name__, 1.0)
        if abs(rel - 1.0) > 0.01:
            line += f" (cal×{rel:.2f})"
    yield line
    for detail in node.explain_details():
        yield "  " * depth + "  " + detail
    for child in node.children():
        yield from _describe_plan(child, depth + 1, profile, pruned, calibration)


def _plan_node_names(plan: PlanNode) -> list[str]:
    """先序收集计划树中的算子类名（去重）。"""
    out: list[str] = []
    seen: set[str] = set()

    def walk(node: PlanNode) -> None:
        name = type(node).__name__
        if name not in seen:
            seen.add(name)
            out.append(name)
        for child in node.children():
            walk(child)

    walk(plan)
    return out


def _ast_template(obj) -> str:
    """把 AST 中的字面量替换成 ``?``，得到与参数无关的查询模板指纹。"""
    if isinstance(obj, Literal):
        return "?"
    if is_dataclass(obj) and not isinstance(obj, type):
        parts = []
        for f in fields(obj):
            if f.name in ("line", "col"):
                continue
            parts.append(f"{f.name}={_ast_template(getattr(obj, f.name))}")
        return f"{type(obj).__name__}({','.join(parts)})"
    if isinstance(obj, (list, tuple)):
        return "[" + ",".join(_ast_template(x) for x in obj) + "]"
    if isinstance(obj, dict):
        return "{" + ",".join(f"{k}={_ast_template(v)}" for k, v in sorted(obj.items())) + "}"
    if isinstance(obj, set):
        return "{" + ",".join(sorted(_ast_template(x) for x in obj)) + "}"
    return str(obj)


def _hbo_bucket(catalog, stmt) -> str:
    """参数敏感桶：按 WHERE 中谓词列的实际/估计选择率对数分桶。"""
    parts: list[str] = []

    def walk(expr) -> None:
        if isinstance(expr, BinaryOp):
            if expr.op in ("=", "<", "<=", ">", ">=", "LIKE") and isinstance(
                expr.left, ColumnRef
            ) and isinstance(expr.right, Literal):
                col = expr.left.name.lower()
                val = expr.right.value
                tname = getattr(expr.left, "table", "")
                table = None
                if tname:
                    try:
                        table = catalog.get_table(tname)
                    except Exception:
                        # CTE / 派生表别名不是基表，参数桶退化为字面量量级
                        table = None
                if table is None:
                    matches = [t for t in catalog.tables.values() if col in t.column_names]
                    table = matches[0] if len(matches) == 1 else None
                sel = None
                if table is not None:
                    cs = table.column_stats.get(col)
                    if cs is not None and cs.n_distinct > 0 and expr.op == "=":
                        sel = min(1.0, 1.0 / cs.n_distinct)
                tier = int(-math.log10(max(sel, 1e-6))) if sel is not None else -1
                lit_tier = (
                    int(math.log10(abs(val) + 1))
                    if isinstance(val, (int, float)) and not isinstance(val, bool)
                    else len(str(val)) % 8
                )
                parts.append(
                    f"{(table.name if table else tname)}.{col}{expr.op}:{tier}#{lit_tier}"
                )
            else:
                walk(expr.left)
                walk(expr.right)

    where = getattr(stmt, "where", None)
    if where is None:
        where = getattr(getattr(stmt, "select", None), "where", None)
    if where is not None:
        walk(where)
    return "|".join(sorted(parts))[:200]


class _GraceHashSpill:
    """长度前缀 pickle 分区文件；build/probe 双侧共用同一键哈希分区。"""

    def __init__(self, partitions: int):
        self._partitions = partitions
        self._tmp = tempfile.TemporaryDirectory(prefix="lumendb-hjoin-")
        root = self._tmp.name
        self._build_files = [
            open(os.path.join(root, f"b{i}.bin"), "w+b") for i in range(partitions)
        ]
        self._probe_files = [
            open(os.path.join(root, f"p{i}.bin"), "w+b") for i in range(partitions)
        ]
        self._loaded: dict[int, dict[tuple, list[tuple]]] = {}

    @staticmethod
    def _write(fp, obj) -> None:
        blob = pickle.dumps(obj, protocol=pickle.HIGHEST_PROTOCOL)
        fp.write(struct.pack("<I", len(blob)))
        fp.write(blob)

    @staticmethod
    def _read_all(fp) -> list:
        fp.seek(0)
        data = fp.read()
        out = []
        pos = 0
        size_total = len(data)
        while pos + 4 <= size_total:
            (size,) = struct.unpack_from("<I", data, pos)
            pos += 4
            out.append(pickle.loads(data[pos : pos + size]))
            pos += size
        return out

    def _pid(self, key) -> int:
        return 0 if key is None else hash(key) % self._partitions

    def add_build(self, key, row) -> None:
        self._write(self._build_files[self._pid(key)], (key, row))

    def add_probe(self, key, row) -> None:
        self._write(self._probe_files[self._pid(key)], (key, row))

    def build_buckets(self, pid: int) -> dict[tuple, list[tuple]]:
        if pid not in self._loaded:
            buckets: dict[tuple, list[tuple]] = {}
            for key, row in self._read_all(self._build_files[pid]):
                buckets.setdefault(key, []).append(row)
            self._loaded[pid] = buckets
        return self._loaded[pid]

    def probe_rows(self, pid: int) -> list:
        return self._read_all(self._probe_files[pid])

    def close(self) -> None:
        for fp in self._build_files + self._probe_files:
            try:
                fp.close()
            except OSError:
                pass
        self._tmp.cleanup()


def _plan_quality_warnings(
    plan: PlanNode, profile: dict[int, list]
) -> list[str]:
    """计划质量告警与 q-error 根因归因（SWatcher+/QPR-detection 式反馈闭环）。

    EXPLAIN ANALYZE 时对每个带估计的节点比较「估计行数 vs 实际行数」：
    偏差超过 10×（两个方向都算）说明优化器选计划时依据的统计已失真——
    要么统计过期（跑 ANALYZE），要么物理选择与 workload 不匹配
    （SHOW INDEX/CLUSTER SUGGESTIONS）。告警文本直接给出下一步动作。
    按节点深度溯源：最深的超阈值节点是首个估计失真的「误差源头」，其余
    告警标为「上游级联」，避免把连锁放大误认成多个独立病因（q-error，
    Moerkotte et al., VLDB 2009）。
    """
    hits: list[tuple[int, PlanNode, float, int, float]] = []

    def walk(node: PlanNode, depth: int) -> None:
        # Scan 节点不告警：它的"实际行数"是页级剪枝后的读入量，zone map
        # 合法地把它压到估计值以下（聚集表的顺序扫描读 91 行而不是 2000
        # 行是正确行为，不是估计失真）。告警只看输出基数节点。
        if not isinstance(node, Scan):
            est = getattr(node, "estimated", None)
            if est is not None and est.rows > 0:
                entry = profile.get(id(node))
                if entry is not None and entry[2] > 0:
                    ratio = entry[2] / est.rows
                    if ratio > 10 or ratio < 0.1:
                        hits.append(
                            (depth, node, est.rows, entry[2], max(ratio, 1 / ratio))
                        )
        for child in node.children():
            walk(child, depth + 1)

    walk(plan, 0)
    if not hits:
        return []
    # 最深（最先失真）的节点为根因；同深度取先序遍历第一个。
    source_depth = max(h[0] for h in hits)
    source_index = next(i for i, h in enumerate(hits) if h[0] == source_depth)
    warnings: list[str] = []
    for index, (_depth, node, est_rows, actual_rows, deviation) in enumerate(hits):
        attribution = "【误差源头】" if index == source_index else "（上游级联）"
        warnings.append(
            f"⚠ 计划质量告警：{node.describe()} 估计 "
            f"{est_rows:.0f} 行、实际 {actual_rows} 行"
            f"（偏差 {deviation:.0f}×）{attribution}——统计可能过期或物理选择"
            "不当；跑 ANALYZE，或查看 SHOW INDEX/CLUSTER SUGGESTIONS"
        )
    return warnings


def _plan_order_inversion_warnings(
    plan: PlanNode, profile: dict[int, list]
) -> list[str]:
    """PLANSIEVE 式子计划相对次序翻转告警（arXiv:2501.16544）。

    即使单个算子的 q-error 未越过阈值，两个兄弟子计划在「估计基数」与
    「实际基数」下的大小次序相反，也意味着优化器按错误次序选了连接构建侧
    / 访问路径，存在次优计划风险。只在两侧估计与实际都拉开 ≥2× 时告警，
    避免近似并列引发噪声。
    """
    warnings: list[str] = []

    def walk(node: PlanNode) -> None:
        children = node.children()
        for left, right in zip(children, children[1:]):
            l_est = getattr(getattr(left, "estimated", None), "rows", None)
            r_est = getattr(getattr(right, "estimated", None), "rows", None)
            l_entry = profile.get(id(left))
            r_entry = profile.get(id(right))
            if (
                l_est is None
                or r_est is None
                or l_est <= 0
                or r_est <= 0
                or l_entry is None
                or r_entry is None
            ):
                continue
            l_act, r_act = l_entry[2], r_entry[2]
            if l_act <= 0 or r_act <= 0:
                continue
            est_gap = max(l_est, r_est) / min(l_est, r_est)
            act_gap = max(l_act, r_act) / min(l_act, r_act)
            if est_gap < 2 or act_gap < 2:
                continue
            if (l_est > r_est) == (l_act > r_act):
                continue
            warnings.append(
                f"⚠ 子计划次序翻转（PLANSIEVE）：{node.describe()} 两侧估计 "
                f"{l_est:.0f}/{r_est:.0f} 行、实际 {l_act}/{r_act} 行"
                "——连接构建侧/访问路径可能次优；跑 ANALYZE 更新统计"
            )
        for child in children:
            walk(child)

    walk(plan)
    return warnings


def _to_column(col_def):
    from ..catalog.schema import Column
    from ..sql.ast import Literal

    default = None
    if col_def.default is not None:
        if not isinstance(col_def.default, Literal):
            raise NotSupportedError(
                "DEFAULT 目前只支持字面常量",
                hint="默认值不能引用列或函数",
            )
        value = col_def.default.value
        if value is not None:
            try:
                value = col_def.type.coerce(value)
            except ValueError as exc:
                raise TypeMismatchError(
                    f"列 {col_def.name} 的默认值类型不匹配",
                    detail=str(exc),
                ) from exc
        default = value

    return Column(
        name=col_def.name.lower(),
        type=col_def.type,
        nullable=col_def.nullable,
        primary_key=col_def.primary_key,
        default=default,
    )


__all__ = ["Executor", "Result", "ColumnMeta"]
