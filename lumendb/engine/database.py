"""数据库门面：把存储、目录、执行器组装成一个可用的对象。

CLI 与 PostgreSQL 协议服务端都只依赖这一层，它们不需要知道页、WAL、B+ 树。
"""

from __future__ import annotations

import threading
import logging
import contextlib
import json
import os
import struct
import time
from bisect import bisect_right
from collections import deque
from dataclasses import fields, is_dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Optional, Sequence

from ..catalog.catalog import Catalog
from ..storage.commit_ledger import format_commit_time
from ..catalog.recoverable import choose_recoverable_root
from ..catalog.store import (
    CatalogStore,
    decode_catalog_payload,
    encode_catalog_payload,
    encode_chain_header,
    split_chain_blob,
)
from ..errors import (
    BinderError,
    CatalogError,
    NotSupportedError,
    PageNotFoundError,
    SerializationError,
    StorageError,
    TransactionError,
)
from ..sql.ast import (
    PURE_READ_STATEMENTS,
    Begin,
    Commit,
    ReleaseSavepoint,
    Rollback,
    RollbackToSavepoint,
    Savepoint,
    SetConstraints,
    Vacuum,
    VacuumCatalog,
)
from ..sql.parser import parse_sql
from ..storage.bufferpool import BufferPoolManager
from ..storage.commit_ledger import CommitLedger
from ..storage.history import HistoryWindow
from ..storage.lock import LockManager
from ..storage.pager import (
    ABORT_MODE_LOGICAL,
    ABORT_MODE_PHYSICAL,
    ABORT_MODE_UNKNOWN,
    DiskManager,
    META_OFF_CATALOG_ROOT,
)
from ..storage.page import INVALID_PAGE_ID, PAGE_SIZE, PageType
from ..storage.recovery import RecoveryManager
from ..storage.txn import Transaction, TransactionManager, TxnState
from ..storage.wal import WAL
from ..storage.wal_segments import SegmentedWAL
from .executor import (
    Executor,
    Result,
    _ROW_LAYOUT_CHANGING_STATEMENTS,
    _SCHEMA_CHANGING_STATEMENTS,
)

_log = logging.getLogger(__name__)


class _FairRLock:
    """FIFO 重入锁，避免读语句风暴把写语句饿死。

    ``threading.RLock`` 不保证公平：多个只读线程释放后立刻重新竞争，等待中
    的写线程可能长期拿不到锁（实测 400 行 INSERT + 3 个 COUNT 读者要 477s）。
    这里给每个非重入等待者排一个 ticket，释放时唤醒所有等待者、只让队首进入；
    新来的读者排到写者后面，写者不会被无限插队。跨线程释放语义与
    ``_CrossThreadRLock`` 一致（保存点事务需要）。
    """

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._owner: Optional[int] = None
        self._depth = 0
        self._waiters: deque[object] = deque()

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        me = threading.get_ident()
        with self._condition:
            if self._owner == me:
                self._depth += 1
                return True
            if not blocking:
                return False
            ticket = object()
            self._waiters.append(ticket)
            try:
                deadline = None if timeout is None or timeout < 0 else time.monotonic() + timeout
                while self._owner is not None or self._waiters[0] is not ticket:
                    if deadline is None:
                        self._condition.wait()
                    else:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            self._waiters.remove(ticket)
                            self._condition.notify_all()
                            return False
                        self._condition.wait(remaining)
            except BaseException:
                if ticket in self._waiters:
                    self._waiters.remove(ticket)
                self._condition.notify_all()
                raise
            self._waiters.popleft()
            self._owner = me
            self._depth = 1
            return True

    def release(self) -> None:
        with self._condition:
            if self._depth <= 0:
                raise RuntimeError("release unlocked lock")
            self._depth -= 1
            if self._depth == 0:
                self._owner = None
                self._condition.notify_all()

    def __enter__(self) -> "_FairRLock":
        self.acquire()
        return self

    def __exit__(self, *exc_info) -> None:
        self.release()

    @property
    def waiters(self) -> int:
        with self._condition:
            return len(self._waiters)


class _CrossThreadRLock:
    """可跨线程释放的重入锁。

    线协议把每条语句丢进线程池执行，事务级保存点却要把写者锁一直握到
    COMMIT/ROLLBACK。``threading.RLock`` 的释放必须由加锁线程完成，保存点
    事务跨 worker 时会在 COMMIT 路径抛 "cannot release a lock owned by
    another thread"。这里保留同线程重入语义，但允许持有者之外的线程释放：
    锁的互斥性由 ``_owner`` 与条件变量维护，谁释放只影响深度计数。
    """

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._owner: Optional[int] = None
        self._depth = 0

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        me = threading.get_ident()
        with self._condition:
            if not blocking and self._owner not in (None, me):
                return False
            if timeout is not None and timeout >= 0:
                # 目前没有调用方用超时；保留参数兼容 threading.Lock 签名。
                deadline = time.monotonic() + timeout
                while self._owner not in (None, me):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    self._condition.wait(remaining)
            else:
                while self._owner not in (None, me):
                    self._condition.wait()
            self._owner = me
            self._depth += 1
            return True

    def release(self) -> None:
        with self._condition:
            if self._depth <= 0:
                raise RuntimeError("release unlocked lock")
            self._depth -= 1
            if self._depth == 0:
                self._owner = None
                self._condition.notify()

    def __enter__(self) -> "_CrossThreadRLock":
        self.acquire()
        return self

    def __exit__(self, *exc_info) -> None:
        self.release()

    def _is_owned(self) -> bool:
        """兼容内部诊断：当前线程是否持有这把锁。"""
        with self._condition:
            return self._owner == threading.get_ident()


# 纯读语句：不开写者锁、不改任何页。名单由 AST 自动收集（见
# ``lumendb/sql/ast.py``），Database 与 Executor 共用这一份，避免再漂。
_PURE_READ_STATEMENTS = PURE_READ_STATEMENTS

# 只读副本允许的语句 = 纯读 + 事务/保存点控制（它们只动本会话状态）。
_READ_ONLY_STATEMENTS = _PURE_READ_STATEMENTS | {
    "Checkpoint",
    "Begin",
    "Commit",
    "Rollback",
    "Savepoint",
    "ReleaseSavepoint",
    "RollbackToSavepoint",
    "SetConstraints",
}


def _is_read_only_statement(statement: object) -> bool:
    return type(statement).__name__ in _READ_ONLY_STATEMENTS


def _contains_as_of(node: Any, seen: Optional[set[int]] = None) -> bool:
    """AST 里是否含 ``AS OF SYSTEM TIME``（含子查询/派生表/EXPLAIN 内部）。"""
    if seen is None:
        seen = set()
    if id(node) in seen:
        return False
    if hasattr(node, "__dataclass_fields__") and not isinstance(node, type):
        seen.add(id(node))
        if getattr(node, "as_of_lsn", None) is not None:
            return True
        # 直接遍历实例 __dict__：``dataclasses.fields`` 每次都要建 Field 元组，
        # 而这条路径在**每条语句**上都要走一遍（DDL 密集时能占到毫秒级）。
        for value in vars(node).values():
            if _contains_as_of(value, seen):
                return True
        return False
    if isinstance(node, (list, tuple, set, frozenset)):
        for item in node:
            if _contains_as_of(item, seen):
                return True
    elif isinstance(node, dict):
        for item in node.values():
            if _contains_as_of(item, seen):
                return True
    return False

#: 会重排/重写堆页的语句：VACUUM 重排 RID 并重建索引，TRUNCATE 清空页链，
#: ALTER TYPE / DROP COLUMN 走 shadow heap（写新页再切根）。这些操作期间，
#: 一个正在扫页的 SELECT 会读到"槽位表已改、记录已搬走"的中间态——所以它们
#: 必须与所有在途只读语句互斥，而不只是与写语句互斥。
_STRUCTURAL_STATEMENTS = {
    "Vacuum",
    "Truncate",
    "AlterTableAlterType",
    "AlterTableDropColumn",
}





def _blocks_active_readers(statement) -> bool:
    """DDL 是否会让旧快照读到切换后的新结构。

    ``ALTER TABLE`` 的任何子命令都会改目录里的表定义；旧快照事务在 DDL
    之后继续查询时，可能按新列布局解码旧计划，或看到新列默认值，破坏
    快照隔离。``TRUNCATE`` 更是直接换掉页链；``DROP TABLE/VIEW/INDEX`` 与
    ``REINDEX`` 会让旧快照手里的对象/索引根失效。``CREATE TABLE`` / 新建
    索引不影响已有表的快照，不必为此挡住只读事务。
    """
    if statement is None:
        return False
    name = type(statement).__name__
    return (
        name == "Truncate"
        or name.startswith("AlterTable")
        or name in {"DropTable", "DropView", "DropIndex", "Reindex"}
    )


class Database:
    def __init__(
        self,
        path: str | Path,
        *,
        pool_size: int = 64,
        checkpoint_wal_bytes: int = 8 * 1024 * 1024,
        checkpoint_every_commits: int = 0,
        commit_ledger_max_entries: int = 100_000,
        commit_ledger_writeable: bool = False,
        wal_segment_bytes: int = 1024 * 1024,
        read_only: bool = False,
        write_fence: Optional[Callable[[], None]] = None,
        commit_barrier: Optional[Callable[[int], None]] = None,
        async_commit_interval_ms: int = 0,
        wal_retain_lsn: int = 0,
        fence_path: str | Path | None = None,
        lease_path: str | Path | None = None,
        node_id: str = "primary",
        concurrent_dml: bool = False,
        logical_savepoints: bool = True,
        vacuum_online_max_versions: int = 250_000,
        catalog_history_limit: int = 1000,
        catalog_history_cache_bytes: int = 16 * 1024 * 1024,
        catalog_history_bytes: int = 0,
        history_retention_us: int = 0,
        autovacuum: bool = True,
        autovacuum_threshold: int = 50,
        autovacuum_scale_percent: int = 10,
        autovacuum_pages: int = 0,
        autovacuum_interval_ms: int = 0,
    ) -> None:
        self.path = Path(path)
        self.path.mkdir(parents=True, exist_ok=True)
        self._read_only = read_only
        #: 提交账本跨 checkpoint 保留最近 ``commit_ledger_max_entries`` 条
        #: ``(xid, commit_lsn)``；SHOW COMMIT LOG 与 AS OF 都从这里恢复历史，
        #: 不再只依赖当前 WAL 窗口。
        self.commit_ledger = CommitLedger(
            self.path / "commit-ledger.bin",
            max_entries=commit_ledger_max_entries,
            read_only=read_only and not commit_ledger_writeable,
        )
        version_cap = int(vacuum_online_max_versions)
        if version_cap <= 0:
            raise ValueError("vacuum_online_max_versions 必须是正整数")
        catalog_limit = int(catalog_history_limit)
        if catalog_limit <= 0:
            raise ValueError("catalog_history_limit 必须是正整数")
        self._catalog_history_limit = catalog_limit
        cache_bytes = int(catalog_history_cache_bytes)
        if cache_bytes < 0:
            raise ValueError("catalog_history_cache_bytes 不能为负")
        self._catalog_history_cache_bytes = cache_bytes
        history_bytes = int(catalog_history_bytes)
        if history_bytes < 0:
            raise ValueError("catalog_history_bytes 不能为负")
        #: 目录版本历史的页数预算（0 = 只按版本数裁剪）。按 4096 字节一页换算；
        #: 不足一页时按一页算，保证至少能留一版。
        self._catalog_history_page_budget = (
            max(1, history_bytes // 4096) if history_bytes > 0 else 0
        )
        #: 在线 VACUUM 一次性建立版本链索引的物理版本上限。默认 250,000；
        #: 超限失败关闭，提示改用离线 VACUUM。产品可按内存预算调低/调高。
        self._vacuum_online_max_versions = version_cap
        retention_us = int(history_retention_us)
        if retention_us < 0:
            raise ValueError("history_retention_us 不能为负")
        #: 自动保留最近这么长时间的历史：VACUUM 不带 RETAIN 时，把结构下界
        #: 停在“当前时刻 - retention”对应的提交点，而不是一律推进到最新。
        #: 0 = 关闭（默认），行为与以前一致。
        self._history_retention_us = retention_us
        floor = int(autovacuum_threshold)
        if floor <= 0:
            raise ValueError("autovacuum_threshold 必须是正整数")
        scale = int(autovacuum_scale_percent)
        if scale < 0:
            raise ValueError("autovacuum_scale_percent 不能为负")
        #: 自动回收死行：提交后若某表的死行数跨过 max(threshold, scale% ×
        #: ANALYZE 行数) 且表上已经没别的活跃事务，就顺手做一次离线 VACUUM。
        #: 默认开启。阈值与 PG 的 autovacuum 同形状：小表靠绝对下限兜底，
        #: 大表按比例放开，避免大表每删几行就重排一次。
        self._autovacuum_enabled = bool(autovacuum)
        self._autovacuum_threshold = floor
        self._autovacuum_scale_percent = scale
        window = int(autovacuum_pages)
        if window < 0:
            raise ValueError("autovacuum_pages 不能为负")
        #: 自动回收一次最多收多少页（0 = 整表离线回收，行为与以前一致）。
        #: 非零时改走按页增量路径：只做 tombstone + ``compact``，不重排页、
        #: 不重建索引，因此**不必**独占等所有活跃事务退出，大表也不会因为
        #: 一次回收就停顿整表——这正是 PG 的 autovacuum 与小事务共存的做法。
        self._autovacuum_pages = window
        interval_ms = int(autovacuum_interval_ms)
        if interval_ms < 0:
            raise ValueError("autovacuum_interval_ms 不能为负")
        #: 后台回收的 naptime（秒）。0 = 不起后台线程，只靠提交路径的钩子
        #: （与以前一致）。非零时按 PG 的 autovacuum_naptime 同形状：睡够就醒
        #: 一次扫一遍目录，死行够阈值的表当场收；提交点记欠账时也会提前叫醒。
        self._autovacuum_interval = interval_ms / 1000.0
        #: 自动回收进行中：它自己的提交也必须走 ``commit_transaction``，
        #: 这个标志防止递归再触发一轮。
        self._in_autovacuum = False
        #: 提交点上条件不满足（自己还占着读者名额 / 写者锁，或别人还在跑）
        #: 时记下的欠账，由 ``run_pending_autovacuum`` 在语句退出所有门之后收。
        self._autovacuum_pending = False
        #: 后台回收线程的睡眠/唤醒通道。``_autovacuum_stop`` 一旦置真就不再
        #: 复位：close 之后这个库句柄不该再干活。
        self._autovacuum_cv = threading.Condition()
        self._autovacuum_stop = False
        self._autovacuum_worker: Optional[threading.Thread] = None
        #: 同一时刻只允许一条路径真的去收：提交点（语句线程）和后台线程
        #: 可能同时判定"该收了"，重复跑一遍只是白扫页。
        self._autovacuum_gate = threading.Lock()
        #: 写并发模式：DML 不拿 ``_write_lock``，改由行/键锁 + 页 latch +
        #: ``read_guard`` 与 DDL/close 互斥。默认关闭；环境变量可让全套测试
        #: 用同一条路径跑一遍（CI 门禁用）。
        if not concurrent_dml:
            concurrent_dml = os.environ.get("LUMEN_CONCURRENT_DML") == "1"
        self._concurrent_dml = concurrent_dml
        #: 保存点走行级逻辑 undo（实验）：不拿全局写者锁，靠逐条堆写逆操作
        #: 撤回。只覆盖 DML；事务内 DDL/TRUNCATE/VACUUM 会被拒绝。
        self._logical_savepoints = bool(logical_savepoints and concurrent_dml)
        if fence_path is not None:
            # 共享 fencing marker：旧主库崩溃重启后重新打开数据库时，必须
            # 立即知道"别的节点已经被提升过"，否则裸 Database 打开不检查
            # fence，重启后的旧主库会双写。非只读打开时立即校验；若调用方
            # 没给更强的写围栏（租约），就把 fence 的 assert_writable 持续
            # 接进写路径（每笔写重读 marker，别的节点后来提升也能立即停写）。
            from ..replication.fence import PromotionFence

            fence = PromotionFence(fence_path, node_id=node_id)
            if not read_only:
                fence.assert_writable()
                if write_fence is None:
                    write_fence = fence.assert_writable
        if lease_path is not None:
            # TTL 写租约：与 fence 同源的重启防护。租约文件持有者不是自己
            # 且未过期 → 旧主库重启后不能写；过期则放行（等待重新 acquire
            # 的语义由调用方处理）。持续检查同样接进写路径。
            from ..replication.lease import Lease, LeaseFence

            lease = Lease(lease_path, node_id)
            if not read_only:
                lease.assert_writable()
                if write_fence is None:
                    write_fence = LeaseFence(lease).assert_writable
        self._write_fence = write_fence
        #: 同步复制的提交屏障（参数是 COMMIT 记录的 LSN）。
        self._commit_barrier = commit_barrier
        #: **异步提交**（等价 PostgreSQL 的 ``synchronous_commit = off``）。
        #:
        #: ``0``（默认）= 每次提交都等自己的 COMMIT 记录 fsync 完才返回，
        #: 语义与以前完全一致。``>0`` = 提交立即返回，由后台线程最多每 N 毫秒
        #: fsync 一次；掉电会丢掉“最后一次刷盘之后”的提交。
        #:
        #: 为什么这是**唯一**能把写吞吐抬上一个量级的杠杆：实测单条自动提交
        #: INSERT 在 4096B 页引擎里 CPU 约 0.4~0.7ms，而一次 fsync 约 1.1ms
        #: ——fsync 占掉了 56% 的墙钟。“不等 fsync”实测 665 → 2468~3842 行/秒。
        #:
        #: 安全性靠一条早就存在的不变量：**任何脏页落盘前都会
        #: ``wal.flush_upto(page_lsn)``**（见 ``bufferpool`` 模块说明）。所以掉电
        #: 只会丢掉“日志还没刷、页也还没写”的那些提交，恢复出来的状态仍是
        #: 一致的前缀，不会出现“页改了但日志没了”。
        self._async_commit_interval_ms = max(0, int(async_commit_interval_ms))
        if self._async_commit_interval_ms and commit_barrier is not None:
            raise NotSupportedError(
                "异步提交与同步复制的提交屏障不能同时启用",
                detail=(
                    "同步复制要求 COMMIT OK 之前多数派已经持有该 LSN，"
                    "而异步提交连本地 fsync 都还没做"
                ),
                hint="用同步复制时把 async_commit_interval_ms 保持为 0",
            )
        # 写路径串行化：既保护单文件 DiskManager，也作为基准备份的写冻结门。
        self._write_lock = _CrossThreadRLock()
        #: **引擎级语句锁**：Executor 把每条语句的状态（binder / 参数 / CTE
        #: 作用域 / 递归工作表）存在实例字段上，所以同一个 Database 上不能
        #: 有两条语句同时在跑。读语句不走 ``_write_lock``（备份期间要能继续
        #: 读），于是"两个线程同时 SELECT"会互相覆盖 binder，拿到对方的参数
        #: 或丢失 CTE 作用域。
        #:
        #: 这把锁只包住"引擎执行"这一段：它是 RLock、不参与 quiesce，
        #: close()/snapshot() 仍然只拿 ``_write_lock``，所以"备份时读可以继续"
        #: 的语义不变。线协议每会话一个执行器（``make_executor``），多会话
        #: 语句已隔离；``Database.execute`` 仍单执行器，这条路径保留 L1。
        self._statement_lock = _FairRLock()
        self.disk = DiskManager(self.path / "lumendb.data")
        # 兼容旧库：如果已有单文件 WAL，继续用它；新库默认使用分段 WAL，
        # 这样 checkpoint 后可以回收旧段。
        legacy_wal = self.path / "lumendb.wal"
        if legacy_wal.exists():
            self.wal = WAL(legacy_wal)
        else:
            self.wal = SegmentedWAL(
                self.path / "wal", segment_bytes=wal_segment_bytes
            )
        # 复制槽的启动顺序：在恢复和任何自动 checkpoint 之前就恢复保留点，
        # 否则主库重启后的第一次 checkpoint 可能把槽位之前的段回收掉。
        if wal_retain_lsn > 0 and isinstance(self.wal, SegmentedWAL):
            self.wal.retain_lsn = wal_retain_lsn
        self.bp = BufferPoolManager(self.disk, self.wal, pool_size=pool_size)
        self.bp.logical_abort = concurrent_dml
        # 中止模式是库的持久属性，不是打开参数：掉电恢复后 fsck 要区分
        # "逻辑中止留下的未提交插入"（不是损坏）和"物理 undo 被跳过的真损坏"。
        # 每种模式只写一次——首次打开（新库或旧库升级）时定下来，之后不同参数
        # 重开不再覆盖（否则默认参数重开一个并发库会把 LOGICAL 改回 PHYSICAL，
        # 检查器又开始假阳性）。必须在 recovery 之前落盘。
        if self.disk.meta.abort_mode == ABORT_MODE_UNKNOWN:
            self.disk.meta.abort_mode = (
                ABORT_MODE_LOGICAL if self._concurrent_dml else ABORT_MODE_PHYSICAL
            )
            self.disk._persist_meta()
            self.disk.sync()
        #: 关闭标志：放在 TransactionManager 之前，提交点围栏回调在初始化
        #: 阶段就能安全读取它。
        self._closed = False
        #: 正在执行的只读语句数；close() 要等它们退出再关磁盘句柄。
        self._readers = 0
        #: 结构性写（VACUUM / TRUNCATE / shadow heap 重写）正在独占期间为 True：
        #: 新的只读语句必须等它结束，否则会读到重排中的页。
        self._no_readers = False
        #: 读者计数用独立的小锁，不再借 ``_write_lock``。并发 DML 的每条语句
        #: 都要进出 ``read_guard``；如果这里拿写者锁，等于把并发语句重新串行
        #: 到同一把全局锁上（实测 4 线程插入吞吐反而低于默认模式）。
        #: ``exclusive_guard`` / ``close`` 仍持有 ``_write_lock`` 挡住默认写者，
        #: 再通过本 Condition 等读者退出。
        self._readers_lock = threading.Lock()
        self._readers_cv = threading.Condition(self._readers_lock)
        #: 锁管理器：写语句在 ``Executor.run`` 里申请事务级写者锁（单写者模型）。
        self.locks = LockManager()
        self.txns = TransactionManager(
            self.disk,
            self.wal,
            self.bp,
            self.locks,
            # 提交点也用统一入口：它同时检查 fence 与 _closed。只传裸
            # _write_fence 会让"关闭后仍提交"漏过关闭检查。
            write_fence=self.assert_writable,
            commit_barrier=self._commit_barrier,
            async_commit_interval_ms=self._async_commit_interval_ms,
        )
        self._checkpoint_wal_bytes = checkpoint_wal_bytes
        self._checkpoint_every_commits = max(0, checkpoint_every_commits)
        self._commits_since_checkpoint = 0

        # 历史读窗口必须在恢复之前建：recover() 结束时自己会做一次
        # checkpoint，那个位置只登记 checkpoint LSN，不再限制历史读。
        # 结构下界（VACUUM/DDL）从元数据页恢复；账本下界取持久账本最老提交。
        ledger_entries = self.commit_ledger.entries()
        ledger_floor = ledger_entries[0][1] if ledger_entries else 0
        self.history = HistoryWindow(
            self.disk.meta.checkpoint_lsn,
            structural_floor_lsn=self.disk.meta.history_floor_lsn,
            ledger_floor_lsn=ledger_floor,
            persist_structural=self._persist_history_floor,
        )
        self.recovery = RecoveryManager(
            self.disk,
            self.wal,
            self.bp,
            self.txns,
            self.history,
            self.commit_ledger,
        )
        # 先装持久账本，再叠加 WAL 窗口内的提交：两者按 LSN 合并排序，
        # 同 xid 取更大的 LSN，避免 checkpoint 与裁剪之间的重复条目。
        self.txns.install_commit_lsns(dict(self.commit_ledger.entries()))
        self.txns.install_commit_times(
            {
                xid: stamp
                for xid, _lsn, stamp in self.commit_ledger.stamped_entries()
                if stamp
            }
        )
        self.recovery_report = self.recovery.recover()
        # 恢复 redo 之后再复核空闲表：持久表可能落后于最后一次分配，
        # 已被重新分配的页现在页头不是 FREE，必须从表中剔除。
        self.disk.validate_free_list()
        self.txns.install_commit_lsns(self.recovery_report.commit_lsns)
        commit_entries = self.txns.commit_log()
        if commit_entries:
            self.history.observe_ledger(commit_entries[0][1])

        self.catalog = Catalog(
            CatalogStore(self.bp),
            history_limit=self._catalog_history_limit,
            history_cache_bytes=self._catalog_history_cache_bytes,
            history_page_budget=self._catalog_history_page_budget,
        )
        #: 掉电后 page 0 可能指着"最新但打不开"的一版（loser 事务写的，
        #: 引用的堆/索引根页还没落盘）。先把根页往回退到第一版能用的，
        #: 再做一次 load；否则打开库会卡在"页 N 不是目录页"上。
        self.catalog_fallback = self._resolve_catalog_root()
        self.catalog.load()
        self.executor = Executor(
            self.bp,
            self.catalog,
            self.txns,
            self.wal,
            self.disk,
            self.locks,
            read_only=self._read_only,
            concurrent_dml=self._concurrent_dml,
            vacuum_online_max_versions=self._vacuum_online_max_versions,
            history=self.history,
            commit_clock=self.commit_lsn_at_time,
            commit_stamp_clock=self.commit_lsn_at_epoch,
            history_retention_us=self._history_retention_us,
        )

        self._txn: Optional[Transaction] = None
        #: 当前持有保存点独占门的事务。线协议事务不挂在 ``_txn`` 上，close
        #: 时也要靠它找到并释放保存点模式。
        self._savepoint_txn: Optional[Transaction] = None

        # 后台回收线程最后起：它一醒就要用上面的目录/事务管理器。
        self._start_autovacuum_worker()

    # ------------------------------------------------------------------

    #: ``AS OF SYSTEM TIME '<时间>'`` 解析失败时的统一提示。
    _TIME_FORMAT_HINT = (
        "支持 'YYYY-MM-DD'、'YYYY-MM-DD HH:MM:SS'、带小数秒，或以 Z / +08:00 "
        "结尾的 ISO-8601；不带时区的按 UTC 解释"
    )

    @staticmethod
    def _parse_commit_time(text: str) -> int:
        """把时间字面量解析成微秒时间戳（与 ``time.time_ns() // 1000`` 同基）。

        不带时区的一律按 UTC：数据库没有会话时区概念，固定 UTC 才不会让
        同一条 SQL 在不同机器上读到不同的历史点。
        """
        raw = text.strip()
        if not raw:
            raise BinderError("AS OF 的时间字面量不能为空",
                              hint=Database._TIME_FORMAT_HINT)
        if raw.endswith(("Z", "z")):
            raw = raw[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(raw)
        except ValueError as exc:
            raise BinderError(
                f"无法解析 AS OF 的时间 {text!r}",
                detail=str(exc),
                hint=Database._TIME_FORMAT_HINT,
            ) from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return int(parsed.timestamp() * 1_000_000)

    def commit_timeline(self) -> list[tuple[int, int, int]]:
        """合并持久账本与内存账本，返回 ``(xid, lsn, time_us)`` 升序序列。

        两边的保留窗口不同：账本覆盖 checkpoint 之前的提交，内存账本覆盖
        WAL 窗口内最近的提交。同一 xid 取更大的 LSN；时间取非零的那个。
        """
        merged: dict[int, tuple[int, int, int]] = {}
        sources = list(self.commit_ledger.stamped_entries())
        sources.extend(self.txns.commit_log_with_time())
        for xid, lsn, stamp in sources:
            xid, lsn, stamp = int(xid), int(lsn), int(stamp or 0)
            previous = merged.get(xid)
            if previous is None:
                merged[xid] = (lsn, stamp)
                continue
            if lsn > previous[0]:
                merged[xid] = (lsn, stamp or previous[1])
            elif stamp and not previous[1]:
                merged[xid] = (previous[0], stamp)
        ordered = sorted(
            ((xid, lsn, stamp) for xid, (lsn, stamp) in merged.items()),
            key=lambda item: (item[1], item[0]),
        )
        return ordered

    def commit_lsn_at_time(self, when: str) -> int:
        """把墙钟时间解析成“该时刻最后一次提交”的 LSN。

        语义与 ``AS OF SYSTEM TIME LSN`` 一致：读到目标时刻已经提交的状态。
        时间早于账本里最老的已知提交时明确报错，而不是猜一个 LSN；时间晚于
        最新提交时取最新提交（此后没有新提交，状态不变）。
        """
        return self._commit_lsn_at_stamp(self._parse_commit_time(when), when)

    def commit_lsn_at_epoch(self, stamp_us: int) -> int:
        """按微秒时间戳找提交点；``VACUUM`` 的保留策略用它算截止点。"""
        return self._commit_lsn_at_stamp(int(stamp_us), format_commit_time(int(stamp_us)))

    def _commit_lsn_at_stamp(self, target: int, when: str) -> int:
        timeline = self.commit_timeline()
        known = [item for item in timeline if item[2] > 0]
        if not known:
            raise BinderError(
                "提交账本里没有提交时间，无法按时间回溯",
                detail="账本仍是 v1 格式（只有 xid 与 LSN）",
                hint="用 AS OF SYSTEM TIME LSN n，或让数据库产生新的提交后再试",
            )
        if target < known[0][2]:
            raise BinderError(
                f"目标时间 {when} 早于提交账本能回溯的最早时刻",
                detail=(
                    "最早已知提交 "
                    f"LSN={known[0][1]} @ {format_commit_time(known[0][2])}"
                ),
                hint="换一个更晚的时间，或用 AS OF SYSTEM TIME LSN n 指定确切提交点",
            )
        # 已知时刻在 LSN 序上严格递增（TransactionManager 强制单调），
        # 所以可以直接二分；100k 条账本按时间查不再是线性扫描。
        stamps = [item[2] for item in known]
        index = bisect_right(stamps, target) - 1
        chosen = known[index]
        # 选中的提交与下一条已知提交之间若夹着“时间未知”的提交，就无法判断
        # 它们是否早于目标时刻：宁可报错，也不能返回一个可能漏掉提交的 LSN。
        chosen_pos = timeline.index(chosen)
        next_known_pos = (
            timeline.index(known[index + 1])
            if index + 1 < len(known)
            else len(timeline)
        )
        unknown_between = [
            item for item in timeline[chosen_pos + 1 : next_known_pos] if item[2] == 0
        ]
        if unknown_between:
            raise BinderError(
                f"目标时间 {when} 附近有提交缺少提交时刻，无法精确定位",
                detail=(
                    f"{len(unknown_between)} 条提交没有 commit_time"
                    f"（LSN {unknown_between[0][1]}..{unknown_between[-1][1]}），"
                    "常见于 v1 账本条目或副本应用主库 WAL 产生的提交"
                ),
                hint="改用 AS OF SYSTEM TIME LSN n 指定确切提交点",
            )
        return int(chosen[1])

    def _persist_history_floor(self, lsn: int) -> None:
        """把 VACUUM/DDL 的结构下界写进元数据页并 fsync。

        下界必须先于页回收/schema 变更持久化，否则进程在这些操作中途崩溃
        后，重启会以为旧版本仍可读。该回调只在结构下界真正推进时触发。
        """
        self.disk.meta.history_floor_lsn = max(0, int(lsn))
        self.disk._persist_meta()
        self.disk.sync()

    def set_commit_barrier(
        self, barrier: Optional[Callable[[int], None]]
    ) -> None:
        """安装/替换同步复制的提交屏障（提升之后由 ``Replica`` 安装）。"""
        self._commit_barrier = barrier
        self.txns.set_commit_barrier(barrier)

    def make_executor(self) -> Executor:
        """为**一个会话**创建独立的执行器（共享缓冲池/目录/事务/锁）。

        `Executor` 把每条语句的状态（binder、`$n` 参数、CTE 作用域、递归工作表）
        存在实例字段上，所以"同一个执行器"天生只能串行使用。要并发跑语句，
        最小的一步不是重写执行器，而是让每个会话拿一个自己的执行器：
        它们共享 `bp/catalog/txns/wal/locks`，只有语句状态是私有的。

        真正的写并发还需要行/键锁（见 docs/concurrency.md 第 2 步）；
        在那之前，独立执行器只保证"互不踩状态"，不保证同时写同一份数据安全。
        """
        return Executor(
            self.bp,
            self.catalog,
            self.txns,
            self.wal,
            self.disk,
            self.locks,
            read_only=self._read_only,
            concurrent_dml=self._concurrent_dml,
            vacuum_online_max_versions=self._vacuum_online_max_versions,
            history=self.history,
            commit_clock=self.commit_lsn_at_time,
            commit_stamp_clock=self.commit_lsn_at_epoch,
            history_retention_us=self._history_retention_us,
        )

    def assert_writable(self) -> None:
        """写围栏的**唯一入口**。

        任何新增写路径都必须调用它：``Database._run``、``PGWireServer``
        的 DML/COMMIT 分支，以及 ``TransactionManager.commit``（提交点
        复检，见那里的注释）。只在一个地方检查的后果已经出现过两次：
        线协议会话直接调 ``executor.run``，绕过了 ``Database._run``。
        """
        if self._closed:
            raise StorageError(
                "数据库已关闭",
                hint="这是并发降级（step_down/close）后的预期错误，请重试或换节点",
            )
        fence = self._write_fence
        if fence is not None:
            fence()

    @contextlib.contextmanager
    def read_guard(self):
        """只读语句的关闭互斥门。

        close() 只拿 ``_write_lock`` 时，一个正在扫描页的 SELECT 仍可能在
        flush/close 之后碰到已关闭的 DiskManager/buffer pool。这里用同一个
        锁做 reader 计数：close 置位 ``_closed`` 后等所有在途读者退出。
        """
        with self._readers_cv:
            while self._no_readers and not self._closed:
                self._readers_cv.wait()
            if self._closed:
                raise StorageError(
                    "数据库已关闭",
                    hint="这是并发降级（step_down/close）后的预期错误，请重试或换节点",
                )
            self._readers += 1
        try:
            yield
        finally:
            with self._readers_cv:
                self._readers -= 1
                if self._readers == 0:
                    self._readers_cv.notify_all()

    # ------------------------------------------------------------------

    @property
    def in_transaction(self) -> bool:
        return self._txn is not None

    def execute(self, sql: str, params: Optional[list[Any]] = None) -> list[Result]:
        """执行一段 SQL，返回每条语句的结果。

        没有显式 ``BEGIN`` 时，每条语句各自成为一个事务（自动提交）。
        ``params`` 依次绑定 SQL 里的 ``$1``、``$2``……（扩展协议用）。
        """
        statements = parse_sql(sql)
        return [self._run(statement, params) for statement in statements]

    def execute_one(
        self, sql: str, params: Optional[list[Any]] = None
    ) -> Result:
        results = self.execute(sql, params)
        if not results:
            raise TransactionError("SQL 里没有可执行的语句")
        return results[-1]

    # ------------------------------------------------------------------

    def _needs_reader_exclusive(self, statement) -> bool:
        """这条语句是否会搬页/释放历史页——必须先把在途读者排空。

        ``SHRINK`` 会驱逐缓存、把目录链搬到低页、截掉文件尾；读者手里若还
        拿着旧页号，轻则读到复用后的内容，重则在文件截短后越界。
        ``VACUUM`` 本来就在结构性集合里，``VACUUM CATALOG`` 与
        ``CHECKPOINT`` 不在——它们的 ``SHRINK`` 形态必须按同一把门走。
        配了目录页预算的 ``CHECKPOINT`` 也要：它会裁掉历史链（释放页）。
        """
        name = type(statement).__name__
        if name == "Checkpoint":
            return bool(getattr(statement, "shrink", False)) or bool(
                self._catalog_history_page_budget
            )
        if name in {"Vacuum", "VacuumCatalog"}:
            return bool(getattr(statement, "shrink", False))
        return False

    @contextlib.contextmanager
    def exclusive_guard(self):
        """结构性写独占门：等所有在途只读语句退出，并在期间阻止新读者进入。

        为什么必须有：``HeapFile.vacuum`` 虽然会检查 ``active_xids``，但那是
        "检查 → 重写"之间的 TOCTOU——检查通过后新开的读事务照样能扫到正在重排
        的页（slot 目录与记录位置在变）。只读语句不拿 ``_write_lock``，所以
        写者锁挡不住它们，必须靠这个门。

        语义上也更好：此前 VACUUM 遇到并发读会直接报
        "VACUUM 需要表上没有并发事务"，读密集型系统里永远跑不起来；现在它
        先等读者退出（毫秒级）再独占执行，然后放行。
        """
        with self._write_lock:
            with self._readers_cv:
                self._no_readers = True
                while self._readers:
                    self._readers_cv.wait()
            try:
                yield
            finally:
                with self._readers_cv:
                    self._no_readers = False
                    self._readers_cv.notify_all()

    def _run(self, statement, params: Optional[list[Any]] = None) -> Result:
        if self._closed:
            raise StorageError(
                "数据库已关闭",
                hint="这是并发降级（step_down/close）后的预期错误，请重试或换节点",
            )
        if self._read_only and not _is_read_only_statement(statement):
            raise NotSupportedError(
                "只读副本拒绝写入",
                hint="SELECT / EXPLAIN / SHOW 可以执行，写操作需要在主库完成",
            )
        with self._statement_lock:
            result = self._run_locked(statement, params)
            # 门已经在这条语句返回时放掉了：提交点上推迟的自动回收
            # 现在可以安全地拿独占门。没有欠账时是一次内存读。
            self.run_pending_autovacuum()
            return result

    def _enter_savepoint_mode(self, txn: Transaction) -> None:
        """并发 DML 下第一次 SAVEPOINT：把事务切回"物理可回滚"并独占写者锁。

        逻辑回滚没法实现 ``ROLLBACK TO SAVEPOINT``——保存点之后的 INSERT 已经
        写进堆页且没有原像，回滚只能靠"整事务可见性"，而事务还要继续提交。
        正确性优先：保存点事务拿住 ``_write_lock`` 到事务结束，期间没有别的
        写者，页原像就不会被并发写撕裂；代价是该事务存续期间写操作串行。
        默认（非并发）模式不需要这一层。

        [修正] 旧实现要求"全库没有其它活跃事务"，否则直接 0A000。这个门禁
        过严：只要把在途语句排空、再让后续语句在 ``_no_readers`` 门口排队，
        保存点事务就不会和别的写者交错，物理原像也不会被覆盖。已经开始的
        未提交事务可以留着，它们在保存点事务结束前不能进入下一条写语句。
        """
        if not self._concurrent_dml or txn.physical_savepoint:
            return
        if self._logical_savepoints:
            # 行级逻辑 undo：保存点事务继续和别的写者并行，只记录自己的
            # INSERT/UPDATE/DELETE 逆操作；ROLLBACK TO 逐条撤回。
            txn.capture_row_undo = True
            return
        self._acquire_physical_savepoint(txn)

    def _acquire_physical_savepoint(
        self,
        txn: Transaction,
        *,
        guard_row_undo: bool = False,
        block_active_readers: bool = False,
    ) -> None:
        """把事务切到物理页原像回滚，并独占写者锁到事务结束。

        ``guard_row_undo=True`` 用于逻辑保存点的 late upgrade：拿到
        ``_write_lock`` 并把在途读者排空后，再检查别的活跃事务是否仍持有
        行 undo / 未提交写入 / 旧快照。此时 ``_no_readers`` 已经挡住新的
        DML，检查通过后不会再产生新的行 undo；若检查失败，必须把刚拿的
        门完整复位再抛错，不能让事务停在半升级状态。
        """
        self._write_lock.acquire()
        try:
            with self._readers_cv:
                # 先置位再等：新语句不得进入，已有语句执行完退出。
                self._no_readers = True
                self._readers_cv.notify_all()
                while self._readers:
                    self._readers_cv.wait()
            # 在途 DML 已排空，新的 DML 又被 _no_readers 挡住；这份检查
            # （行 undo + 其它未提交写入/旧快照）才是稳定的。放在设置
            # physical_savepoint 之前，失败时事务仍保持逻辑保存点状态。
            if guard_row_undo:
                self._assert_no_ddl_blockers(
                    txn, block_active_readers=block_active_readers
                )
        except BaseException:
            with self._readers_cv:
                self._no_readers = False
                self._readers_cv.notify_all()
            self._write_lock.release()
            raise
        txn.capture_row_undo = False
        txn.row_undo_log.clear()
        txn.physical_savepoint = True
        self._savepoint_txn = txn
        self.bp.logical_abort = False

    def _run_in_physical_savepoint(self, statement, params):
        """保存点事务已独占写者锁：直接执行，跳过 read_guard 免得等自己。"""
        if self._closed:
            raise StorageError(
                "数据库已关闭",
                hint="这是并发降级（step_down/close）后的预期错误，请重试或换节点",
            )
        if not self._read_only:
            self.assert_writable()
        return self._run_unlocked(statement, params)

    def _maybe_upgrade_logical_savepoint(self, statement, txn) -> bool:
        """逻辑保存点遇到 DDL/TRUNCATE 时，按需升级成物理保存点。

        只有保存点之后还没有堆 DML（``row_undo_log`` 为空）才能升级：此时
        页原像从保存点开始，DDL 的页回滚不会和行 undo 的 RID/槽位假设冲突。
        一旦已有行 undo，必须拒绝；升级拿门后还要检查别的活跃事务的行 undo、
        未提交写入或旧快照，否则这条晚升级路径会绕过普通 ``ddl_guard``。
        """
        if not (
            self._concurrent_dml
            and txn is not None
            and txn.savepoints
            and getattr(txn, "capture_row_undo", False)
            and type(statement) in _ROW_LAYOUT_CHANGING_STATEMENTS
        ):
            # 没有保存点时（普通显式事务的第一笔 DML 前的堆写也会打开
            # capture_row_undo），DDL 走普通 ddl_guard 路径，不走升级。
            return False
        if txn.row_undo_log:
            raise NotSupportedError(
                "逻辑保存点内有 DML 后不能再执行 DDL/TRUNCATE",
                detail="页原像回滚会和行级 undo 的 RID/槽位假设冲突",
                hint="先 ROLLBACK TO SAVEPOINT 或 COMMIT 整个事务，再执行结构变更",
            )
        self._acquire_physical_savepoint(
            txn,
            guard_row_undo=True,
            block_active_readers=_blocks_active_readers(statement),
        )
        return True

    def _row_undo_holder(
        self, exclude: Transaction | None = None
    ) -> Transaction | None:
        """找一个仍持有行 undo 的活跃事务；没有则返回 None。"""
        for txn in self.txns.active_transactions():
            if txn is exclude:
                continue
            if getattr(txn, "capture_row_undo", False) and txn.row_undo_log:
                return txn
        return None

    def _assert_no_row_undo(self, txn: Transaction | None) -> None:
        """DDL 前拒绝仍有行 undo 的活跃事务。

        ALTER DROP COLUMN / ALTER TYPE 会改行布局，行 undo 之后（逻辑保存点
        或整事务逻辑回滚）再按新 schema 解码旧版本会直接报列数不符。这里宁可
        让 DDL 返回可重试的 40001，也不允许它在别的持有行 undo 的事务未撤回
        时改结构。
        """
        blocker = self._row_undo_holder(txn)
        if blocker is not None:
            raise SerializationError(
                "持有行 undo 的事务存在，DDL/TRUNCATE 暂不可执行",
                detail=f"事务 {getattr(blocker, 'xid', '?')} 的行 undo 尚未撤回",
                hint="等该事务 COMMIT/ROLLBACK 后重试",
            )

    def _other_writer_holder(
        self, exclude: Transaction | None = None
    ) -> Transaction | None:
        """找另一个仍有未提交写入的活跃事务；没有则返回 None。

        DDL 的 shadow heap 重写只复制对 DDL 事务可见的行。若别的会话已经
        INSERT/UPDATE 但尚未 COMMIT，这些行不会被复制进新 heap；该会话
        之后 COMMIT，数据就落在已经被目录替换掉的旧 heap 里，查询静默
        少行。逻辑保存点门只覆盖 row undo，普通未提交写必须单独挡住。
        """
        for txn in self.txns.active_transactions():
            if txn is exclude:
                continue
            if getattr(txn, "wrote", False):
                return txn
        return None

    def _active_txn_holder(
        self, exclude: Transaction | None = None
    ) -> Transaction | None:
        """找另一个仍活跃的事务；没有则返回 None。"""
        for txn in self.txns.active_transactions():
            if txn is not exclude:
                return txn
        return None

    def _assert_no_ddl_blockers(
        self,
        txn: Transaction | None,
        *,
        block_active_readers: bool = False,
    ) -> None:
        """DDL/TRUNCATE 前拒绝行 undo 或其它未提交写入。

        ``block_active_readers`` 用于 shadow heap 重写类结构变更：旧事务的
        快照仍引用旧 heap，结构切换后它再查询会看到空结果或错误布局。
        这类语句不仅要挡住写入者，也要挡住仍在活跃的只读事务。
        """
        self._assert_no_row_undo(txn)
        blocker = self._other_writer_holder(txn)
        if blocker is not None:
            raise SerializationError(
                "其它事务有未提交写入，DDL/TRUNCATE 暂不可执行",
                detail=f"事务 {getattr(blocker, 'xid', '?')} 尚未 COMMIT/ROLLBACK",
                hint="等该事务结束后重试",
            )
        if block_active_readers:
            blocker = self._active_txn_holder(txn)
            if blocker is not None:
                raise SerializationError(
                    "其它事务仍在活跃，DDL/TRUNCATE 暂不可执行",
                    detail=f"事务 {getattr(blocker, 'xid', '?')} 的快照仍可能引用旧结构",
                    hint="等该事务 COMMIT/ROLLBACK 后重试",
                )

    @contextlib.contextmanager
    def ddl_guard(self, txn: Transaction | None = None, statement=None):
        """DDL/TRUNCATE 的独占门：先拒绝行 undo/未提交写，再与所有读者互斥。

        检查分两次：拿门前的检查挡住已经存在的保存点行 undo；拿到
        ``exclusive_guard`` 后再查一次，挡住"检查通过、拿门之前"新写入的
        行 undo。拿门后 ``_no_readers`` 会挡住新的 DML，因此第二次检查通过
        后结构变更期间不会再有行 undo 产生。shadow heap 重写类语句还会
        挡住仍在活跃的旧快照事务。
        """
        block_active_readers = _blocks_active_readers(statement)
        self._assert_no_ddl_blockers(
            txn, block_active_readers=block_active_readers
        )
        with self.exclusive_guard():
            self._assert_no_ddl_blockers(
                txn, block_active_readers=block_active_readers
            )
            if self._closed:
                raise StorageError(
                    "数据库已关闭",
                    hint="这是并发降级（step_down/close）后的预期错误，请重试或换节点",
                )
            if not self._read_only:
                self.assert_writable()
            yield

    def _exit_savepoint_mode(self, txn: Transaction) -> None:
        """事务结束：恢复逻辑回滚并释放保存点模式占用的写者锁。"""
        if getattr(txn, "capture_row_undo", False):
            txn.capture_row_undo = False
            txn.row_undo_log.clear()
        if not getattr(txn, "physical_savepoint", False):
            return
        txn.physical_savepoint = False
        if self._savepoint_txn is txn:
            self._savepoint_txn = None
        self.bp.logical_abort = self._concurrent_dml
        with self._readers_cv:
            self._no_readers = False
            self._readers_cv.notify_all()
        self._write_lock.release()

    def wait_for_vacuum_window(self, xid: Optional[int] = None) -> bool:
        """并发模式下先等一个没有其它活跃事务的 VACUUM 窗口。

        重排 RID / 重建索引不能和别的活跃事务共存；旧行为是一进独占门就撞
        ``active_xids`` 直接报错。现在先在门外等，最多 5s；超时不报错，
        执行器会转“保 RID 的在线回收”，保留活跃快照仍需要的版本。
        返回是否真的等到了空窗口。
        """
        if self._concurrent_dml:
            return self.txns.wait_until_no_others(xid, timeout=5.0)
        return True

    def _run_locked(self, statement, params: Optional[list[Any]]) -> Result:
        # 一次语句只走一遍 AST：下面两条检查原先各调一次 _contains_as_of，每次
        # 都要递归遍历整棵树；这条路径每条语句都要走，DDL 密集时是纯开销。
        has_as_of = _contains_as_of(statement)
        if self._txn is not None and has_as_of:
            raise NotSupportedError(
                "AS OF SYSTEM TIME 不能在显式事务内使用",
                detail="显式事务已有自己的当前快照；混用历史目标与未提交修改会得到无法解释的结果",
                hint="在 BEGIN 之外单独执行 AS OF SELECT，或者只查当前快照",
            )
        if has_as_of and type(statement).__name__ not in _PURE_READ_STATEMENTS:
            raise NotSupportedError(
                "AS OF SYSTEM TIME 只支持只读查询",
                detail="写语句、DDL 或 SHOW 不能把历史行当作当前输入",
                hint="把 AS OF 放在独立的 SELECT / EXPLAIN 里读取，不要包进 INSERT/UPDATE/DELETE/DDL",
            )
        # 保存点事务已经持有写者锁并置了 ``_no_readers``：它自己的后续语句
        # 不能再进 ``read_guard``，否则会等自己放行。这里直接执行，关闭/围栏
        # 检查仍然保留。
        if (
            self._concurrent_dml
            and self._txn is not None
            and getattr(self._txn, "physical_savepoint", False)
        ):
            return self._run_in_physical_savepoint(statement, params)

        if self._maybe_upgrade_logical_savepoint(statement, self._txn):
            return self._run_in_physical_savepoint(statement, params)

        # 并发模式下第一次 SAVEPOINT：先拿写者锁、排空在途语句，再把事务
        # 切到物理回滚。必须在进 ``read_guard`` 之前做，否则当前语句自己
        # 也在读者计数里，会永远等不到 0。
        if (
            isinstance(statement, Savepoint)
            and self._concurrent_dml
            and self._txn is not None
            and not getattr(self._txn, "physical_savepoint", False)
        ):
            self._enter_savepoint_mode(self._txn)
            try:
                if self._closed:
                    raise StorageError(
                        "数据库已关闭",
                        hint="这是并发降级（step_down/close）后的预期错误，请重试或换节点",
                    )
                if not self._read_only:
                    self.assert_writable()
                return self._run_unlocked(statement, params)
            except BaseException:
                # 保存点还没登记成功就失败了：不能把库一直锁在独占模式。
                self._exit_savepoint_mode(self._txn)
                raise

        # 并发写模式下，DDL/TRUNCATE 必须先确认没有别的逻辑保存点事务仍
        # 持有行 undo；否则结构变更会改行布局，回滚时按新 schema 解码旧版本
        # 会直接报列数不符。这里用 ddl_guard 同时承担独占读者门。
        if self._concurrent_dml and type(statement) in _SCHEMA_CHANGING_STATEMENTS:
            with self.ddl_guard(self._txn, statement):
                return self._run_unlocked(statement, params)

        # VACUUM 要重排 RID/重建索引：先在独占门外等其它活跃事务退出，
        # 再走结构性写的 exclusive_guard。默认模式没有并发活跃事务，不额外等。
        if isinstance(statement, Vacuum):
            self.wait_for_vacuum_window(
                self._txn.xid if self._txn is not None else None
            )

        if type(statement).__name__ not in _PURE_READ_STATEMENTS:
            if (
                self._concurrent_dml
                and type(statement).__name__ not in _STRUCTURAL_STATEMENTS
                and not self._needs_reader_exclusive(statement)
            ):
                # 并发写模式：DML 只登记为"读者"，与 DDL/close 的独占门互斥；
                # 真正的写冲突交给行/键锁与页 latch。要搬页/截文件的语句
                # 不能走这条轻门，否则读者正扫着页，文件就被截短了。
                guard = self.read_guard()
            else:
                guard = (
                    self.exclusive_guard()
                    if type(statement).__name__ in _STRUCTURAL_STATEMENTS
                    or self._needs_reader_exclusive(statement)
                    else self._write_lock
                )
            with guard:
                # [Review-Fix] 关闭/围栏检查必须在拿到 _write_lock **之后**：
                # 入口检查通过后可能在等锁期间被 close 关掉，此时再写就会
                # 落到已经关闭的 WAL/磁盘句柄上。两个检查都放进锁内，
                # 与 close() 的持锁顺序一致。
                if self._closed:
                    raise StorageError(
                        "数据库已关闭",
                        hint="这是并发降级（step_down/close）后的预期错误，请重试或换节点",
                    )
                if not self._read_only:
                    self.assert_writable()
                return self._run_unlocked(statement, params)
        with self.read_guard():
            return self._run_unlocked(statement, params)

    def _run_unlocked(
        self, statement, params: Optional[list[Any]] = None
    ) -> Result:
        if isinstance(statement, Begin):
            if self._txn is not None:
                raise TransactionError(
                    "已经在事务中",
                    hint="先 COMMIT 或 ROLLBACK",
                )
            self._txn = self.txns.begin()
            return Result(tag="BEGIN")

        if isinstance(statement, Commit):
            if self._txn is None:
                raise TransactionError("没有活动事务")
            txn = self._txn
            self._txn = None
            try:
                self.executor.validate_deferred_foreign_keys(txn)
                self.executor.validate_deferred_unique_constraints(txn)
            except BaseException:
                self.txns.abort(txn)
                self._exit_savepoint_mode(txn)
                raise
            try:
                # 只有 COMMITTED 才说明 WAL 已 fsync 成功（或至少提交点已跨过）。
                # commit_transaction 负责 abort/回收/checkpoint 的分流。
                self.commit_transaction(txn)
            except BaseException:
                self._exit_savepoint_mode(txn)
                raise
            self._exit_savepoint_mode(txn)
            return Result(tag="COMMIT")

        if isinstance(statement, Rollback):
            if self._txn is None:
                raise TransactionError("没有活动事务")
            txn = self._txn
            self._txn = None
            self.txns.abort(txn)
            self._exit_savepoint_mode(txn)
            return Result(tag="ROLLBACK")

        if isinstance(statement, Savepoint):
            if self._txn is None:
                raise TransactionError("SAVEPOINT 必须在事务中执行")
            self._enter_savepoint_mode(self._txn)
            self.txns.savepoint(self._txn, statement.name)
            return Result(tag="SAVEPOINT")

        if isinstance(statement, ReleaseSavepoint):
            if self._txn is None:
                raise TransactionError("RELEASE 必须在事务中执行")
            self.txns.release(self._txn, statement.name)
            return Result(tag="RELEASE")

        if isinstance(statement, RollbackToSavepoint):
            if self._txn is None:
                raise TransactionError("ROLLBACK TO 必须在事务中执行")
            self.txns.rollback_to(self._txn, statement.name)
            return Result(tag="ROLLBACK")

        if isinstance(statement, SetConstraints) and self._txn is None:
            raise TransactionError(
                "SET CONSTRAINTS 只能在显式事务中执行",
                hint="先执行 BEGIN，再切换约束检查时机",
            )

        if (
            self._txn is not None
            and type(statement).__name__ == "Checkpoint"
            and getattr(statement, "shrink", False)
        ):
            # 缩文件要把页从缓存里驱逐再截断，事务里做会让“提交前”的库
            # 突然换文件长度；和 VACUUM CATALOG ... SHRINK 一样只允许自动提交。
            raise NotSupportedError(
                "CHECKPOINT SHRINK 只能在自动提交下执行",
                hint="提交或回滚当前事务后再执行，或去掉 SHRINK 只推进检查点",
            )

        if self._txn is not None:
            return self.executor.run(statement, self._txn, params)

        txn = self.txns.begin(
            read_only=type(statement).__name__ in _PURE_READ_STATEMENTS
        )
        txn.statement_scoped = True
        try:
            result = self.executor.run(statement, txn, params)
            # [Review-Fix] 延迟约束只可能被写语句弄坏；对 SELECT / EXPLAIN /
            # SHOW 也跑一遍补检，会让一次纯读变成 O(全库行数) 的扫描，而且在
            # 库中已存在重复键时把读请求也判成 23505（实测）。
            if type(statement).__name__ not in _PURE_READ_STATEMENTS:
                self.executor.validate_deferred_foreign_keys(txn)
                self.executor.validate_deferred_unique_constraints(txn)
        except BaseException:
            self.txns.abort(txn)
            raise
        self.commit_transaction(txn)
        if isinstance(statement, Vacuum) and statement.shrink:
            result = self._shrink_after_commit(result)
        if isinstance(statement, VacuumCatalog) and statement.shrink:
            result = self._shrink_after_commit(result)
        if type(statement).__name__ == "Checkpoint":
            # CHECKPOINT 是运维本来就会敲的维护动作：顺手按页预算收一次目录
            # 历史，长期运行的库才不会“建完表再没人改结构”一直胖着。
            outcome = self._enforce_catalog_page_budget()
            if outcome and outcome.get("freed"):
                note = (
                    f"目录历史按页预算裁剪：保留 {outcome['kept']} 版，"
                    f"回收 {outcome['freed']} 页，水位 "
                    f"{outcome['floor']}（预算 {outcome['budget']} 页）"
                )
                result.notice = f"{result.notice}；{note}" if result.notice else note
            if getattr(statement, "shrink", False):
                # 只有目录历史在涨的库本来没有“整表 VACUUM”可跑；SHRINK 让
                # checkpoint 也能把刚回收的尾页真正还给文件系统。
                before = self.disk.num_pages
                result = self._shrink_after_commit(result)
                if self.disk.num_pages >= before:
                    tail_note = (
                        "文件未缩：尾部没有连续空闲页"
                        + (
                            ""
                            if self._catalog_history_page_budget
                            else "（也没配 --catalog-history-bytes，目录历史不动）"
                        )
                    )
                    result.notice = (
                        f"{result.notice}；{tail_note}" if result.notice else tail_note
                    )
        return result

    # ------------------------------------------------------------------

    def _catalog_chain_page_ids(self) -> list[int]:
        """当前目录版本链占用的页号（沿 previous_root 走到水位版本）。

        只用于截尾前驱逐缓存：搬迁会把整条链写到新页，旧页随即进空闲表，
        缓存里若还留着旧内容，页号被复用后读者会拿到过期目录页。
        """
        raw0 = self.disk.read_page(0)
        root = struct.unpack_from("<I", raw0, META_OFF_CATALOG_ROOT)[0]
        pages: list[int] = []
        seen: set[int] = set()
        while root not in (0, INVALID_PAGE_ID) and root not in seen:
            seen.add(root)
            chain = self._read_catalog_chain(root)
            if chain is None:
                break
            chain_pages, data, _header = chain
            pages.extend(chain_pages)
            version = int(data.get("catalog_version", 1))
            floor = max(1, int(data.get("history_floor_version", 1)))
            if version <= floor:
                break
            root = int(data.get("previous_root", 0) or 0)
        return pages

    def _enforce_catalog_page_budget(self) -> Optional[dict[str, int]]:
        """按页预算把目录历史收一次；返回裁剪结果（没动返回 None）。

        进度条：``VACUUM CATALOG`` 是手动档，写入时的预算只管“下一版”，
        而 ``CHECKPOINT`` 与关库是运维本来就会经过的两个点——在这两处顺手
        收一次，长期运行的库就不会因为“建完表再没人改结构”一直胖着。

        页预算平时只在“写下一版”时生效：批量建完表的库如果再也不做结构写，
        历史目录就会一直停在超预算状态，直到有人手动 ``VACUUM CATALOG``。
        关库是最自然的兜底点——此时已经 abort 掉所有活动事务、读者也排空了，
        裁历史、冲脏页、搬目录、截尾可以一趟做完；不在这里收，用户下次打开
        看到的还是那个胖文件。
        """
        if self._read_only or not self._catalog_history_page_budget:
            return None
        try:
            report = self.catalog.storage_report()
        except Exception:
            _log.exception("读取目录空间账失败，跳过目录裁剪")
            return None
        budget = int(report.get("catalog_history_budget_pages", 0) or 0)
        pages = int(report.get("catalog_history_pages", 0) or 0)
        if budget <= 0 or pages <= budget:
            return None
        # 裁剪会把旧目录链整条放进空闲表；有读者正拿着某个历史版本扫页时，
        # 那些页随时会被复用。派发时已把这条语句排进 exclusive_guard
        # （见 _needs_reader_exclusive），这里不能再嵌套一层：并发模式下
        # 本线程自己就是登记过的 reader，再等 "readers == 0" 会自锁。
        txn = self.txns.begin()
        txn.statement_scoped = True
        try:
            outcome = self.catalog.trim_history(txn, target_pages=budget)
            self.commit_transaction(txn, checkpoint=False)
        except Exception:
            _log.exception("按页预算裁剪目录历史失败，跳过")
            try:
                self.txns.abort(txn)
            except Exception:
                _log.exception("裁剪失败后回滚事务也失败")
            return None
        _log.info(
            "按页预算裁剪目录历史：保留 %s 版、回收 %s 页、水位 %s",
            outcome.get("kept"),
            outcome.get("freed"),
            outcome.get("floor"),
        )
        return outcome

    def _shrink_after_commit(self, result: Result) -> Result:
        """``VACUUM ... SHRINK``：提交后把文件尾的空闲页还给操作系统。

        顺序和关闭截尾一致：先推进 checkpoint（否则恢复会用旧 checkpoint
        重放 WAL，``ensure_page`` 又把页扩回来），再把压在尾部的目录链搬到
        空闲表低页，最后截掉尾页。区别是 Buffer Pool 还开着：搬迁/截断之前
        必须先把 page 0 与整条目录链的缓存驱逐掉并确认没有页被 pin，否则
        缓存里的旧内容会盖掉刚写好的页。任何一步不满足就原样返回，只泄漏
        空间，不冒险。
        """
        if self._read_only or self._closed:
            return result
        if self.txns.active_xids:
            # 还有别的未提交事务：它们可能正握着页或快照，这次不缩。
            return result
        removed = 0
        try:
            self.recovery.checkpoint()
            chain_pages = self._catalog_chain_page_ids()
            stale = [0] + [pid for pid in chain_pages if pid != 0]
            if set(self.bp.drop_pages(stale)) != set(stale):
                # 还有页被 pin（例如正在刷盘）：这次不搬迁也不截尾。
                return result
            relocated = self._relocate_catalog_for_truncate()
            if relocated:
                # 新链已经落盘；内存里的根页/窗口还指着旧链，必须重载。
                self.catalog.load()
            end, tail_pages = self.disk.plan_tail_truncation()
            if not tail_pages:
                return result
            if set(self.bp.drop_pages(tail_pages)) != set(tail_pages):
                return result
            removed = self.disk.truncate_free_tail()
        except Exception:
            _log.exception("VACUUM ... SHRINK 截尾失败，跳过")
            return result
        if removed:
            _log.info("VACUUM ... SHRINK 截掉 %s 页，文件缩到 %s 页", removed, end)
            note = f"已物理回收 {removed} 页（{removed * PAGE_SIZE} 字节）"
            result.notice = f"{result.notice}；{note}" if result.notice else note
        return result

    def commit_transaction(self, txn, *, checkpoint: bool = True) -> None:
        """统一提交入口：COMMIT 成功后立即回收本事务摘掉的页。

        进程内 ``_run_unlocked`` 和线协议 ``pgwire`` 都必须走这里。任何
        直接 ``txns.commit(txn)`` 的旁路都会让 ``freed_pages`` 永远只留在
        Transaction 对象里，页链已经不可达、空间却永不回收。
        """
        try:
            self.txns.commit(txn)
        except BaseException:
            # 同步屏障失败时事务已是 COMMITTED，页已不可达，仍要释放；
            # 未 COMMITTED 则先 abort 撤销页写，不能提前复用。
            if txn.state is TxnState.COMMITTED:
                self._release_freed_pages(txn)
            else:
                self.txns.abort(txn)
            raise
        # COMMIT 已经返回（WAL 已 fsync），这时才刷结构性页：目录指针
        # （表根/链尾/索引根）指向的页必须在语句返回前真正写出。放在
        # commit 之前会多出一次 WAL fsync，把掉电点推到事务中间。
        self._flush_structure_pages(txn)
        self._release_freed_pages(txn)
        if checkpoint:
            self._maybe_checkpoint()
        # 死行回收排在最后：它自己要新开一个事务，且必须等本事务的
        # freed_pages 已经还回空闲页表，否则这次 VACUUM 又能先占住那批页。
        if txn.statement_scoped:
            self._maybe_autovacuum(txn)
        elif self._autovacuum_worker is not None:
            # 后台线程在跑：它按 naptime 自己扫目录，提交点只负责叫醒它。
            # 这里再扫一遍 ``_autovacuum_backlog`` 是白扫——它要遍历全部表。
            if self._autovacuum_pending:
                self.wake_autovacuum()
        elif self._autovacuum_backlog:
            # 显式事务的 COMMIT：这条语句自己还握着写者锁，当场拿独占门
            # 会自锁。记一笔欠账，由语句退出所有门之后的
            # ``run_pending_autovacuum`` 收。没有死行够阈值的表时连欠账
            # 都不记，免得每次 COMMIT 都白扫一遍目录。
            self._defer_autovacuum()

    def _release_freed_pages(self, txn) -> int:
        """把已提交事务摘链/重建留下的页交给空闲页表。

        只在 COMMIT 成功后调用：回滚需要靠 WAL undo 把旧根/旧页链指回来，
        提前复用会让 undo 写进新对象的页。``drop_pages`` 只丢 ``pin==0``
        的页；正在 flush 的页会被临时 pin，因而会跳过——不会出现"旧内容
        写到刚被复用的页"的窗口；跳过的页只泄漏，不冒复用风险。
        """
        if not txn.freed_pages:
            return 0
        page_ids = list(txn.freed_pages)
        txn.freed_pages.clear()
        # 释放页之前必须先钉住"目录根页 + 当前链"。
        #
        # 旧根页只有在**持久化的 page 0 已经指向新链之后**才是真的不可达。
        # 反过来做（先把它写成 FREE，再等 checkpoint 刷 page 0）会留下一个
        # 掉电窗口：磁盘上的 page 0 还指着旧根，而那页已经被清零/复用，
        # 重启后目录直接读不出来（页 1 不是目录页）。WAL 救不了它——checkpoint
        # 可能已经把这些记录截掉了。
        self._pin_catalog_before_release()
        # 不 flush_all：这些页已不可达，脏内容不需要落盘。drop_pages 只丢
        # pin==0 的页；正在 flush 的页会被临时 pin，因而会跳过——不会出现
        # "旧内容写到刚被复用的页"的窗口。
        try:
            dropped = self.bp.drop_pages(page_ids)
            if not dropped:
                return 0
            return self.disk.release_pages(dropped)
        except Exception:
            # 提交已经成功，空间回收只是提示性清理；任何失败都只能泄漏，
            # 不能让调用方误以为 COMMIT 失败。
            _log.exception("提交后释放页失败，页号将泄漏到本次进程退出")
            return 0

    def _flush_structure_pages(self, txn) -> int:
        """把本事务登记的结构性页写下去；返回实际刷出的页数。

        失败只记日志不抛：结构性页刷不动时事务仍可以提交，最坏结果是那几页
        要靠 WAL redo 重建；把它升级成 COMMIT 失败反而会让调用方重试一个
        可能已经生效的提交。
        """
        pages = getattr(txn, "structure_pages", None)
        if not pages:
            return 0
        flushed = 0
        try:
            for page_id in sorted(pages):
                self.bp.flush_page(page_id)
                flushed += 1
        except Exception:
            _log.exception("提交前刷结构性页失败；这几页要靠 WAL redo 重建")
        finally:
            pages.clear()
        return flushed

    def _pin_catalog_before_release(self) -> None:
        """把当前目录链与 page 0 先写下去，再允许旧根页进空闲表。

        只刷"目录根页指得到的那条链"和 page 0：这几页是所有其它对象的
        可达性根，值得为它们多一次 ``fsync``；普通堆/索引页不在这里付账。
        任何一步失败都只记录不抛——释放本身是提示性回收，宁可泄漏空间。
        """
        try:
            store = self.catalog._store
            root = store.current_root()
            if root in (0, INVALID_PAGE_ID):
                return
            for page_id in store.chain_page_ids(root):
                self.bp.flush_page(page_id)
            self.bp.flush_page(0)
        except Exception:
            _log.exception("释放页前钉目录链失败；页号将泄漏到本次进程退出")

    def checkpoint(self) -> None:
        with self._write_lock:
            self.recovery.checkpoint()
            self._commits_since_checkpoint = 0

    def snapshot(self) -> tuple[bytes, int]:
        """冻结写、做一次 checkpoint，然后返回数据文件快照和基础 LSN。

        写锁会阻止新的 ``Database._run`` 写语句进入；已经开启的活跃事务会被
        拒绝（基准备份不能包含未提交版本）。读查询仍可继续，因为快照只读
        数据文件，不改变 Buffer Pool。
        """
        with self._write_lock:
            if self.txns.active_xids:
                raise TransactionError(
                    "基准备份要求主库没有活跃事务",
                    hint="先让所有事务 COMMIT / ROLLBACK，再 checkpoint 和复制",
                )
            self.recovery.checkpoint()
            self._commits_since_checkpoint = 0
            return self.disk.snapshot_bytes(), self.disk.meta.checkpoint_lsn

    def snapshot_file(self, target: str | Path) -> int:
        """与 :meth:`snapshot` 相同的写冻结语义，但把数据文件复制到 target。

        这样大库不需要把整个数据文件读成 ``bytes``；服务端可以复制到临时
        文件后再分块发送。返回基础 checkpoint LSN。
        """
        with self._write_lock:
            if self.txns.active_xids:
                raise TransactionError(
                    "基准备份要求主库没有活跃事务",
                    hint="先让所有事务 COMMIT / ROLLBACK，再 checkpoint 和复制",
                )
            self.recovery.checkpoint()
            self._commits_since_checkpoint = 0
            self.disk.copy_to(target)
            return self.disk.meta.checkpoint_lsn

    def pages_dirty_since(self, since_lsn: int) -> list[int]:
        """列出本地 ``pageLSN > since_lsn`` 的页号（升序）。

        分叉尾巴截断用：副本自己要回退到共同祖先 ``since_lsn``，那么本地
        所有"在那之后被写过"的页都可能装着 leader 没有的分叉内容，必须
        点名让 leader 把它们（leader 版本）发回来。只读元数据页 0 不算
        ——它由增量备份无条件携带。

        只读文件头，不碰 Buffer Pool：调用方在关闭句柄后用它点名。
        """
        value = max(0, int(since_lsn))
        dirty: list[int] = []
        for page_id in range(1, self.disk.num_pages):
            try:
                data = self.disk.read_page(page_id)
            except PageNotFoundError:
                break
            page_lsn = int.from_bytes(data[24:32], "little")
            if page_lsn > value:
                dirty.append(page_id)
        return dirty

    def snapshot_pages(
        self,
        base_lsn: int,
        target_dir: str | Path,
        *,
        page_ids: Sequence[int] | None = None,
    ) -> tuple[int, int]:
        """导出页级增量基准备份：只写 pageLSN > base_lsn 的页。

        返回 ``(checkpoint_lsn, page_count)``。页 0 总是包含，因为元数据页
        保存文件头、checkpoint LSN 和目录指针。调用方在拿到页文件后自行
        传输；写锁只覆盖 checkpoint 和页扫描，不覆盖网络发送。

        ``page_ids`` 是**点名要页**：分叉尾巴截断时，副本本地可能写过
        leader 从未碰过的页，那些页的 pageLSN 在 leader 侧不高于 base_lsn，
        按"变化的页"筛是筛不出来的。点名模式导出的页集合是**并集**：

        * ``pageLSN > base_lsn`` 的页（leader 自己也变过的，必须发）；
        * 被点名的页，**无条件**发（要的就是"leader 现在认为这页是什么样"，
          哪怕它很旧甚至已经空闲）。

        只取其一都不对：只发变化页会让副本保留自己的分叉页，只发点名页
        会丢掉 leader 在共同祖先之后的新写入。副本按自己的页表点名，
        leader 的文件可能更短，不存在的页号静默跳过（副本会自行截断）。
        """
        target = Path(target_dir)
        target.mkdir(parents=True, exist_ok=True)
        base_lsn = max(0, int(base_lsn))
        wanted: set[int] | None = None
        if page_ids is not None:
            wanted = {max(0, int(pid)) for pid in page_ids}
        with self._write_lock:
            if self.txns.active_xids:
                raise TransactionError(
                    "增量基准备份要求主库没有活跃事务",
                    hint="先让所有事务 COMMIT / ROLLBACK，再 checkpoint 和扫描页",
                )
            self.recovery.checkpoint()
            self._commits_since_checkpoint = 0
            checkpoint_lsn = self.disk.meta.checkpoint_lsn
            count = 0
            num_pages = self.disk.num_pages
            for page_id in range(num_pages):
                data = self.disk.read_page(page_id)
                page_lsn = int.from_bytes(data[24:32], "little")
                if wanted is not None:
                    if page_id != 0 and page_lsn <= base_lsn and page_id not in wanted:
                        continue
                elif page_id != 0 and page_lsn <= base_lsn:
                    continue
                (target / f"{page_id:08d}.page").write_bytes(data)
                count += 1
        return checkpoint_lsn, count

    def _maybe_checkpoint(self) -> None:
        """按 WAL 字节或累计提交数自动落一次 checkpoint。

        checkpoint 是提交后的维护动作，失败不能把已经持久化的提交改判为
        失败；这里只吞掉存储层错误，编程错误仍然照常暴露。两个阈值都可为 0
        表示关闭对应策略；同时配置时任意一个命中都会触发。
        """
        self._commits_since_checkpoint += 1
        by_bytes = (
            self._checkpoint_wal_bytes > 0
            and self.wal.next_lsn - self.disk.meta.checkpoint_lsn
            >= self._checkpoint_wal_bytes
        )
        by_commits = (
            self._checkpoint_every_commits > 0
            and self._commits_since_checkpoint >= self._checkpoint_every_commits
        )
        if not (by_bytes or by_commits):
            return
        try:
            self.recovery.checkpoint()
            self._commits_since_checkpoint = 0
        except (StorageError, OSError):
            # WAL 中的提交记录已经是持久的；下一次启动会重新恢复。
            return

    def maybe_checkpoint(self) -> None:
        """给服务端等非 ``Database._run`` 提交路径使用的公开钩子。"""
        self._maybe_checkpoint()

    def _autovacuum_worthwhile(self, table) -> bool:
        """这张表的死行够不够触发一次自动回收。

        阈值与 PG 的 autovacuum 同形状：``max(threshold, scale% × 表行数)``。
        表从没 ANALYZE 过时用 ``row_count_hint`` 当规模；两者都没有就只靠
        绝对下限。小表删几行就能回收，大表不会每删几行就整表重排。
        """
        dead = table.rows_deleted_since_vacuum
        if dead < self._autovacuum_threshold:
            return False
        if self._autovacuum_scale_percent <= 0:
            return True
        base = table.stats_rows if table.stats_rows >= 0 else table.row_count_hint
        if base <= 0:
            return True
        return dead >= (base * self._autovacuum_scale_percent) // 100

    @property
    def _autovacuum_backlog(self) -> bool:
        """库里有没有哪张表的死行已经跨过阈值（只看阈值，不拿任何门）。

        给"要不要在提交点记欠账"用的廉价预判：VACUUM 的触发条件还要求没有
        别的活跃事务，这里只回答最便宜的那一半，避免每条 COMMIT 都白记一笔
        欠账、再白扫一遍目录。
        """
        if not self._autovacuum_enabled or self._closed or self._read_only:
            return False
        return any(
            self._autovacuum_worthwhile(table) for table in self.catalog.list_tables()
        )

    def _defer_autovacuum(self) -> None:
        """记一笔欠账，并顺手叫醒后台线程（没起线程时是一次纯内存操作）。"""
        self._autovacuum_pending = True
        if self._autovacuum_worker is not None:
            self.wake_autovacuum()

    def _maybe_autovacuum(self, txn) -> None:
        """拿回收闸门，只有一条路径真的去收。

        提交点（语句线程）和后台线程可能同时判定"该收了"：闸门是
        ``blocking=False`` 的，抢不到就直接返回——对方这一轮会把账结清。
        """
        if not self._autovacuum_gate.acquire(blocking=False):
            return
        try:
            self._autovacuum_pass(txn)
        finally:
            self._autovacuum_gate.release()

    def _autovacuum_pass(self, txn) -> None:
        """提交后顺手回收死行（对称 ``_maybe_checkpoint``）。

        和 ANALYZE 不同，VACUUM 会重排 RID 并重建索引，必须等其它活跃事务
        全部退出：这里只在本事务已经提交、且库里没有别的活跃事务时才做，
        拿 ``exclusive_guard`` 挡住并发的只读语句（它们不参与 xid）。

        条件不满足时**只记一笔欠账**（``_autovacuum_pending``），由语句退出
        自己那层门之后的 ``run_pending_autovacuum`` 再收：提交点通常在
        ``with guard`` 块内，调用方自己还占着读者名额或写者锁，当场去拿
        独占门就是自己等自己。

        维护动作失败不能把已经持久化的提交改判为失败，所以只吞存储层错误。
        自动回收不返回 Result，也不往客户端吐 notice。
        """
        if not self._autovacuum_enabled or self._closed or self._read_only:
            return
        if self._in_autovacuum:
            # 自动回收自己的提交也会走到 commit_transaction；别再套一层。
            return
        if txn is not None and getattr(txn, "read_only", False):
            # 纯读的自动提交也会走 commit_transaction，它根本不产生死行。
            return
        if txn is not None and not getattr(txn, "statement_scoped", False):
            # 显式事务的 COMMIT：这条语句的 RID 视图刚被别人按住过，
            # 交给下一条自动提交语句再收。
            self._defer_autovacuum()
            return
        if self._txn is not None:
            # 有显式事务还开着：VACUUM 会重排 RID，串改它没提交的视图。
            self._defer_autovacuum()
            return
        candidates = [
            table
            for table in self.catalog.list_tables()
            if self._autovacuum_worthwhile(table)
        ]
        if not candidates:
            self._autovacuum_pending = False
            return
        # 按页增量回收不动索引、不重排 RID，和别人的快照可以共存：它只删
        # "对所有活跃事务都不可见"的版本。所以这条路径不必等别人退出，
        # 也不必拿独占门——只在整表离线回收时需要那两道关卡。
        incremental = self._autovacuum_pages > 0
        active = [t for t in self.txns.active_transactions() if t is not txn]
        if active and not incremental:
            # 别人还在跑：留给它提交或下一条自动提交语句再收。
            self._defer_autovacuum()
            return
        # 调用方可能还占着读者名额（并发写模式的 DML 走 ``read_guard``），
        # 或握着 ``_write_lock``；两种情况都不能在这里拿独占门。
        if not incremental:
            with self._readers_lock:
                if self._readers:
                    self._defer_autovacuum()
                    return
            if self._write_lock._is_owned():
                self._defer_autovacuum()
                return
        try:
            vacuum_txn = self.txns.begin()
            vacuum_txn.statement_scoped = True
        except (StorageError, OSError):
            return
        self._autovacuum_pending = False
        try:
            # 标志要盖住 commit_transaction：自动回收自己的提交也会走到
            # 那里，不清零就会套娃再触发一轮。
            self._in_autovacuum = True
            try:
                if incremental:
                    for table in candidates:
                        self.executor.run(
                            Vacuum(table=table.name, pages=self._autovacuum_pages),
                            vacuum_txn,
                        )
                else:
                    with self.exclusive_guard():
                        if self._closed:
                            self.txns.abort(vacuum_txn)
                            return
                        for table in candidates:
                            self.executor.run(Vacuum(table=table.name), vacuum_txn)
                self.commit_transaction(vacuum_txn, checkpoint=False)
            finally:
                self._in_autovacuum = False
        except (StorageError, OSError):
            # 回收是提交后的维护动作；这里不清账、也不记欠账——死行计数还
            # 挂在高位，下一条自动提交语句的提交点自然会再试一次。
            try:
                self.txns.abort(vacuum_txn)
            except Exception:
                pass
        except BaseException:
            try:
                self.txns.abort(vacuum_txn)
            except Exception:
                pass
            raise

    def run_pending_autovacuum(self) -> None:
        """把 ``_maybe_autovacuum`` 记下的欠账收一次。

        调用方必须已经退出自己的那道门（读者名额/写者锁都放掉了），否则
        会自己等自己。没有欠账时是一次纯读内存的快速返回。
        """
        if not self._autovacuum_pending:
            return
        self._maybe_autovacuum(None)

    def maybe_autovacuum(self) -> None:
        """给服务端等非 ``Database._run`` 提交路径使用的公开钩子。"""
        self._maybe_autovacuum(None)

    def _start_autovacuum_worker(self) -> None:
        """``autovacuum_interval_ms`` 非零时起一个 daemon 回收线程。

        形状照抄 :class:`~lumendb.storage.txn.TransactionManager` 的异步刷盘
        线程：一个 ``Condition`` 兼作睡眠与叫醒通道，``_autovacuum_stop`` 一旦
        置真就不再复位。默认（0）不起线程，行为与以前完全一致——只在提交
        路径上顺手收，进程退出也就不会有非 daemon 线程拖住。
        """
        if self._autovacuum_interval <= 0:
            return
        if not self._autovacuum_enabled or self._read_only:
            return
        with self._autovacuum_cv:
            if self._autovacuum_worker is not None or self._autovacuum_stop:
                return
            worker = threading.Thread(
                target=self._autovacuum_loop,
                name="lumendb-autovacuum",
                daemon=True,
            )
            self._autovacuum_worker = worker
        worker.start()

    def _autovacuum_loop(self) -> None:
        """睡够 naptime 或被叫醒，就扫一遍目录收够阈值的表。

        回收本身失败只吞存储层错误（维护动作不该把库拖垮）；``close`` 之后
        醒来立刻退出，绝不再碰已经关掉的页缓存。
        """
        while True:
            with self._autovacuum_cv:
                if not self._autovacuum_stop:
                    self._autovacuum_cv.wait(self._autovacuum_interval)
                if self._autovacuum_stop:
                    return
            if self._closed:
                return
            try:
                self._maybe_autovacuum(None)
            except (StorageError, OSError):
                # 页缓存/磁盘暂时不可用：等下一轮 naptime。
                continue
            except Exception:  # noqa: BLE001 - 后台线程不能把异常抛给谁
                _log.exception("后台自动回收失败，等下一轮再试")

    def stop_autovacuum_worker(self) -> None:
        """叫停后台回收线程并等它退出（``close`` 在关句柄之前调）。"""
        with self._autovacuum_cv:
            self._autovacuum_stop = True
            self._autovacuum_cv.notify_all()
            worker = self._autovacuum_worker
        if worker is not None:
            worker.join(timeout=10.0)
            self._autovacuum_worker = None

    def wake_autovacuum(self) -> None:
        """提交点记下欠账时顺手叫醒后台线程，别干等一个 naptime。"""
        with self._autovacuum_cv:
            self._autovacuum_cv.notify_all()

    def dead_rows_since_vacuum(self, table_name: str) -> int:
        """这张表还没被 VACUUM 收掉的死行数（内存账，重启归零）。"""
        table = self.catalog.get_table(table_name)
        return int(table.rows_deleted_since_vacuum)

    def _resolve_catalog_root(self) -> dict:
        """把 page 0 的目录根退到第一版"根页真的能用"的目录。

        只在恢复期调用一次。判据见 :mod:`lumendb.catalog.recoverable`：
        表根页必须是 HEAP、索引根页必须是 B+ 树页；``0`` 表示空表/空索引，
        合法。找不到可用的版本就原样返回，让 ``catalog.load()`` 照旧报错——
        这里不把"修不了"伪装成"修好了"。
        """
        store = self.catalog._store
        before = int(store.current_root())
        root, fallbacks, problems = choose_recoverable_root(self.catalog)
        if fallbacks == 0 or root == before:
            return {"root": before, "fallbacks": 0, "problems": problems}
        page = self.bp.fetch_page(0)
        try:
            with page.latch:
                page.set_u32(META_OFF_CATALOG_ROOT, root)
                self.bp.mark_dirty(page)
        finally:
            self.bp.unpin(0, dirty=True)
        self.bp.flush_page(0)
        self.disk.sync()
        self.catalog.invalidate_payload_cache()
        _log.warning(
            "目录根页 %s 引用了打不开的对象（%s），已回退 %s 版到根页 %s",
            before,
            "；".join(problems[:3]),
            fallbacks,
            root,
        )
        return {
            "root": root,
            "fallbacks": fallbacks,
            "problems": problems,
            "before": before,
        }

    def _read_catalog_chain(
        self, root: int
    ) -> Optional[tuple[list[int], dict, bool]]:
        """读一条 catalog 页链并解析 JSON；结构/类型不对返回 None。

        第三个返回值表示该链是否带 64 字节链头，搬迁时据此保持格式。
        """
        pages: list[int] = []
        parts: list[bytes] = []
        pid = root
        seen: set[int] = set()
        limit = self.disk.num_pages
        while pid not in (0, INVALID_PAGE_ID):
            if pid <= 0 or pid >= limit or pid in seen:
                return None
            seen.add(pid)
            raw = self.disk.read_page(pid)
            if (
                struct.unpack_from("<H", raw, 0)[0] != int(PageType.CATALOG)
                or struct.unpack_from("<I", raw, 16)[0] != pid
            ):
                return None
            pages.append(pid)
            parts.append(bytes(raw[32:PAGE_SIZE]))
            pid = struct.unpack_from("<I", raw, 8)[0]
        if not pages:
            return None
        try:
            header, payload = split_chain_blob(b"".join(parts))
            decoded = decode_catalog_payload(payload)
        except CatalogError:
            return None
        try:
            data = json.loads(decoded.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None
        if not isinstance(data, dict):
            return None
        return pages, data, header is not None

    def _relocate_catalog_for_truncate(self) -> int:
        """把文件尾的 catalog 版本链搬到空闲表最低页，返回搬迁页数。

        在 checkpoint 之后、``bp.close`` 之后调用：此时没有页被 pin，目录
        页只通过 page 0 的 ``catalog_root`` 和 payload 里的 ``previous_root``
        被引用。把当前版本与保留窗口内的历史目录链复制到低页，重写链内
        ``next/prev/page_id`` 和每个 payload 的 ``previous_root``，再一次性
        写 page 0 新根 + 已摘除的空闲表；旧页在新根 fsync 之后才释放。
        任何一步不满足（目录不在最高活页、空闲页不够、payload 变长）就原样
        返回 0，让原有截尾逻辑处理。
        """
        disk = self.disk
        if disk.num_pages <= 2:
            return 0
        free_ids = set(disk.free_page_ids())
        highest_live = 0
        for pid in range(disk.num_pages - 1, 0, -1):
            if pid not in free_ids:
                highest_live = pid
                break
        if highest_live == 0:
            return 0

        raw0 = disk.read_page(0)
        current_root = struct.unpack_from("<I", raw0, META_OFF_CATALOG_ROOT)[0]
        if current_root in (0, INVALID_PAGE_ID):
            return 0
        chains: list[dict[str, Any]] = []
        seen_roots: set[int] = set()
        root = current_root
        floor_version = 0
        while root not in (0, INVALID_PAGE_ID):
            if root in seen_roots:
                return 0
            seen_roots.add(root)
            chain = self._read_catalog_chain(root)
            if chain is None:
                return 0
            pages, data, has_header = chain
            entry: dict[str, Any] = {"root": root, "pages": pages, "data": data}
            if has_header:
                entry["chain_header"] = True
            chains.append(entry)
            version = int(data.get("catalog_version", 1))
            if floor_version == 0:
                floor_version = max(1, int(data.get("history_floor_version", 1)))
            if version <= floor_version:
                # 水位版本的 previous_root 指向已裁剪回收的页，不能跟过去。
                break
            root = int(data.get("previous_root", 0) or 0)

        old_pages = [pid for chain in chains for pid in chain["pages"]]
        if max(old_pages) != highest_live:
            return 0
        old_set = set(old_pages)
        candidates = sorted(pid for pid in free_ids if pid > 0 and pid not in old_set)

        def encoded_payload(chain: dict[str, Any], previous_root: int) -> bytes:
            data = dict(chain["data"])
            data["previous_root"] = previous_root
            body = encode_catalog_payload(
                json.dumps(
                    data, ensure_ascii=False, separators=(",", ":")
                ).encode("utf-8")
            )
            # 链头也要跟着搬：版本/水位/创建时间不变，上一版根页换成新页号。
            # 没有链头的旧链搬完后仍保持旧格式，读取方照样能解析。
            if "chain_header" not in chain:
                return body
            return (
                encode_chain_header(
                    catalog_version=int(data.get("catalog_version", 1)),
                    previous_root=previous_root,
                    history_floor_version=max(
                        1, int(data.get("history_floor_version", 1))
                    ),
                    created_at=str(data.get("created_at", "")),
                )
                + body
            )

        # 先按“重编码后的页数”分配候选页，而不是沿用旧链页数：旧文件里
        # 未压缩的大目录链搬一次就能缩成少量压缩页。previous_root 的十进制
        # 长度只影响几个字节，这里先用 0 估算，实数超出预算就整体放弃。
        cursor = 0
        mapping: dict[int, int] = {}
        for chain in chains:
            estimate = encoded_payload(chain, 0)
            count = max(1, (len(estimate) + PAGE_SIZE - 33) // (PAGE_SIZE - 32))
            if cursor + count > len(candidates):
                return 0
            chain["new_pages"] = candidates[cursor : cursor + count]
            mapping[chain["root"]] = chain["new_pages"][0]
            cursor += count
        payloads: dict[int, bytes] = {}
        for chain in chains:
            prev = int(chain["data"].get("previous_root", 0) or 0)
            payload = encoded_payload(
                chain, mapping.get(prev, 0) if prev else 0
            )
            if len(payload) > len(chain["new_pages"]) * (PAGE_SIZE - 32):
                return 0
            payloads[chain["root"]] = payload

        chosen = [pid for chain in chains for pid in chain["new_pages"]]
        if not disk.reserve_free_pages(chosen):
            return 0

        for chain in chains:
            new_pages = chain["new_pages"]
            payload = payloads[chain["root"]]
            for i, pid in enumerate(new_pages):
                next_pid = (
                    new_pages[i + 1] if i + 1 < len(new_pages) else INVALID_PAGE_ID
                )
                prev_pid = new_pages[i - 1] if i > 0 else INVALID_PAGE_ID
                buf = bytearray(PAGE_SIZE)
                struct.pack_into("<H", buf, 0, int(PageType.CATALOG))
                struct.pack_into("<I", buf, 8, next_pid)
                struct.pack_into("<I", buf, 12, prev_pid)
                struct.pack_into("<I", buf, 16, pid)
                chunk = payload[i * (PAGE_SIZE - 32) : (i + 1) * (PAGE_SIZE - 32)]
                buf[32 : 32 + len(chunk)] = chunk
                disk.write_page(pid, buf)

        raw0 = bytearray(disk.read_page(0))
        struct.pack_into(
            "<I", raw0, META_OFF_CATALOG_ROOT, mapping[current_root]
        )
        disk.write_meta_page(raw0)
        disk.sync()
        # 新根已经落盘；旧链这时才允许变成 FREE 页。
        disk.release_pages(old_pages)
        # 目录页整条换了位置，内存里按旧根缓存的解析结果不能再复用。
        self.catalog.invalidate_payload_cache()
        return len(old_pages)

    def close(self) -> None:
        """关闭数据库句柄。

        [Review-Fix] 关闭必须与写语句互斥：并发降级（``Replica.step_down``）
        会在另一个线程里调到这里，若直接 ``flush_all`` + 关 fd，正在执行的
        语句会把页写到已经关闭的句柄上。
        """
        # 后台回收线程必须先停：它一醒就要新开事务、拿写者锁扫页，而 close
        # 接下来要独占写者锁。停在线程外面（拿写者锁之前），否则它正卡在
        # ``exclusive_guard`` 里等这把锁，join 只能干等到超时。
        self.stop_autovacuum_worker()
        with self._write_lock:
            if self._closed:
                return  # 幂等：step_down() 之后 Replica.close() 还会再调一次
            self._closed = True
            # 先等只读语句退出，再 abort 事务/关闭句柄；反过来的话，一个
            # 正在扫描页的 SELECT 可能在 undo 之后继续用已失效的页。
            # 关闭期间置 no_readers：新读者不再进门，而是直接收到
            # "数据库已关闭"；否则持续涌入的读者会让这里等不到 0。
            with self._readers_cv:
                self._no_readers = True
                self._readers_cv.notify_all()
                while self._readers:
                    self._readers_cv.wait()
            if self._txn is not None:
                txn = self._txn
                self._txn = None
                try:
                    self.txns.abort(txn)
                except Exception:
                    # abort 的 undo 失败现在会抛错（锁已释放、状态已落
                    # ABORTED），但 close 必须继续关句柄；异常只留痕。
                    _log.exception("关闭数据库时回滚当前事务失败，继续关闭")
                # 保存点事务还握着写者锁并置了 _no_readers；同线程 close 是
                # 可重入进来的，不在这里放门会留下永久 no_readers。
                self._exit_savepoint_mode(txn)
            # 线协议事务不经过 self._txn；不 abort 它们会在 close 之后继续
            # 持有写者锁/未提交页，甚至把 COMMIT 写进已关闭的 WAL。
            try:
                aborted = self.txns.abort_all()
                if aborted:
                    _log.info("关闭数据库时回滚了 %s 个活动事务", aborted)
            except Exception:
                _log.exception("关闭数据库时回滚活动事务失败")
            # abort_all 不带数据库门面的保存点状态；线协议事务也可能握着
            # 保存点写者锁，这里统一释放，避免 close 之后 no_readers 永久为真。
            if self._savepoint_txn is not None:
                self._exit_savepoint_mode(self._savepoint_txn)
            # 裁剪必须在 flush 之前：它要写新的目录链头，越晚写越可能被
            # 已经冲掉的页盖住。异常只在日志里留痕，关库本身不因此失败。
            self._enforce_catalog_page_budget()
            can_truncate = False
            try:
                # [Review-Fix] 异步提交的后台刷盘线程必须在 flush_all / 关句柄
                # 之前停下并做最后一次 fsync：否则 flush_all 可能拿着还在
                # 变的 WAL 状态去刷页，或刷盘线程把记录写进已关闭的句柄。
                # 同步模式（默认）下这是一次空调用后的普通 flush。
                try:
                    self.txns.stop_async_committer()
                except Exception:
                    _log.exception("关闭时最终刷盘失败，后续步骤继续")
                self.bp.flush_all()
                if not self._read_only and self.disk.free_page_count:
                    # 截尾前必须把 checkpoint 推进到当前 LSN：否则下次恢复会用
                    # 旧 checkpoint 重放 WAL，``ensure_page`` 又把已截掉的页
                    # 扩回来（甚至把孤儿页写成脏页），截断就白做了。
                    # checkpoint 会裁剪 checkpoint 之前的 WAL 段，重放从
                    # 当前 LSN 起步，不会再碰这些已释放页。
                    try:
                        self.recovery.checkpoint()
                        can_truncate = True
                    except Exception:
                        _log.exception("关闭前 checkpoint 失败，跳过文件截尾")
            finally:
                self.bp.close()
                self.wal.close()
                try:
                    if can_truncate:
                        # 目录版本链若正好压在文件尾，truncate 不能搬移活页；
                        # 先把它复制到空闲表低页，旧页释放后截尾才有意义。
                        try:
                            self._relocate_catalog_for_truncate()
                        except Exception:
                            _log.exception("关闭时搬迁目录页失败，跳过目录搬迁")
                        # Buffer Pool 已关闭，此时没有页被 pin/缓存；把文件尾
                        # 连续的已释放页真正截掉。中间空页仍留给后续分配复用。
                        self.disk.truncate_free_tail()
                finally:
                    self.disk.close()

    def __enter__(self) -> "Database":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()


__all__ = ["Database"]
