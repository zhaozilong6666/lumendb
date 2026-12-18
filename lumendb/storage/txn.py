"""事务管理与 MVCC 可见性。

LumenDB 的并发控制只有一套机制：**快照隔离（snapshot isolation）**。

* 每个事务开始时拿一个 ``snapshot_xid`` 和当时仍活跃的事务集合；
* 一个版本对事务 T 可见，当且仅当插入者已提交且早于 T 的快照，并且删除者
  未提交或晚于 T 的快照；
* 写冲突由行级锁在更高层处理（``storage/lock.py``）。

这里刻意不实现"读已提交"与"可重复读"两套代码路径：多一套路径就多一倍
组合测试，而面试里真正被问的是"你的可见性规则是什么、为什么正确"。
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field
from enum import IntEnum
from typing import TYPE_CHECKING, Any, Callable, Optional

from ..errors import (
    NotSupportedError,
    TransactionAbortedError,
    TransactionError,
)
from .pager import DiskManager
from .wal import WAL

if TYPE_CHECKING:  # pragma: no cover
    from .bufferpool import BufferPoolManager
    from .lock import LockManager
    from .record import RID

_log = logging.getLogger(__name__)

#: 事务号预留块大小。崩溃后重启时，下一个 xid 从这个块的边界继续，
#: 保证不会复用已经写进记录头的事务号。
#: 异步提交下"还没 fsync 的 WAL 字节数"上限。超过它就当场同步刷一次：
#: 一旦 fsync 因为磁盘卡顿/网络盘抖动变慢，提交速率 × 卡顿时长会把内存撑爆。
#: 用一个上限把"无界内存"换成"偶发的一次同步延迟"，这是唯一可接受的退路。
ASYNC_COMMIT_MAX_PENDING_BYTES = 8 * 1024 * 1024

XID_RESERVE_BLOCK = 1024

#: 事务结局表保留的最近条目数。见 ``TransactionManager._prune_states``。
STATE_RETAIN = 1024


class TxnState(IntEnum):
    ACTIVE = 1
    COMMITTED = 2
    ABORTED = 3


@dataclass
class TxnSavepoint:
    """事务内保存点：记录页 undo、DDL 内存 undo 与延迟约束状态。"""

    name: str
    page_depth: int
    undo_depth: int
    #: 行级逻辑 undo 深度；并发 DML 的保存点不靠整页原像，而是把保存点之后
    #: 的 INSERT/UPDATE/DELETE 记成闭包，回滚时逐条反向撤销。
    row_undo_depth: int = 0
    #: 保存点建立时的延迟外键队列；ROLLBACK TO 必须一并恢复，否则保存点
    #: 之后的 INSERT/DELETE 会把已撤销的检查残留到提交阶段。
    deferred_fk_rows: frozenset[tuple[str, "RID"]] = field(default_factory=frozenset)
    deferred_ref_checks: frozenset[tuple[str, str, tuple[Any, ...]]] = field(
        default_factory=frozenset
    )
    constraint_modes: dict[str, str] = field(default_factory=dict)


@dataclass
class Transaction:
    xid: int
    snapshot_xid: int
    active_at_start: frozenset[int]
    #: 由 Database 自动提交的"单语句事务"（客户端没有显式 BEGIN）。
    #: 并发 DML 的 UPDATE 只能在这类事务里做锁后重读最新已提交版本：
    #: 显式事务的快照必须稳定，不能因为等锁而漂移。
    statement_scoped: bool = False
    state: TxnState = TxnState.ACTIVE
    first_lsn: int = 0
    last_lsn: int = 0
    #: COMMIT 记录是否已经写进 WAL。**不能用 last_lsn 判断**：事务开始时
    #: last_lsn 就被置成 first_lsn（非 0），WAL 写失败时它不会变回 0。
    #: 提交失败后要靠这个标记区分"没持久化（必须回滚）"与"记录已落盘、
    #: 只是后续步骤失败（事实上已提交，不能 undo）"。
    commit_record_written: bool = False
    #: 本事务是否已经把目录锁握到事务结束（DDL 必须如此：未提交的 schema
    #: 变化不能被别的 DML 的目录快照写进磁盘）。并发 DML 的目录保存只做
    #: 短锁，保存完立即释放。
    catalog_hold: bool = False
    #: 该事务是否进入"保存点物理回滚"模式（并发 DML 下由数据库门面置位）：
    #: 事务持有写者锁、暂时关闭逻辑回滚，保证 ROLLBACK TO 能真正撤回。
    physical_savepoint: bool = False
    #: DDL 的内存逆操作；abort 时逆序执行，页级 undo 由 WAL 负责。
    undo_log: list = field(default_factory=list)
    #: 行级逻辑 undo：并发 DML 下保存点之后（以及整事务，``capture_row_undo``
    #: 自第一笔记堆写打开）的堆写逐条记录闭包。整事务 ROLLBACK 与
    #: ROLLBACK TO SAVEPOINT 都逆序执行；它不是整页原像，不能只靠可见性。
    row_undo_log: list[Callable[[], None]] = field(default_factory=list)
    #: 是否正在记录行级逻辑 undo。由 Database 在第一次 SAVEPOINT 时打开；
    #: 并发 DML 下 heap 自第一笔记堆写打开（整事务回滚也要撤行）；提交即清。
    capture_row_undo: bool = False
    #: SAVEPOINT 栈；ROLLBACK TO 只撤销保存点之后的页/对象变更。
    savepoints: list[TxnSavepoint] = field(default_factory=list)
    #: 延迟外键：提交时需要重新检查的行，以及被删除/改写的被引用键。
    deferred_fk_rows: set[tuple[str, RID]] = field(default_factory=set)
    deferred_ref_checks: set[tuple[str, str, tuple[Any, ...]]] = field(
        default_factory=set
    )
    #: ``SET CONSTRAINTS`` 对当前事务生效的约束时机覆盖。
    constraint_modes: dict[str, str] = field(default_factory=dict)
    #: 本事务写过（或 DDL 改过）的表名。
    #:
    #: 提交前补检延迟 UNIQUE 时要按表扫描，没有这个集合就只能"每张表都扫一遍"
    #: ——一个只写 1 行的语句也会变成 O(全库行数)。保守取并集即可：多扫一张表
    #: 只是浪费，不会漏判。
    touched_tables: set[str] = field(default_factory=set)
    #: 本事务是否真的写过页。提交点复检写围栏时用它区分"只读事务"：
    #: 自动提交的 SELECT 也会 begin/commit 一对，不能因为旧主被 fence 掉
    #: 就连读都不让做。
    wrote: bool = False
    #: 本事务已经摘链/重建后不再被任何结构引用的页号。只在 COMMIT 后交给
    #: DiskManager 复用；ROLLBACK 时直接丢弃，页面仍由 WAL undo 指回旧结构。
    freed_pages: set[int] = field(default_factory=set)
    #: 本事务写进目录、并被目录指针（表根 / 链尾 / 索引根）引用到的页号。
    #: COMMIT 返回前必须把这些页真正写出：目录已经说"表根是这页"，页本身
    #: 就不能还停在缓冲池里，否则掉电后目录会指向 FREE 页。
    structure_pages: set[int] = field(default_factory=set)
    #: 本事务通过 ``BufferPool.new_page`` 新分配的页号。回滚时只有"没有别的
    #: 事务与它重叠"才敢放回空闲表：其他写事务可能已经把这些页挂进自己的
    #: 页链，提前复用会让已提交结构指向被覆盖的页。重叠场景宁可泄漏。
    allocated_pages: set[int] = field(default_factory=set)
    #: 入口就确定"这条语句只会读"的事务（自动提交的 SELECT/EXPLAIN/SHOW）。
    #: 它们不写 BEGIN/COMMIT/ABORT 记录，所以既不争 WAL 锁，也不在提交时
    #: 触发 fsync；MVCC 只需要内存里的结局表。
    read_only: bool = False

    def require_active(self) -> None:
        if self.state is not TxnState.ACTIVE:
            raise TransactionAbortedError(
                f"事务 {self.xid} 已 {'提交' if self.state is TxnState.COMMITTED else '回滚'}，不能继续使用",
                hint="BEGIN 一个新事务",
            )

    @property
    def is_active(self) -> bool:
        return self.state is TxnState.ACTIVE

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Txn {self.xid} {self.state.name}>"


class TransactionManager:
    """事务号分配、状态维护与可见性判定。"""

    def __init__(
        self,
        disk: DiskManager,
        wal: WAL,
        buffer_pool: Optional["BufferPoolManager"] = None,
        locks: Optional["LockManager"] = None,
        write_fence: Optional[Callable[[], None]] = None,
        commit_barrier: Optional[Callable[[int], None]] = None,
        async_commit_interval_ms: int = 0,
    ) -> None:
        self._disk = disk
        self._wal = wal
        self._bp = buffer_pool
        self._locks = locks
        #: 写围栏回调（租约/任期/提升 marker）。它在**提交点**再检查一次：
        #: 语句入口的检查不足以保证安全，一条长语句可以跨越租约到期。
        self._write_fence = write_fence
        #: 提交屏障：本地 COMMIT 记录落盘后、返回成功前调用，参数是本事务
        #: COMMIT 记录的 LSN。同步复制用它等"多数派已持有该 LSN"。
        self._commit_barrier = commit_barrier
        #: 异步提交：>0 时提交不等 fsync，由后台线程最多每 N 毫秒刷一次。
        #: 0 时完全走原来的组提交路径（默认，语义不变）。
        self._async_interval = max(0, int(async_commit_interval_ms)) / 1000.0
        if self._async_interval and commit_barrier is not None:
            raise NotSupportedError(
                "异步提交与提交屏障不能同时启用",
                hint="同步复制需要“已提交即已落到多数派”，与异步提交互斥",
            )
        self._flusher: Optional[threading.Thread] = None
        #: 刷盘请求用一个**独立的** Condition：刷盘要花 1ms 量级，不能在
        #: 持 TM 主锁时等它，否则又把所有提交串回去了。
        self._flush_cv = threading.Condition()
        self._flush_wanted = False
        self._flusher_stop = False
        #: 异步提交的待刷盘字节上限（背压）。超过它就当场同步刷一次，
        #: 把"fsync 卡住 → 内存无界增长"换成"多花一次延迟"。
        self._async_max_pending_bytes = ASYNC_COMMIT_MAX_PENDING_BYTES
        self._lock = threading.RLock()
        self._states: dict[int, TxnState] = {}
        #: 已提交事务的 COMMIT 记录 LSN。只保留当前 WAL 窗口（进程内新增 +
        #: 启动恢复时从 WAL 重建）；checkpoint 截断前的更早提交不在这里。
        self._commit_lsns: dict[int, int] = {}
        self._commit_order: list[tuple[int, int]] = []
        #: 提交时刻（微秒，``time.time_ns() // 1000``）。与 ``_commit_order``
        #: 同步维护，供 ``AS OF SYSTEM TIME '<时间>'`` 把墙钟映射成提交点。
        self._commit_times: dict[int, int] = {}
        #: 已发出的最大提交时刻。提交时刻必须随提交顺序**严格递增**：墙钟回拨
        #: （NTP 校正、虚拟机快照恢复）时若直接记 now，时间轴就不再单调，
        #: "目标时刻及以前最后一次提交"会退化成"随便取一个"。
        self._last_commit_stamp = 0
        self._active: set[int] = set()
        #: 活跃事务集合变化时唤醒等待者。VACUUM 用它等一个"没有别的活跃
        #: 事务"的窗口，避免空闲显式事务把维护操作直接拒掉。
        self._active_cv = threading.Condition(self._lock)
        #: 活动事务对象表。线协议事务不一定挂在 Database._txn 上；关闭数据库
        #: 时需要能逐个 abort，否则它们会继续持有写者锁/未提交页。
        self._txns: dict[int, Transaction] = {}
        #: 活跃事务的 BEGIN LSN；checkpoint 回收 WAL 时必须保留到这里。
        self._active_starts: dict[int, int] = {}
        self._current: Optional[Transaction] = None
        # 组提交：提交记录先入队，由一个 leader 统一刷盘；其余提交等待
        # durable_lsn 覆盖自己的目标 LSN 后再标记为 COMMITTED。
        self._commit_condition = threading.Condition(self._lock)
        self._commit_queue: list[tuple[Transaction, int, int]] = []
        self._commit_leader = False
        self._commit_error: Optional[BaseException] = None
        self._xid_ceiling = max(disk.meta.next_xid, 1)
        self._next_xid = self._xid_ceiling

    # -- xid 分配 -----------------------------------------------------------

    def _allocate_xid(self) -> int:
        with self._lock:
            if self._next_xid >= self._xid_ceiling:
                # 预留新块并把上界持久化。崩溃后从这里继续，绝不会回溯。
                self._xid_ceiling += XID_RESERVE_BLOCK
                self._disk.meta.next_xid = self._xid_ceiling
                self._disk._persist_meta()
                self._disk.sync()
            xid = self._next_xid
            self._next_xid += 1
            return xid

    # -- 生命周期 -----------------------------------------------------------

    def begin(self, read_only: bool = False) -> Transaction:
        """开启事务。

        ``read_only=True`` 给"入口就确定只读"的语句用（自动提交的
        SELECT / EXPLAIN / SHOW）：不写 BEGIN 记录，因此不抢 WAL 写锁、
        不在提交时触发 fsync。只读事务不产生任何页写，崩溃恢复不需要
        认识它；但它的快照起点仍登记进 ``_active_starts``，否则长读事务
        要读的旧版本页会被 checkpoint 提前回收。
        """
        with self._lock:
            xid = self._allocate_xid()
            active_at_start = frozenset(self._active)
            txn = Transaction(
                xid=xid,
                snapshot_xid=xid,
                active_at_start=active_at_start,
                read_only=read_only,
            )
            self._states[xid] = TxnState.ACTIVE
            self._active.add(xid)
            self._txns[xid] = txn
            if read_only:
                txn.first_lsn = self._wal.next_lsn
            else:
                txn.first_lsn = self._wal.begin(xid)
            txn.last_lsn = txn.first_lsn
            self._active_starts[xid] = txn.first_lsn
            self._current = txn
            self._active_cv.notify_all()
            return txn

    def commit(self, txn: Transaction) -> None:
        follower = False
        with self._lock:
            txn.require_active()
            if txn.read_only and not txn.wrote:
                # 只读事务没有要持久化的东西：不写 COMMIT 记录、不进组提交
                # 队列、不触发 fsync。这是"每次 SELECT 都 fsync 一次"的
                # 根因——组提交的 leader 必然调 wal.flush()。
                self._mark_committed(txn)
                return
            # [Review-Fix] 提交点复检写围栏：租约/任期可能在语句执行期间
            # 已经过期或被更高的任期取代。此处抛错 → COMMIT 记录不会被
            # 追加，调用方 abort，没有“已持久化的已提交事务”产生。
            if self._write_fence is not None and txn.wrote:
                self._write_fence()
            # 整事务回滚的行 undo 只在 abort 里跑；提交即冻结，闭包不再
            # 需要（留着只占内存，也可能被误当成未提交的变更）。
            txn.row_undo_log.clear()
            txn.capture_row_undo = False
            # 时刻在写 COMMIT 之前定下来：副本要拿到主库的提交时刻，才能
            # 在本地按时间回溯到同一个历史点。
            commit_stamp = self._next_commit_stamp_locked()
            txn.last_lsn = self._wal.commit(
                txn.xid, commit_time_us=commit_stamp
            )
            txn.commit_record_written = True
            if self._async_interval:
                # [Review-Fix] 异步提交：不等 fsync，先把事务标成已提交（对
                # 其它会话可见），再让后台线程分次刷盘。丢电只会丢掉
                # “日志还没刷”的尾部提交，不会丢一致性：任何脏页落盘前都会
                # 强制 ``wal.flush_upto(page_lsn)``（bufferpool 模块的不变量）。
                if self._commit_error is not None:
                    # 之前的刷盘已经失败过：WAL 状态未知，不能再接受新提交。
                    raise TransactionError(
                        f"事务 {txn.xid} 提交失败：WAL 刷盘错误"
                    ) from self._commit_error
                self._mark_committed(txn, commit_stamp)
                # 背压：待刷盘字节超过上限就当场同步刷一次，不让内存无界增长。
                needs_flush = True
                backpressure = self._wal.pending_bytes > self._async_max_pending_bytes
            else:
                needs_flush = False
                self._commit_queue.append((txn, txn.last_lsn, commit_stamp))
                follower = self._commit_leader
                if not follower:
                    self._commit_leader = True

        if needs_flush:
            if backpressure:
                self.flush_now()
            else:
                self._request_flush()
            self._await_majority(txn)
            return
        if follower:
            # 已有 leader 在刷盘；等它覆盖到自己的 LSN。
            with self._lock:
                while txn.state is TxnState.ACTIVE:
                    self._commit_condition.wait()
                    if self._commit_error is not None:
                        raise TransactionError(
                            f"事务 {txn.xid} 提交失败：WAL 刷盘错误"
                        ) from self._commit_error
        else:
            try:
                self._run_commit_group()
            except BaseException as exc:
                with self._lock:
                    self._commit_error = exc
                    self._commit_leader = False
                    self._commit_condition.notify_all()
                raise

        # 同步复制的屏障：本地已 fsync，但要等多数派追上这个 LSN 才对调用方
        # 报告成功。注意这里**不再持锁**——等水位可能要几十毫秒，持 TM 锁
        # 会把同批其它提交一起卡住。
        self._await_majority(txn)

    def set_commit_barrier(
        self, barrier: Optional[Callable[[int], None]]
    ) -> None:
        """替换提交屏障（None 表示关闭同步复制）。"""
        if barrier is not None and self._async_interval:
            raise NotSupportedError(
                "异步提交与同步复制的提交屏障不能同时启用",
                hint="先把 async_commit_interval_ms 设为 0",
            )
        self._commit_barrier = barrier

    # -- 异步提交 -----------------------------------------------------------

    @property
    def durable_lsn(self) -> int:
        """已经 fsync 覆盖到的最后一条记录的 LSN（0 表示日志为空）。

        同步提交下它总是赶上已提交事务；异步提交下它可能落后最后几个提交——
        掉电会丢掉这些。运维/测试要判“真的落盘”就只看它，不要看
        ``last_lsn``。

        [Review-Fix] 这里直接问 WAL，而不是在刷盘线程里自己维护一份。原因是
        还有**第二条**能把日志变持久的路径：``BufferPool.flush_page`` 在任何
        脏页落盘前调 ``wal.flush_upto(page_lsn)``。自己维护的那份看不见它，
        会长期低报（保守但误导），运维照它排查会以为数据没落盘。
        """
        return self._wal.durable_lsn

    def flush_now(self) -> int:
        """立即刷 WAL 并返回 durable_lsn（异步提交下幂等）。"""
        return self._wal.flush()

    @property
    def pending_wal_bytes(self) -> int:
        """还没 fsync 的 WAL 字节数（异步提交下用来做内存背压）。"""
        return self._wal.pending_bytes

    def _request_flush(self) -> None:
        """叫醒后台刷盘线程（可能没有：第一次提交时才创建）。"""
        if self._flusher is None:
            with self._flush_cv:
                if self._flusher is None:
                    self._flusher = threading.Thread(
                        target=self._flush_loop,
                        name="lumendb-async-committer",
                        daemon=True,
                    )
                    self._flusher.start()
        with self._flush_cv:
            self._flush_wanted = True
            self._flush_cv.notify()

    def _flush_loop(self) -> None:
        """后台刷盘：被请求就刷，刷完再睡 interval，从而把 interval 内的
        所有提交合并成一次 fsync。

        顺序很关键：先刷再睡。反过来的话，最后一批提交会多等一个完整的
        interval 才落盘，丢掉窗口里本来能拿到的合并收益。
        """
        while True:
            with self._flush_cv:
                while not self._flush_wanted and not self._flusher_stop:
                    self._flush_cv.wait()
                if self._flusher_stop and not self._flush_wanted:
                    return
                self._flush_wanted = False
            try:
                self._wal.flush()
            except BaseException as exc:
                with self._lock:
                    self._commit_error = exc
                continue
            with self._lock:
                self._commit_error = None
            if self._async_interval:
                time.sleep(self._async_interval)

    def stop_async_committer(self) -> None:
        """停掉后台刷盘线程并做一次最终 fsync（关库路径，幂等）。"""
        with self._flush_cv:
            self._flusher_stop = True
            self._flush_cv.notify_all()
            flusher = self._flusher
        if flusher is not None:
            flusher.join(timeout=10.0)
        self._flusher = None
        self.flush_now()

    def _await_majority(self, txn: Transaction) -> None:
        barrier = self._commit_barrier
        if barrier is None or not txn.wrote:
            # 只读事务（自动提交的 SELECT 也算）没有需要复制的写入，
            # 不能让它们去等水位——否则每次查询都要卡到超时。
            return
        barrier(int(txn.last_lsn))

    def _run_commit_group(self) -> None:
        """leader 循环：把当前队列里的提交合并成一次 WAL 刷盘。

        新提交可能在前一次 ``flush`` 之后才追加，所以队列非空时继续循环；
        每个被覆盖的提交立即标记为 COMMITTED 并唤醒等待者。
        """
        while True:
            with self._lock:
                batch = self._commit_queue
                self._commit_queue = []
            durable = self._wal.flush()
            with self._lock:
                # 一次 fsync 失败只属于那一批提交；后续 flush 成功必须清掉
                # 旧错误，否则后到的 follower 即使自己的 COMMIT 已 durable，
                # 也会被历史错误惊醒并报“提交失败”。
                self._commit_error = None
                committed_any = False
                remaining: list[tuple[Transaction, int, int]] = []
                for pending, target, stamp in batch:
                    if pending.state is not TxnState.ACTIVE:
                        continue
                    if target <= durable:
                        self._mark_committed(pending, stamp)
                        committed_any = True
                    else:
                        remaining.append((pending, target, stamp))
                if remaining:
                    self._commit_queue.extend(remaining)
                if self._commit_queue:
                    if committed_any:
                        self._commit_condition.notify_all()
                    continue
                self._commit_leader = False
                self._commit_condition.notify_all()
                return

    def _next_commit_stamp_locked(self) -> int:
        """分配下一个提交时刻；调用方必须持有 ``self._lock``。

        严格递增：墙钟回拨（NTP 校正、快照恢复）时退化成“上一条 + 1µs”，
        保证 LSN 序与时间序一致，按时间查才能二分。
        """
        now = time.time_ns() // 1000
        stamp = now if now > self._last_commit_stamp else self._last_commit_stamp + 1
        self._last_commit_stamp = stamp
        return stamp

    def _mark_committed(self, txn: Transaction, stamp: int = 0) -> None:
        txn.state = TxnState.COMMITTED
        if txn.commit_record_written and int(txn.last_lsn) > 0:
            lsn = int(txn.last_lsn)
            if txn.xid not in self._commit_lsns:
                self._commit_lsns[txn.xid] = lsn
                self._commit_order.append((txn.xid, lsn))
                # 时间只在第一次登记时记：同一 xid 的重复标记（恢复重放、
                # follower 唤醒）不应该把提交时刻往后推。
                if not stamp:
                    stamp = self._next_commit_stamp_locked()
                self._commit_times.setdefault(txn.xid, stamp)
        self._states[txn.xid] = TxnState.COMMITTED
        self._active.discard(txn.xid)
        self._active_starts.pop(txn.xid, None)
        self._txns.pop(txn.xid, None)
        if self._bp is not None:
            self._bp.clear_undo(txn.xid)
        txn.undo_log.clear()
        txn.savepoints.clear()
        txn.touched_tables.clear()
        txn.allocated_pages.clear()
        if self._current is txn:
            self._current = None
        self._release_locks(txn.xid)
        self._prune_states()
        self._active_cv.notify_all()

    def install_commit_lsns(self, entries: dict[int, int]) -> None:
        """恢复时装入提交 LSN 账本（按 LSN 排序，去重）。"""
        with self._lock:
            merged = dict(self._commit_lsns)
            for xid, lsn in entries.items():
                value = int(lsn)
                previous = merged.get(int(xid))
                if previous is None or value > previous:
                    merged[int(xid)] = value
            self._commit_lsns = merged
            self._commit_order = sorted(
                merged.items(), key=lambda item: (item[1], item[0])
            )

    def replace_commit_log(self, entries: list[tuple] | dict[int, int]) -> None:
        """用持久账本中实际保留的条目重建内存账本。

        条目可带第三列提交时刻；不带则沿用内存里已有的时间。checkpoint 之后
        WAL 会裁掉旧段，但提交账本仍保留最近若干条；这里把内存账本对齐到
        磁盘账本，避免“账本文件有、SHOW COMMIT LOG 没有”。checkpoint 生成
        账本快照与替换内存账本之间可能有新提交：它们的 COMMIT LSN 大于快照
        里最大的条目，必须保留，不能被这次对齐误删。
        """
        if isinstance(entries, dict):
            items = list(entries.items())
        else:
            items = list(entries)
        retained: dict[int, int] = {}
        stamps: dict[int, int] = {}
        for item in items:
            values = tuple(item)
            if len(values) >= 3:
                xid, lsn, stamp = values[0], values[1], values[2]
            else:
                (xid, lsn), stamp = values, 0
            value = int(lsn)
            previous = retained.get(int(xid))
            if previous is None or value > previous:
                retained[int(xid)] = value
            if stamp:
                stamps[int(xid)] = int(stamp)
        with self._lock:
            cutoff = max(retained.values()) if retained else None
            for xid, lsn in self._commit_lsns.items():
                if cutoff is None or int(lsn) > cutoff:
                    previous = retained.get(int(xid))
                    if previous is None or int(lsn) > previous:
                        retained[int(xid)] = int(lsn)
            self._commit_lsns = retained
            self._commit_order = sorted(
                retained.items(), key=lambda item: (item[1], item[0])
            )
            for xid, stamp in stamps.items():
                self._commit_times.setdefault(xid, stamp)
                if stamp > self._last_commit_stamp:
                    self._last_commit_stamp = stamp
            # 被裁掉的 xid 连同提交时刻一起清掉，避免时间表随长跑无限增长。
            self._commit_times = {
                xid: stamp
                for xid, stamp in self._commit_times.items()
                if xid in retained
            }

    def install_commit_times(self, times: dict[int, int]) -> None:
        """装入持久账本里的提交时刻（微秒）；0/缺失表示时间未知。"""
        if not times:
            return
        with self._lock:
            for xid, stamp in times.items():
                stamp = int(stamp or 0)
                if stamp > 0:
                    self._commit_times.setdefault(int(xid), stamp)
                    if stamp > self._last_commit_stamp:
                        self._last_commit_stamp = stamp

    def prune_commit_log_before(self, lsn: int) -> None:
        """checkpoint 截断 WAL 后，丢掉已经不在 WAL 窗口里的提交记录。"""
        with self._lock:
            self._commit_order = [
                (xid, commit_lsn)
                for xid, commit_lsn in self._commit_order
                if commit_lsn >= lsn
            ]
            self._commit_lsns = dict(self._commit_order)
            self._commit_times = {
                xid: stamp
                for xid, stamp in self._commit_times.items()
                if xid in self._commit_lsns
            }

    def commit_log(self, limit: Optional[int] = None) -> list[tuple[int, int]]:
        """返回 ``(xid, commit_lsn)``，按提交 LSN 升序；limit 取最近 N 条。"""
        with self._lock:
            entries = self._commit_order
            if limit is not None and limit >= 0:
                entries = entries[-limit:] if limit else []
            return list(entries)

    def commit_log_with_time(
        self, limit: Optional[int] = None
    ) -> list[tuple[int, int, int]]:
        """返回 ``(xid, commit_lsn, commit_time_us)``，按提交 LSN 升序。

        时间未知（早于 v2 账本的条目、恢复重放前的旧记录）为 0；调用方
        必须把它们当作“不知道”，不能当成“很久以前”。
        """
        with self._lock:
            entries = self._commit_order
            if limit is not None and limit >= 0:
                entries = entries[-limit:] if limit else []
            return [
                (xid, lsn, self._commit_times.get(xid, 0))
                for xid, lsn in entries
            ]

    def _reclaim_allocated_pages(self, txn: Transaction) -> None:
        """回滚后把本事务新分配、且确定无人引用的页还给空闲表。

        只在两个保守条件同时成立时动手：回滚时没有别的活跃事务，且本事务
        开始后没有别的提交。满足这两条，别的写事务就不可能在共享的
        ``table.last_page`` / B+ 树根之后追加页，也不可能还持着本事务新页
        的读引用。只要有一丝重叠就不回收——空间泄漏比把已提交页链指向被
        复用页安全得多。
        """
        pages = set(txn.allocated_pages)
        try:
            if not pages or self._bp is None:
                return
            # 逻辑回滚不恢复页链/根指针：堆页仍在表里，只是行不可见；把页
            # 还回去会让下一次扫描沿链走进一个 FREE 页。只在物理 undo 后收。
            if self._bp.logical_abort:
                return
            if self._active - {txn.xid}:
                return
            if any(lsn > txn.first_lsn for _xid, lsn in self._commit_order):
                return
            dropped = self._bp.drop_pages(sorted(pages))
            if not dropped:
                return
            accepted = self._disk.release_pages(dropped)
            if accepted:
                _log.debug(
                    "回滚事务 %s 回收 %s 个新分配页", txn.xid, accepted
                )
        except Exception:  # pragma: no cover - 回收是尽力而为
            _log.exception("事务 %s 回滚后回收新分配页失败，页面保持泄漏", txn.xid)
        finally:
            txn.allocated_pages.clear()

    def _release_locks(self, xid: int) -> None:
        """事务结束时释放它持有的全部锁（写者锁在这里被交出）。"""
        if self._locks is not None:
            self._locks.release_all(xid)

    def _prune_states(self) -> None:
        """回收事务结局表里的陈旧条目，避免长跑服务端无界增长。

        不变量：只有 ``xid < 最老活跃事务`` 的结局才可能被丢掉。原因有两条：
        1. 更新的事务的快照号更大，``_committed_before`` 对未知 xid 的结论
           是"已经结束且已提交"——对已提交事务正好正确；
        2. 已回滚事务的页写在 abort / 崩溃恢复时已经被物理撤销，不会留下
           带该 xmin 的可见记录，所以"当成已提交"也不会让回滚的数据复活。

        额外保留 ``STATE_RETAIN`` 条最近条目，为 ``state_of`` 的调用方
        （并发写检测、副本重放）留出回溯窗口。
        """
        if len(self._states) <= STATE_RETAIN * 2:
            return
        floor = self._next_xid
        if self._active:
            floor = min(self._active)
        floor = max(0, floor - STATE_RETAIN)
        for xid in [x for x in self._states if x < floor]:
            del self._states[xid]

    def abort(self, txn: Transaction) -> None:
        with self._lock:
            if txn.state is not TxnState.ACTIVE:
                return
            if txn.read_only and not txn.wrote:
                # 同理：没有页写要撤销，也不该往 WAL 追加 ABORT 再 flush。
                txn.state = TxnState.ABORTED
                self._states[txn.xid] = TxnState.ABORTED
                self._active.discard(txn.xid)
                self._active_starts.pop(txn.xid, None)
                self._txns.pop(txn.xid, None)
                if self._current is txn:
                    self._current = None
                self._release_locks(txn.xid)
                self._prune_states()
                self._active_cv.notify_all()
                return
            first_undo_error: Exception | None = None
            undo_failures = 0
            try:
                # 先撤销页级写入：它必须发生在 DDL 的 Catalog 对象 undo 之前，
                # 这样 CatalogStore 的 root 回滚看到的是旧根页号，不会误判。
                if self._bp is not None:
                    try:
                        self._bp.undo_xid(txn.xid)
                    except Exception as exc:  # pragma: no cover
                        first_undo_error = exc
                        undo_failures += 1
                        _log.exception(
                            "事务 %s 的页级 undo 失败，页可能停在半回滚状态",
                            txn.xid,
                        )
                # 行级逻辑 undo（并发 DML 的整事务回滚）：堆写不记物理
                # 原像，撤行只能靠这些闭包。它必须排在目录 undo **之前**：
                # 闭包按事务进行时的 schema 解码行（_read_rid → decode），
                # 目录 undo 一恢复旧 schema，同一条记录按旧列序解码就错位
                # （实测 DROP COLUMN 后再 ROLLBACK 报"字符串截断"）。
                while txn.row_undo_log:
                    undo = txn.row_undo_log.pop()
                    try:
                        undo()
                    except Exception as exc:  # pragma: no cover
                        if first_undo_error is None:
                            first_undo_error = exc
                        undo_failures += 1
                        _log.exception(
                            "事务 %s 的行 undo 回调抛错，行可能停在半回滚状态",
                            txn.xid,
                        )
                # DDL 修改的是内存里的 Catalog 对象；WAL 只能恢复页，不能替
                # 调用方恢复已变异的 Python 对象，所以这里再逆序执行内存 undo。
                # 即使前一个回调失败也继续跑完：尽量把能撤的撤掉，最后统一
                # 抛错，不能静默把半回滚状态留给下一次 COMMIT。
                while txn.undo_log:
                    undo = txn.undo_log.pop()
                    try:
                        undo()
                    except Exception as exc:  # pragma: no cover
                        if first_undo_error is None:
                            first_undo_error = exc
                        undo_failures += 1
                        _log.exception(
                            "事务 %s 的目录 undo 回调抛错，目录可能已偏离回滚前的状态",
                            txn.xid,
                        )
                txn.savepoints.clear()
                txn.row_undo_log.clear()
                txn.capture_row_undo = False
                txn.touched_tables.clear()
                txn.last_lsn = self._wal.abort(txn.xid)
                self._wal.flush()
                self._reclaim_allocated_pages(txn)
            except BaseException:
                # [Review-Fix] WAL 写失败（磁盘满 / IO 错误）时 abort 自己也会
                # 抛错。若就此退出，事务仍登记为 ACTIVE、写者锁仍被持有——
                # 单写者模型下这台库从此永久只能读（后续写事务一律 40001），
                # 比"页没撤销干净"的后果严重得多。所以无论如何都要收尾：
                # 状态落 ABORTED、簿记清干净、锁一定交回去。
                _log.exception(
                    "事务 %s 的 ABORT 记录写入失败，仍按已回滚收尾（页可能未完全撤销）",
                    txn.xid,
                )
                raise
            finally:
                txn.state = TxnState.ABORTED
                self._states[txn.xid] = TxnState.ABORTED
                self._active.discard(txn.xid)
                self._active_starts.pop(txn.xid, None)
                self._txns.pop(txn.xid, None)
                if self._current is txn:
                    self._current = None
                self._release_locks(txn.xid)
                self._prune_states()
                self._active_cv.notify_all()

            if first_undo_error is not None:
                raise TransactionError(
                    "事务 ABORT 的撤销回调失败",
                    detail=(
                        f"事务 {txn.xid} 有 {undo_failures} 个页/目录 undo 回调失败，"
                        f"首个错误：{first_undo_error}"
                    ),
                    hint=(
                        "事务已按 ABORTED 收尾并释放锁，但页/目录可能停在半回滚"
                        "状态；请检查数据文件，必要时用备份恢复后重启做恢复"
                    ),
                ) from first_undo_error

    def abort_all(self) -> int:
        """回滚所有仍处于 ACTIVE 的事务；返回回滚数量。

        数据库关闭/降级时必须先把它们 abort：否则 pgwire 事务可以继续持有
        写者锁、未提交页和延迟约束状态，在 close 之后才 COMMIT。
        """
        with self._lock:
            pending = [
                txn
                for txn in self._txns.values()
                if txn.state is TxnState.ACTIVE
            ]
        errors: list[Exception] = []
        for txn in pending:
            try:
                self.abort(txn)
            except Exception as exc:  # pragma: no cover
                # 一个事务的 undo 失败不能阻止其它事务回滚：关闭/降级时
                # 只要漏掉一个 ACTIVE，就会留下持有写锁的“幽灵事务”。
                errors.append(exc)
        if errors:
            raise TransactionError(
                "批量 ABORT 中有事务的撤销回调失败",
                detail=(
                    f"{len(errors)}/{len(pending)} 个事务未能干净回滚；"
                    f"首个错误：{errors[0]}"
                ),
                hint="这些事务已落 ABORTED 并释放锁，但页/目录可能不一致，需检查数据文件",
            ) from errors[0]
        return len(pending)

    # -- SAVEPOINT ---------------------------------------------------------

    def savepoint(self, txn: Transaction, name: str) -> TxnSavepoint:
        """记录当前页 undo / 对象 undo 的深度。"""
        with self._lock:
            txn.require_active()
            sp = TxnSavepoint(
                name=name,
                page_depth=(
                    self._bp.undo_depth(txn.xid) if self._bp is not None else 0
                ),
                undo_depth=len(txn.undo_log),
                row_undo_depth=len(txn.row_undo_log),
                deferred_fk_rows=frozenset(txn.deferred_fk_rows),
                deferred_ref_checks=frozenset(txn.deferred_ref_checks),
                constraint_modes=dict(txn.constraint_modes),
            )
            txn.savepoints.append(sp)
            return sp

    def _find_savepoint(self, txn: Transaction, name: str) -> int:
        # 同名保存点可以重复建立；最近建立的那个先被找到。
        for i in range(len(txn.savepoints) - 1, -1, -1):
            if txn.savepoints[i].name == name:
                return i
        raise TransactionError(
            f"保存点 {name} 不存在",
            hint="先执行 SAVEPOINT",
        )

    def rollback_to(self, txn: Transaction, name: str) -> int:
        """撤销到保存点，但保留该保存点和更早的保存点。

        任何一个 undo 回调失败都不能静默继续：那会把事务留在"只回滚了一半"
        的状态，随后 COMMIT 可能把不一致写进库。这里尽量把剩余回调跑完，
        然后抛 ``TransactionError`` 让调用方把事务标失败并要求 ROLLBACK。
        """
        with self._lock:
            txn.require_active()
            idx = self._find_savepoint(txn, name)
            target = txn.savepoints[idx]
            pages = 0
            if self._bp is not None:
                pages = self._bp.undo_to(txn.xid, target.page_depth)
            first_error: Exception | None = None
            # 行 undo 必须排在目录 undo 之前（理由同 abort()：闭包按当前
            # schema 解码行，目录一恢复旧 schema 就错位）。
            while len(txn.row_undo_log) > target.row_undo_depth:
                undo = txn.row_undo_log.pop()
                try:
                    undo()
                except Exception as exc:  # pragma: no cover
                    if first_error is None:
                        first_error = exc
                    _log.exception("事务 %s 的行级保存点 undo 失败", txn.xid)
            while len(txn.undo_log) > target.undo_depth:
                undo = txn.undo_log.pop()
                try:
                    undo()
                except Exception as exc:  # pragma: no cover
                    if first_error is None:
                        first_error = exc
                    _log.exception("事务 %s 的保存点目录 undo 失败", txn.xid)
            if first_error is not None:
                raise TransactionError(
                    "ROLLBACK TO SAVEPOINT 的撤销回调失败",
                    detail=(
                        f"事务 {txn.xid} 的行/目录 undo 只完成了一部分："
                        f"{first_error}"
                    ),
                    hint="执行 ROLLBACK 结束事务，不要继续 COMMIT；需要继续时重新 BEGIN",
                ) from first_error
            # 延迟约束队列和 SET CONSTRAINTS 覆盖也属于事务状态，必须回到
            # 保存点建立时的样子；仅回滚页/DDL 会让已撤销的检查或模式泄漏。
            txn.deferred_fk_rows = set(target.deferred_fk_rows)
            txn.deferred_ref_checks = set(target.deferred_ref_checks)
            txn.constraint_modes = dict(target.constraint_modes)
            # 保存点之后的保存点已经被这次回滚销毁。
            del txn.savepoints[idx + 1 :]
            return pages

    def release(self, txn: Transaction, name: str) -> None:
        """释放保存点；它和它之后建立的保存点一起失效。"""
        with self._lock:
            txn.require_active()
            idx = self._find_savepoint(txn, name)
            del txn.savepoints[idx:]
            if not txn.savepoints:
                # 没有保存点了，就不再需要逐条行 undo；事务级 abort 仍由
                # 可见性负责。这样之后的 DDL 也能回到物理页原像路径。
                txn.capture_row_undo = False
                txn.row_undo_log.clear()

    # -- 查询状态 -----------------------------------------------------------

    @property
    def current(self) -> Optional[Transaction]:
        return self._current

    @property
    def active_xids(self) -> list[int]:
        with self._lock:
            return sorted(self._active)

    def active_xids_for_checkpoint(self) -> list[int]:
        """checkpoint 在 BufferPool._lock 内取活跃集合的专用入口。

        不能在这里拿 ``self._lock``：提交路径是「TM 锁 → BufferPool 锁」
        （``_mark_committed`` 里 ``clear_undo``），而 checkpoint 的
        ``clean_barrier`` 已经持有 BufferPool 锁；再反过来要 TM 锁就是
        ABBA 死锁（实测 8 线程基准卡在 flush_page / active_xids 两处）。

        这里只读 ``_active``。调用方已持有 BufferPool 锁，任何事务即使刚
        BEGIN 也还不能写页；因此快照之后才加入 ``_active`` 的事务不会在
        checkpoint 记录之前留下脏页。GIL 下 ``list(set)`` 是原子的，读到
        BEGIN 前或后的集合都安全：多一个活跃事务只是让恢复更保守。
        """
        return list(self._active)

    @property
    def oldest_active_xid(self) -> int:
        """最老活跃事务的 xid；没有活跃事务时是下一个待分配 xid。

        这是回收侧的水位：``xid < 水位`` 的事务结局已经完全确定——它删除或
        改写掉的版本不会再被任何活跃快照看到，物理删掉是安全的。水位取
        "最老活跃事务"而不是"最老快照"，是因为快照号单调，最老活跃事务
        的快照不比任何人新，它看不见的版本别人也看不见。

        与 ``_prune_states`` 用的是同一个边界（那里把它叫 ``floor``）：结局表
        只允许丢掉 ``xid < 最老活跃事务`` 的条目，所以水位以下的 xid 即使
        在 ``_states`` 里查不到，也一定"已经结束且已提交或已回滚并被物理
        撤销"。
        """
        with self._lock:
            if self._active:
                return min(self._active)
            return self._next_xid

    @property
    def active_first_lsn(self) -> int | None:
        """最老的活跃事务 BEGIN LSN；没有活跃事务时返回 None。"""
        with self._lock:
            if not self._active_starts:
                return None
            return min(self._active_starts.values())

    def active_transactions(self) -> list[Transaction]:
        """当前活跃事务对象快照；在线 VACUUM 用它逐快照判断要保留哪些版本。"""
        with self._lock:
            return [
                self._txns[xid] for xid in sorted(self._active) if xid in self._txns
            ]

    def wait_until_no_others(
        self, xid: int | None = None, timeout: float = 5.0
    ) -> bool:
        """等其它活跃事务退出，最多 ``timeout`` 秒；返回是否等到了空窗口。

        ``xid`` 是调用方自己的事务（自动提交 VACUUM 还没有事务，传 None）。
        超时不再报错：VACUUM 会在 5s 后转在线保 RID 模式，让空闲事务继续存在。
        """
        with self._active_cv:
            deadline = time.monotonic() + timeout
            while self._active - ({xid} if xid is not None else set()):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._active_cv.wait(remaining)
            return True

    def state_of(self, xid: int) -> Optional[TxnState]:
        return self._states.get(xid)

    def note_replica_state(self, xid: int, state: TxnState) -> None:
        """副本重放 WAL 时更新事务可见性表，不参与本机提交。"""
        with self._lock:
            self._states[xid] = state
            if state is TxnState.ACTIVE:
                self._active.add(xid)
            else:
                self._active.discard(xid)
                self._active_starts.pop(xid, None)
            if xid + 1 > self._next_xid:
                self._next_xid = xid + 1

    def _committed_before(self, xid: int, txn: Transaction) -> bool:
        """该 xid 的修改在 txn 的快照里是否已经提交。"""
        if xid == 0:
            return True  # 未写入
        if xid == txn.xid:
            return True  # 自己插入的版本对自己可见
        if xid >= txn.snapshot_xid:
            return False  # 快照之后才开始的事务，一定不可见
        if xid in txn.active_at_start:
            return False  # 快照时还活着，当时未提交
        state = self._states.get(xid)
        if state is None:
            # 状态表里没有，说明它早于本次进程的所有事务，必然已结束。
            # 已回滚的事务的修改在恢复阶段被 undo 掉了，不会留在页里。
            return True
        return state is TxnState.COMMITTED

    def _committed_now(self, xid: int, txn: Transaction) -> bool:
        """[Review-Fix] 引用完整性用的可见性：只看"现在是否已提交"。

        普通快照读必须坚持 ``snapshot_xid`` 的可见性；但外键校验（PostgreSQL
        的 RI 触发器用的是 ``SnapshotDirty``）不能被快照冻住，否则：

        * 父行由并发事务提交后，本事务的快照看不见它 → 合法的子行插入被
          误判成 23503（实测复现）；
        * 删除父行时看不见并发事务刚提交的子行 → 提交后留下悬空引用。

        因此 RI 路径把"已提交"当作可见，未提交/已回滚仍不可见。
        """
        if xid == 0:
            return True
        if xid == txn.xid:
            return True
        state = self._states.get(xid)
        if state is None:
            # 早于本进程的事务：恢复阶段已把 loser 的修改 undo 掉，
            # 剩下的必然已提交。
            return xid < txn.snapshot_xid
        return state is TxnState.COMMITTED

    def is_visible(
        self,
        txn: Transaction,
        xmin: int,
        xmax: int,
        flags: int = 0,
        *,
        ri: bool = False,
    ) -> bool:
        from .record import FLAG_ABORTED

        if flags & FLAG_ABORTED:
            return False
        check = self._committed_now if ri else self._committed_before
        if not check(xmin, txn):
            return False
        if xmax == 0:
            return True
        if xmax == txn.xid:
            return False  # 自己删除的，自己看不见
        return not check(xmax, txn)

    # -- 恢复支持 -----------------------------------------------------------

    def register_recovered(
        self, committed: set[int], aborted: set[int], max_xid: int
    ) -> None:
        """恢复阶段结束后，把日志里的事务结局登记回内存状态表。"""
        with self._lock:
            for xid in committed:
                self._states[xid] = TxnState.COMMITTED
            for xid in aborted:
                self._states[xid] = TxnState.ABORTED
            self._active_starts.clear()
            if max_xid + 1 > self._next_xid:
                self._next_xid = max_xid + 1
            if self._next_xid >= self._xid_ceiling:
                self._xid_ceiling = self._next_xid + XID_RESERVE_BLOCK
                self._disk.meta.next_xid = self._xid_ceiling
                self._disk._persist_meta()


__all__ = ["Transaction", "TransactionManager", "TxnState", "XID_RESERVE_BLOCK"]
