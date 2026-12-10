"""崩溃恢复。

恢复遵循 ARIES 的三段式，但在日志语义上做了简化：

1. **analysis**：扫一遍日志，重建"谁提交了、谁还活着"。
2. **redo**：从 checkpoint 之后重放所有页修改。用 ``pageLSN >= rec.lsn`` 跳过
   已经落盘的页，所以重放是幂等的——同一批日志重放一次和三次结果相同。
3. **undo**：对没有 COMMIT 的事务，按 LSN 逆序把 before image 写回去。

为什么 undo 之后也要推进 ``pageLSN``
====================================

这一步容易被漏掉。如果不推进，下次启动的 redo 会把 after image 重新盖上来，
把刚撤销掉的数据又"复活"，于是回滚后的行在下一次崩溃恢复后重新出现。
把被 undo 的页的 pageLSN 提到该日志的 LSN，redo 就会正确地跳过它。

补偿记录（CLR）在这个实现里省略了：undo 应用的是 before image，重复应用结果
不变（幂等），所以即使崩溃发生在 undo 中途，下次启动再撤销一遍仍然收敛到
同一个状态。
"""

from __future__ import annotations

import threading
import logging
import struct
import time
from dataclasses import dataclass, field
from typing import Optional

from ..errors import StorageError
from .bufferpool import BufferPoolManager
from .commit_ledger import CommitLedger
from .history import HistoryWindow
from .page import OFF_PAGE_LSN, PAGE_SIZE
from .pager import DiskManager
from .txn import TransactionManager
from .wal import (
    LogType,
    WAL,
    decode_page_image,
    decode_page_update,
)


_log = logging.getLogger(__name__)


@dataclass
class RecoveryReport:
    scanned: int = 0
    redo_applied: int = 0
    undo_applied: int = 0
    #: 条件 undo 因为"页面已不是本记录的 after image"而**跳过**的次数。
    #: 这个分支以前是完全静默的：跳过之后 loser 的修改会留在页上，读者只能靠
    #: xmin/xmax 可见性把它挡掉，一旦同时有 VACUUM 收走了旧版本，整行就不可达
    #: （表现为"掉电后已提交的行消失"）。计数 + 日志是把那种现场变成证据的最小
    #: 代价；它不改变任何行为。
    undo_skipped: int = 0
    #: 被跳过的 (lsn, xid, page_id, offset)，最多留 16 条，够定位问题即可。
    undo_skipped_detail: list[tuple[int, int, int, int]] = field(default_factory=list)
    #: 逻辑回滚记录（old_len 哨兵）跳过的次数：那类记录按设计不做物理 undo。
    undo_logical: int = 0
    #: 恢复时为 loser 的**物理记录**打标记的条数（见 ``_mark_loser_records``）。
    loser_records_marked: int = 0
    losers: list[int] = field(default_factory=list)
    committed: list[int] = field(default_factory=list)
    #: 当前 WAL 窗口内每个已提交事务的 COMMIT 记录 LSN。
    commit_lsns: dict[int, int] = field(default_factory=dict)
    checkpoint_lsn: int = 0

    def summary(self) -> str:
        tail = ""
        if self.undo_skipped or self.undo_logical:
            tail = (
                f"；跳过 undo {self.undo_skipped} 段（页面已被改写）"
                f"、逻辑回滚 {self.undo_logical} 段"
            )
        return (
            f"扫描 {self.scanned} 条日志，redo {self.redo_applied} 段，"
            f"undo {self.undo_applied} 段；"
            f"未提交事务 {len(self.losers)} 个"
            + tail
        )


def _page_region_matches_new(page_buf: bytes, offset: int, new: bytes) -> bool:
    """比较页上的区域与 UPDATE 记录的 after image 是否一致。

    [Review-Fix] 比较时必须**双方同时剔除** pageLSN 字段（页内绝对偏移
    24..32）：

    * 整页重写（heap 的 ``_log_page_image``：``offset=0``、长度=整页）记下的
      before/after image 都携带**写页前**的 pageLSN，而页上此刻已是本记录的
      LSN，且 ``new`` 自己也带着那 8 个字节；
    * 部分映像恰好跨过页头时同理。

    原实现只剔页侧、不剔 ``new`` 侧，长度相差 8 字节，比较永远为假，于是条件
    undo 对整页镜像**一律跳过**（WIP 版本把 3007 个用例里的两个崩溃用例打红；
    也正是 ``KNOWN_BAD_SEEDS`` 里 seed 4/5 丢已提交行的形状）。

    只剔一侧会让长度不等，两边都剔才是等价于「忽略这 8 字节」。
    """
    end = offset + len(new)
    # 更新区间根本没碰到 pageLSN：直接按字节比。
    if end <= OFF_PAGE_LSN or offset >= OFF_PAGE_LSN + 8:
        return page_buf[offset:end] == new
    lo = max(0, OFF_PAGE_LSN - offset)  # new 里对应的跳过区间起点
    hi = min(len(new), OFF_PAGE_LSN + 8 - offset)
    return (
        page_buf[offset : offset + lo] == new[:lo]
        and page_buf[offset + hi : end] == new[hi:]
    )


def _decode_slot_header(bp, page_id: int, slot: int):
    """读一条堆记录的 (offset, xmin, xmax, flags)；空槽返回 None。"""
    page = bp.fetch_page(page_id)
    try:
        # 槽位目录从页头向上长（见 page.HeapPage._slot_entry_off）：
        # 每项 4 字节 = u16 记录偏移 + u16 长度；长度 0 表示 tombstone。
        base = 32 + 4 * slot
        if base + 4 > PAGE_SIZE:
            return None
        buf = bytes(page.buf)
        offset = int.from_bytes(buf[base : base + 2], "little")
        length = int.from_bytes(buf[base + 2 : base + 4], "little")
        if length == 0 or offset <= 0 or offset + length > PAGE_SIZE:
            return None
        # 布局见 record.py：xmin@0(u64) xmax@8(u64) prev_page@16(u32)
        # prev_slot@20(u16) flags@22(u8)
        xmin = int.from_bytes(buf[offset : offset + 8], "little")
        xmax = int.from_bytes(buf[offset + 8 : offset + 16], "little")
        flags = buf[offset + 22]
        return offset, xmin, xmax, flags
    finally:
        bp.unpin(page_id)


class RecoveryManager:
    def __init__(
        self,
        disk: DiskManager,
        wal: WAL,
        buffer_pool: BufferPoolManager,
        txn_mgr: TransactionManager,
        history: Optional[HistoryWindow] = None,
        commit_ledger: Optional[CommitLedger] = None,
    ) -> None:
        self._disk = disk
        self._wal = wal
        self._bp = buffer_pool
        self._txns = txn_mgr
        self._history = history
        self._commit_ledger = commit_ledger
        #: 并发 DML 下多个线程可能同时触发 `_maybe_checkpoint`。账本重写、
        #: checkpoint_lsn 推进、WAL 裁剪必须是一个串行序列；否则后一个
        #: checkpoint 可能拿旧快照覆盖前一个账本，再把 WAL 裁掉。
        self._checkpoint_lock = threading.Lock()

    # ------------------------------------------------------------------
    # 恢复
    # ------------------------------------------------------------------

    def recover(self) -> RecoveryReport:
        records = self._wal.read_all()
        report = RecoveryReport(scanned=len(records))
        if not records:
            return report

        # ---- analysis -------------------------------------------------
        start_lsn = self._disk.meta.checkpoint_lsn
        report.checkpoint_lsn = start_lsn
        states: dict[int, str] = {}
        max_xid = 0
        for rec in records:
            max_xid = max(max_xid, rec.xid)
            if rec.rtype == LogType.BEGIN:
                states[rec.xid] = "active"
            elif rec.rtype == LogType.COMMIT:
                states[rec.xid] = "committed"
                # 不能只收 ``lsn > checkpoint_lsn`` 的提交：崩溃可能发生在
                # “元数据已推进 checkpoint、WAL 还没来得及裁剪”之间。那些
                # 早于 checkpoint 的 COMMIT 记录如果被跳过，而持久账本又
                # 恰好还没写入，提交历史就永久丢失。这里全收，checkpoint
                # 收尾时再按账本保留策略裁剪。
                report.commit_lsns[rec.xid] = rec.lsn
            elif rec.rtype == LogType.ABORT:
                states[rec.xid] = "aborted"

        losers = {xid for xid, st in states.items() if st == "active"}
        committed = {xid for xid, st in states.items() if st == "committed"}
        aborted = {xid for xid, st in states.items() if st == "aborted"}
        report.losers = sorted(losers)
        report.committed = sorted(committed)

        # ---- redo -----------------------------------------------------
        for rec in records:
            if rec.rtype not in (LogType.UPDATE, LogType.PAGE_IMAGE):
                continue
            if rec.lsn <= start_lsn:
                continue
            if rec.rtype == LogType.PAGE_IMAGE:
                page_id, image = decode_page_image(rec.payload)
                self._disk.ensure_page(page_id)
                page = self._bp.fetch_page(page_id)
                try:
                    if page.page_lsn < rec.lsn:
                        page.buf[:] = image
                        page.page_lsn = rec.lsn
                        self._bp.mark_dirty(page)
                        report.redo_applied += 1
                finally:
                    self._bp.unpin(page_id)
                continue
            page_id, offset, _old, new = decode_page_update(rec.payload)
            self._disk.ensure_page(page_id)
            page = self._bp.fetch_page(page_id)
            try:
                if page.page_lsn < rec.lsn:
                    page.buf[offset : offset + len(new)] = new
                    page.page_lsn = rec.lsn
                    self._bp.mark_dirty(page)
                    report.redo_applied += 1
            finally:
                self._bp.unpin(page_id)
        if report.redo_applied:
            self._bp.flush_all()

        # ---- undo -----------------------------------------------------
        if losers:
            for rec in reversed(records):
                if rec.xid not in losers:
                    continue
                if rec.rtype != LogType.UPDATE:
                    continue
                page_id, offset, old, new = decode_page_update(rec.payload)
                if not old:
                    # 逻辑回滚记录（old_len 哨兵）：DML 的堆页/B+ 树页不参与
                    # 物理 undo，死行靠 xmin/xmax 可见性与 VACUUM 回收。
                    report.undo_logical += 1
                    continue
                page = self._bp.fetch_page(page_id)
                try:
                    # [Review-Fix] 条件 undo：只有页面上仍是本记录的 after
                    # image 时才回滚。若同一字节区间已被更高 LSN 的已提交
                    # 事务改写，说明 loser 的修改早就被别人覆盖了；这时写回
                    # before image 会把已提交的数据抹掉（实测：两个事务先后
                    # 更新同一行，loser 的 undo 把赢家的 newest 指针改回去，
                    # 已提交的更新直接消失）。
                    #
                    # [Review-Fix] 比较必须剔除 pageLSN 字段（页内偏移 24..32）：
                    # 镜像捕获时它还是旧值，而页上此刻已是本记录的 LSN。整页
                    # 镜像（offset=0、长度=整页）必然在这个字段上不相等，条件
                    # undo 于是把整页镜像**永远**跳过——VACUUM 重排过页的显式
                    # 事务在提交前掉电时，页上的物理改写回不去('v2' 的旧版本
                    # 已随重排被收走），已提交的行随版本链一起消失
                    # （tests/stress/test_power_cut_fuzz.py 的 seed 4/5）。
                    if not _page_region_matches_new(bytes(page.buf), offset, new):
                        # 跳过是**安全**的（这条修改已经被人覆盖），但它意味着
                        # "loser 的这处改动没有被撤销"，需要留证据：以前这里
                        # 完全静默，出问题时只能靠人肉反推版本链。
                        report.undo_skipped += 1
                        if len(report.undo_skipped_detail) < 16:
                            report.undo_skipped_detail.append(
                                (rec.lsn, rec.xid, page_id, offset)
                            )
                        _log.warning(
                            "条件 undo 跳过：lsn=%s xid=%s page=%s offset=%s "
                            "的 after image 已不在页上（被更高 LSN 的写覆盖）",
                            rec.lsn,
                            rec.xid,
                            page_id,
                            offset,
                        )
                        continue
                    page.buf[offset : offset + len(old)] = old
                    # 关键：推进 pageLSN，防止下次 redo 把撤销结果覆盖回去
                    page.page_lsn = rec.lsn
                    self._bp.mark_dirty(page)
                    report.undo_applied += 1
                finally:
                    self._bp.unpin(page_id)
            self._bp.flush_all()

        # ---- loser 的物理标记 ------------------------------------------
        #
        # [Review-Fix] 上面那两条撤销路径都可能**不彻底**：逻辑回滚记录按设计
        # 不做物理 undo；条件 undo 也会因为"页面已被改写"而跳过。两种情况都会
        # 把 loser 的记录留在页上，而它的不可见性完全依赖内存里的 ``_states``。
        #
        # ``_prune_states`` 声称"已回滚事务的页写已被物理撤销，所以把未知 xid
        # 当成已提交也不会复活回滚数据"——这个前提在刚才那两种情况下**不成立**。
        # 实测：一次崩溃留下的 loser INSERT，在后续 2200 个提交把状态表剪枝之后
        # **复活**（``SELECT`` 又能查到它）。
        #
        # 修法是把"结局"写进**记录本身**：插入标记 ``FLAG_ABORTED``，删除清掉
        # ``xmax``。这样可见性不再依赖可被回收的内存状态，剪枝就安全了。
        if losers:
            report.loser_records_marked = self._mark_loser_records(set(losers))
            if report.loser_records_marked:
                self._bp.flush_all()

        # ---- 收尾 -----------------------------------------------------
        self._txns.register_recovered(
            committed=committed, aborted=aborted | losers, max_xid=max_xid
        )
        if losers:
            for xid in losers:
                self._wal.abort(xid)
            self._wal.flush()

        self.checkpoint()
        return report

    def _mark_loser_records(self, losers: set[int]) -> int:
        """把 loser 的物理改动标成"已中止"，让可见性不再依赖状态表。

        两类改动都要处理：

        * ``xmin`` 属于 loser → 这条记录是它**插入**的 → 打 ``FLAG_ABORTED``；
        * ``xmax`` 属于 loser → 这条记录是它**删除/更新掉**的旧版本 → 清掉
          ``xmax``，让旧版本重新可见。

        改动会写进 WAL（``log_page_update``）再落盘，所以下次启动看到的是它，
        而不是"未标记但状态未知"的中间态。
        """
        from .page import PageType

        marked = 0
        for page_id in range(self._disk.num_pages):
            page = self._bp.fetch_page(page_id)
            try:
                if page.page_type != PageType.HEAP:
                    continue
                nslots = int.from_bytes(bytes(page.buf)[2:4], "little")
            finally:
                self._bp.unpin(page_id)
            if not nslots:
                continue
            for slot in range(nslots):
                record = _decode_slot_header(self._bp, page_id, slot)
                if record is None:
                    continue
                offset, xmin, xmax, flags = record
                if xmin in losers and not flags & 0x04:
                    if self._patch_slot(page_id, slot, flags=flags | 0x04):
                        marked += 1
                if xmax in losers:
                    if self._patch_slot(page_id, slot, clear_xmax=True):
                        marked += 1
        return marked

    def _patch_slot(
        self,
        page_id: int,
        slot: int,
        *,
        flags: Optional[int] = None,
        clear_xmax: bool = False,
    ) -> bool:
        """改一条记录头里的 flags / xmax，并写一条 WAL 记录。"""
        page = self._bp.fetch_page(page_id)
        try:
            # 槽位目录从页头向上长：u16 记录偏移 + u16 长度。
            base = 32 + 4 * slot
            offset = int.from_bytes(bytes(page.buf)[base : base + 2], "little")
            length = int.from_bytes(bytes(page.buf)[base + 2 : base + 4], "little")
            if length == 0 or offset <= 0 or offset + length > PAGE_SIZE:
                return False
            patches: list[tuple[int, bytes, bytes]] = []
            if clear_xmax:
                old = bytes(page.buf[offset + 8 : offset + 16])
                if old != bytes(8):
                    patches.append((offset + 8, old, bytes(8)))
            if flags is not None:
                old = bytes(page.buf[offset + 22 : offset + 23])
                new = bytes([flags & 0xFF])
                if old != new:
                    patches.append((offset + 22, old, new))
            if not patches:
                return False
            with page.latch:
                for at, old, new in patches:
                    self._wal.log_page_update(0, page_id, at, old, new)
                    page.buf[at : at + len(new)] = new
                self._bp.mark_dirty(page)
            return True
        finally:
            self._bp.unpin(page_id)

    # ------------------------------------------------------------------
    # checkpoint
    # ------------------------------------------------------------------

    def checkpoint(self) -> int:
        """串行执行一次 checkpoint；并发触发时排队。"""
        with self._checkpoint_lock:
            return self._checkpoint_locked()

    def _checkpoint_locked(self) -> int:
        """把所有脏页落盘，然后写一条 checkpoint 日志并记录到元数据页。

        并发 DML 不拿 ``Database._write_lock``，所以 flush 与 checkpoint 之间
        仍可能有写者标脏。这里用 ``clean_barrier`` 把 CHECKPOINT 记录追加放在
        “脏页集合为空且 ``_lock`` 在手”的临界区内，消除“记录早于 checkpoint、
        页却没落盘”的漏页窗口。
        """
        with self._bp.clean_barrier():
            # 这里已经持有 BufferPool._lock，不能再拿 TransactionManager 锁：
            # 提交路径是 TM 锁 → BP 锁（_mark_committed 的 clear_undo），
            # 反过来取就是 ABBA 死锁。active_xids_for_checkpoint 只读集合，
            # 且此时新事务即使 BEGIN 也写不了页，不会在 checkpoint 前留脏页。
            lsn = self._wal.checkpoint(self._txns.active_xids_for_checkpoint())
        self._wal.flush()

        # 账本必须先于元数据页里的 checkpoint_lsn 落盘。若账本写入失败，
        # checkpoint_lsn 保持旧值，WAL 不裁剪，恢复仍能从 WAL 重建全部提交；
        # 反过来先推进 checkpoint_lsn 再写账本，崩溃就可能同时失去两条路径。
        retained: Optional[list[tuple[int, int, int]]] = None
        if self._commit_ledger is not None:
            entries = self._durable_commit_entries(lsn)
            retained = self._commit_ledger.write(entries)

        self._disk.meta.checkpoint_lsn = lsn
        self._disk._persist_meta()
        self._disk.sync()
        if self._history is not None:
            # checkpoint 只登记固化点，不限制历史读；结构下界由 VACUUM/DDL
            # 自己持久化，账本下界随后跟着最老保留提交走。
            self._history.observe_checkpoint(lsn)
        # 分段 WAL 可以在 checkpoint 后回收旧段。安全下界是活跃事务的
        # BEGIN LSN：这些事务崩溃后仍需要 before image 做 undo。没有活跃
        # 事务时，checkpoint 之前的所有记录都可以回收。
        active_start = self._txns.active_first_lsn
        safe_lsn = lsn if active_start is None else min(active_start, lsn)
        truncate = getattr(self._wal, "truncate_before", None)
        if truncate is not None:
            truncate(safe_lsn)
        if retained is not None:
            # 持久账本已经覆盖 checkpoint 之前的提交；内存账本对齐磁盘账本，
            # 不再按 checkpoint LSN 一刀切。历史读的账本下界也跟着最老
            # 保留提交走：保留窗口裁短时抬高，首次写入旧提交时降低。
            self._txns.replace_commit_log(retained)
            if self._history is not None and retained:
                self._history.observe_ledger(retained[0][1])
        else:
            prune = getattr(self._txns, "prune_commit_log_before", None)
            if prune is not None:
                # 没有持久账本时保持旧语义：以 checkpoint LSN 为界。
                prune(lsn)
                if self._history is not None:
                    self._history.observe_ledger(lsn)
        return lsn

    def _durable_commit_entries(
        self, checkpoint_lsn: int
    ) -> list[tuple[int, int, int]]:
        """收集 checkpoint 记录之前已经落盘的 COMMIT 条目。

        不能只读 ``TransactionManager.commit_log()``：一个提交可能已经把
        COMMIT 记录追加到 WAL、但还卡在 ``_mark_committed`` 的 BP 锁上，
        此时内存账本还没有它。checkpoint 已经把 WAL flush 到 ``lsn``，所以
        直接扫当前 WAL 里的 COMMIT 记录是唯一没有竞态的取证方式。WAL 窗口
        通常只有几 MB，且 checkpoint 本身就是维护动作，这个扫描可以接受。

        返回值带提交时刻（微秒）；仅存在于 WAL、内存账本还没登记的提交取
        当前时间——它确实就是刚刚提交的，误差在 checkpoint 的执行窗口内。
        """
        entries: dict[int, tuple[int, int]] = {}
        for xid, lsn, stamp in self._txns.commit_log_with_time():
            entries[xid] = (lsn, stamp)
        now_stamp = time.time_ns() // 1000
        for rec in self._wal.read_all():
            if rec.rtype != LogType.COMMIT or rec.lsn > checkpoint_lsn:
                continue
            # COMMIT 记录里带着提交时写下的时刻；没有（旧记录）才回退到当前
            # 时间。回退值只用于“刚刚提交、内存账本还没登记”的极窄窗口。
            recorded = 0
            if len(rec.payload) >= 8:
                recorded = int(struct.unpack_from("<Q", rec.payload, 0)[0])
            previous = entries.get(rec.xid)
            if previous is None:
                entries[rec.xid] = (rec.lsn, recorded or now_stamp)
            elif rec.lsn > previous[0]:
                entries[rec.xid] = (rec.lsn, previous[1] or recorded or now_stamp)
        return [
            (xid, lsn, stamp)
            for xid, (lsn, stamp) in sorted(
                entries.items(), key=lambda item: (item[1][0], item[0])
            )
        ]


__all__ = ["RecoveryManager", "RecoveryReport"]
