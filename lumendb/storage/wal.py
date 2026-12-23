"""预写日志（Write-Ahead Log）。

WAL 是 LumenDB 能够"崩溃后仍然正确"的唯一理由。核心规则只有一条：

    任何脏页落盘之前，覆盖该页修改的日志必须已经落盘。

日志记录是**物理页日志**：记录某个页某个偏移的旧值和新值。选择物理日志
而不是逻辑日志，是为了让 redo 天然幂等——同一批日志重放两次的结果与一次
完全相同，恢复逻辑因此可以被直接断言，而不需要"相信"它。
"""

from __future__ import annotations

import os
import struct
import threading
import zlib
from contextlib import contextmanager
from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path
from typing import Iterator

from ..errors import StorageError
from ..faults import check as _fault_check
from ..faults import torn_after as _fault_torn
from .page import PAGE_SIZE


class WALCorruptionError(StorageError):
    """完整记录的校验和/结构损坏；不能当成"崩溃残尾"静默丢弃。"""


# u64 lsn + u32 xid + u8 type + u32 payload_len = 17 字节
_HEADER = struct.Struct("<QIBI")
HEADER_SIZE = _HEADER.size

# 旧日志记录没有校验和；新记录用 rtype 的最高位表示"尾部带 4 字节 CRC"。
# 这样旧 WAL 仍能按原长度读取，新 WAL 又能拒绝介质位翻转。
_CRC_FLAG = 0x80
_CRC = struct.Struct("<I")
CRC_SIZE = _CRC.size


class LogType(IntEnum):
    BEGIN = 1
    COMMIT = 2
    ABORT = 3
    UPDATE = 4  # 页内物理更新（带 before/after image）
    CLR = 5  # 补偿记录，undo 时用来阻止二次回滚
    CHECKPOINT = 6
    PAGE_IMAGE = 7  # 新页的完整镜像，用于让物理副本重建页分配后的初始状态


@dataclass(frozen=True)
class LogRecord:
    lsn: int
    xid: int
    rtype: int
    payload: bytes
    #: 新记录默认带 CRC；从旧 WAL 解出的记录保留 False，以便重算长度/重编码。
    has_crc: bool = True

    @property
    def is_update_like(self) -> bool:
        return self.rtype in (LogType.UPDATE, LogType.CLR, LogType.PAGE_IMAGE)

    def encode(self) -> bytes:
        type_field = int(self.rtype) | (_CRC_FLAG if self.has_crc else 0)
        body = _HEADER.pack(self.lsn, self.xid, type_field, len(self.payload)) + self.payload
        if not self.has_crc:
            return body
        return body + _CRC.pack(zlib.crc32(body) & 0xFFFFFFFF)

    @classmethod
    def decode(cls, buf: bytes, pos: int) -> tuple["LogRecord", int]:
        if pos + HEADER_SIZE > len(buf):
            raise StorageError("WAL 记录头被截断")
        lsn, xid, type_field, plen = _HEADER.unpack_from(buf, pos)
        pos += HEADER_SIZE
        has_crc = bool(type_field & _CRC_FLAG)
        rtype = type_field & ~_CRC_FLAG
        if pos + plen > len(buf):
            raise StorageError(
                "WAL 记录体被截断",
                detail=f"lsn={lsn} payload_len={plen}",
            )
        payload = bytes(buf[pos : pos + plen])
        end = pos + plen
        if has_crc:
            if end + CRC_SIZE > len(buf):
                raise StorageError(
                    "WAL 记录 CRC 被截断",
                    detail=f"lsn={lsn} payload_len={plen}",
                )
            expected = _CRC.unpack_from(buf, end)[0]
            actual = zlib.crc32(bytes(buf[pos - HEADER_SIZE : end])) & 0xFFFFFFFF
            if expected != actual:
                raise WALCorruptionError(
                    "WAL 记录 CRC 校验失败",
                    detail=f"lsn={lsn} expect=0x{expected:08x} actual=0x{actual:08x}",
                )
            end += CRC_SIZE
        return cls(lsn, xid, rtype, payload, has_crc=has_crc), end


# ---------------------------------------------------------------------------
# 页更新的 payload 编解码
# ---------------------------------------------------------------------------

_PAGE_UPDATE_HEAD = struct.Struct("<IHH")  # page_id, offset, old_len

#: old_len 哨兵：该 UPDATE 没有 before image（逻辑回滚页），恢复时不做 undo。
#: 真实的 old_len 不可能等于 65535（页最多 4096 字节）。
_NO_UNDO = 0xFFFF


def encode_page_update(
    page_id: int, offset: int, old: bytes, new: bytes, *, no_undo: bool = False
) -> bytes:
    """``u32 page_id | u16 offset | u16 old_len | old | u16 new_len | new``

    ``no_undo=True`` 时 old_len 写哨兵、old 字节整段省略：并发 DML 的堆页/
    B+ 树页回滚走逻辑路径（可见性 + VACUUM），不需要物理原像。
    """
    if no_undo:
        if not new:
            raise StorageError("页更新日志的 after image 不能为空")
        return (
            _PAGE_UPDATE_HEAD.pack(page_id, offset, _NO_UNDO)
            + struct.pack("<H", len(new))
            + new
        )
    return (
        _PAGE_UPDATE_HEAD.pack(page_id, offset, len(old))
        + old
        + struct.pack("<H", len(new))
        + new
    )


def decode_page_update(payload: bytes) -> tuple[int, int, bytes, bytes]:
    if len(payload) < _PAGE_UPDATE_HEAD.size:
        raise StorageError("页更新日志头被截断")
    page_id, offset, old_len = _PAGE_UPDATE_HEAD.unpack_from(payload, 0)
    pos = _PAGE_UPDATE_HEAD.size
    if old_len == _NO_UNDO:
        old = b""
    else:
        if pos + old_len + 2 > len(payload):
            raise StorageError("页更新日志的 before image 被截断")
        old = payload[pos : pos + old_len]
        pos += old_len
    new_len = struct.unpack_from("<H", payload, pos)[0]
    pos += 2
    if pos + new_len > len(payload):
        raise StorageError("页更新日志的 after image 被截断")
    new = payload[pos : pos + new_len]
    return page_id, offset, bytes(old), bytes(new)


_PAGE_IMAGE_HEAD = struct.Struct("<I")  # page_id


def encode_page_image(page_id: int, image: bytes) -> bytes:
    """``u32 page_id | 完整页字节``"""
    if len(image) != PAGE_SIZE:
        raise StorageError("页镜像长度不是 PAGE_SIZE")
    return _PAGE_IMAGE_HEAD.pack(page_id) + bytes(image)


def decode_page_image(payload: bytes) -> tuple[int, bytes]:
    if len(payload) < _PAGE_IMAGE_HEAD.size:
        raise StorageError("页镜像日志头被截断")
    page_id = _PAGE_IMAGE_HEAD.unpack_from(payload, 0)[0]
    image = payload[_PAGE_IMAGE_HEAD.size :]
    if len(image) != PAGE_SIZE:
        raise StorageError(
            "页镜像长度不匹配",
            detail=f"page_id={page_id} len={len(image)}",
        )
    return page_id, bytes(image)


def encode_checkpoint(active_xids: list[int]) -> bytes:
    return struct.pack("<I", len(active_xids)) + b"".join(
        struct.pack("<I", x) for x in active_xids
    )


def decode_checkpoint(payload: bytes) -> list[int]:
    if len(payload) < 4:
        raise StorageError("checkpoint 日志被截断")
    n = struct.unpack_from("<I", payload, 0)[0]
    return [struct.unpack_from("<I", payload, 4 + 4 * i)[0] for i in range(n)]


# ---------------------------------------------------------------------------
# WAL 写入器 / 读取器
# ---------------------------------------------------------------------------


class WAL:
    """追加写日志。

    LSN 定义为"记录在日志文件中的字节偏移 + 1"。用偏移而不是抽象序号，
    好处是 ``flush(lsn)`` 可以直接退化成"文件长度是否已经覆盖 lsn"，
    不需要维护第二套映射表。0 保留表示"无日志"。
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        existed = self.path.exists()
        self._fh = open(self.path, "ab")
        self._size = os.path.getsize(self.path) if existed else 0
        self._pending = bytearray()
        self._next_lsn = self._size + 1
        self._last_lsn = 0
        # 多个提交线程可能同时追加；文件写入与 pending 必须成组保护。
        self._lock = threading.RLock()
        #: 逻辑原子组深度：组内的多条 UPDATE 必须一起对 flush 可见。
        #: 组内串行化其他线程的 append（不持 _flush_lock，也不让 flush 等待组，
        #: 否则会与 bufferpool._lock 构成 ABBA）；LSN 顺序始终与 _pending 一致。
        self._group_depth = 0
        self._group_owner: int | None = None
        self._group_cond = threading.Condition(self._lock)
        self._group_batch: bytearray | list[tuple[int, bytes]] | None = None
        if self._size:
            valid_end = 0
            last_record = None
            try:
                for record in self.iter_records(1):
                    self._last_lsn = record.lsn
                    last_record = record
            except BaseException:
                self._fh.close()
                raise

            if last_record is not None:
                # LSN 是字节偏移 + 1；旧记录 has_crc=False 时 encode() 仍是原长度。
                # 只需要重编码最后一条来算有效末尾，避免启动时复制整段历史 payload。
                valid_end = last_record.lsn - 1 + len(last_record.encode())
            if valid_end < self._size:
                # 崩溃可能留下半条记录。如果只把 _next_lsn 指到“文件末尾+1”，
                # 新记录会写在残尾之后，下一次恢复会在残尾处停下，静默丢掉
                # 崩溃后写入的所有记录。这里把残尾截掉，保证追加区连续。
                self._fh.close()
                with open(self.path, "r+b") as fh:
                    fh.truncate(valid_end)
                self._fh = open(self.path, "ab")
                self._size = valid_end
                self._next_lsn = valid_end + 1

    @contextmanager
    def atomic_group(self):
        """一次逻辑页修改的多条日志不可被 flush 拆开。

        叶子插入会拆成记录区与槽位目录等多条 UPDATE；若 flush 正好切在
        中间，恢复只重放半页（nkeys 已 +1、槽位还是 0），B+ 树结构损坏。
        """
        with self._lock:
            while self._group_depth:
                self._group_cond.wait()
            self._group_owner = threading.get_ident()
            self._group_depth += 1
            if self._group_depth == 1:
                self._group_batch = (
                    bytearray() if isinstance(self._pending, bytearray) else []
                )
        try:
            yield
        finally:
            with self._lock:
                self._group_depth -= 1
                if self._group_depth == 0:
                    batch = self._group_batch
                    self._group_batch = None
                    if batch:
                        self._pending.extend(batch)
                    self._group_owner = None
                    self._group_cond.notify_all()

    # -- 属性 ---------------------------------------------------------------

    @property
    def last_lsn(self) -> int:
        """最后一条记录自身的 LSN（不是下一条的字节偏移）。"""
        with self._lock:
            return self._last_lsn

    @property
    def next_lsn(self) -> int:
        with self._lock:
            return self._next_lsn

    @property
    def pending_bytes(self) -> int:
        """还没 fsync 的记录字节数（异步提交用它做内存背压）。"""
        with self._lock:
            return len(self._pending)

    @property
    def durable_lsn(self) -> int:
        """已经落盘的最后一条记录的 lsn（0 表示日志为空）。"""
        with self._lock:
            return self._size if self._size else 0

    # -- 追加 ---------------------------------------------------------------

    def append(self, xid: int, rtype: int, payload: bytes = b"") -> int:
        _fault_check("wal.append")
        with self._lock:
            while self._group_depth and self._group_owner != threading.get_ident():
                self._group_cond.wait()
            lsn = self._next_lsn
            rec = LogRecord(lsn, xid, int(rtype), payload)
            data = rec.encode()
            target = self._group_batch if self._group_batch is not None else self._pending
            target += data
            self._next_lsn += len(data)
            self._last_lsn = lsn
            return lsn

    def begin(self, xid: int) -> int:
        return self.append(xid, LogType.BEGIN)

    def commit(self, xid: int, *, commit_time_us: int = 0) -> int:
        """写 COMMIT 记录；``commit_time_us`` 非零时随记录带到副本。

        时间戳放在 COMMIT 的 payload 里，而不是副本自己再记一次：副本按主库的
        提交顺序重放，只有拿到**主库的提交时刻**，``AS OF ... '<时间>'`` 在副本
        上才能和主库读到同一个历史点。旧记录没有 payload，按“时间未知”处理。
        """
        payload = struct.pack("<Q", int(commit_time_us)) if commit_time_us else b""
        return self.append(xid, LogType.COMMIT, payload)

    def abort(self, xid: int) -> int:
        return self.append(xid, LogType.ABORT)

    def log_page_update(
        self,
        xid: int,
        page_id: int,
        offset: int,
        old: bytes,
        new: bytes,
        *,
        clr: bool = False,
        no_undo: bool = False,
    ) -> int:
        # CLR 自身永远带原像（恢复时靠它推进 pageLSN 的语义），不能标哨兵。
        payload = encode_page_update(
            page_id, offset, old, new, no_undo=no_undo and not clr
        )
        return self.append(xid, LogType.CLR if clr else LogType.UPDATE, payload)

    def log_page_image(self, xid: int, page_id: int, image: bytes) -> int:
        return self.append(xid, LogType.PAGE_IMAGE, encode_page_image(page_id, image))

    def checkpoint(self, active_xids: list[int]) -> int:
        return self.append(0, LogType.CHECKPOINT, encode_checkpoint(active_xids))

    # -- 持久化 -------------------------------------------------------------

    def flush(self) -> int:
        """把内存中的日志写入文件并 fsync，返回已持久化的最后 lsn。

        这是"WAL 规则"的执行点：Buffer Pool 在写任何脏页之前必须调用它。
        多个调用者可以安全并发；只有真正有 pending 的调用会做一次 ``fsync``，
        这使后到的提交可以搭上前一次刷盘的顺风车。

        失败时不能清掉 pending：fsync 报错意味着持久性未知，调用方会中止
        事务；如果这里把 pending 丢了，之后即使磁盘恢复也无法再把它写出去。
        同时把文件截回上一个已持久化的边界，避免重试时把半条/重复记录留在
        日志里。
        """
        with self._lock:
            # 组进行中直接跳过：既不等待组（会与 bufferpool._lock 构成 ABBA），
            # 也不把半组日志落盘；组退出时整批进入 _pending。
            if self._group_depth:
                return self._size
            if self._pending:
                pending = bytes(self._pending)
                self._pending.clear()
                try:
                    self._fh.write(pending)
                    self._fh.flush()
                    _fault_check("wal.fsync")
                    os.fsync(self._fh.fileno())
                except BaseException:
                    self._pending[0:0] = pending
                    try:
                        self._fh.seek(self._size)
                        self._fh.truncate()
                    except OSError:
                        # 截断也失败时保留 pending 仍是正确方向：下次 flush
                        # 会重新写，恢复端对重复 LSN 的 redo 是幂等的。
                        pass
                    raise
                self._size = self._next_lsn - 1
            else:
                # 即使没有新日志，也可能需要把之前的写刷下去
                self._fh.flush()
            return self._size

    def flush_upto(self, lsn: int) -> None:
        """确保所有 lsn <= 目标值的记录都已落盘。"""
        if lsn <= 0:
            return
        with self._lock:
            if lsn <= self._size:
                return
            self.flush()

    # -- 读取 ---------------------------------------------------------------

    def iter_records(self, start_lsn: int = 1) -> Iterator[LogRecord]:
        """从 start_lsn 开始顺序读取日志。会先把 pending 刷盘，保证视图一致。"""
        with self._lock:
            self.flush()
            with open(self.path, "rb") as fh:
                buf = fh.read()
        pos = 0
        while pos + HEADER_SIZE <= len(buf):
            try:
                rec, pos = LogRecord.decode(buf, pos)
            except WALCorruptionError:
                # 完整记录校验失败 = 介质/内容损坏，不能当成崩溃残尾吞掉；
                # 否则恢复会静默丢掉损坏点之后所有已提交记录。
                raise
            except StorageError:
                # 日志尾巴被截断（崩溃时正在写），丢弃残尾
                break
            if rec.lsn < start_lsn:
                continue
            yield rec

    def read_all(self) -> list[LogRecord]:
        return list(self.iter_records(1))

    def close(self) -> None:
        with self._lock:
            self.flush()
            if not self._fh.closed:
                self._fh.close()

    def __enter__(self) -> "WAL":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def __repr__(self) -> str:  # pragma: no cover
        return f"<WAL {self.path} next_lsn={self._next_lsn}>"


__all__ = [
    "WAL",
    "LogRecord",
    "LogType",
    "WALCorruptionError",
    "HEADER_SIZE",
    "CRC_SIZE",
    "encode_page_update",
    "decode_page_update",
    "encode_checkpoint",
    "decode_checkpoint",
]
