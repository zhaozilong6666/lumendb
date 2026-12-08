"""跨 checkpoint 的持久提交账本。

``SHOW COMMIT LOG`` 与 ``AS OF SYSTEM TIME`` 都需要 ``xid -> COMMIT LSN``。
WAL 在 checkpoint 后会裁掉旧段，只靠恢复扫描会丢掉 checkpoint 之前的提交；
本对象把账本单独落成一个文件，让这两条读路径不依赖 WAL 的保留窗口。

文件是定长二进制格式（页大小无关）：头部记录魔数、版本与条目数，正文按
LSN 升序排列 ``xid, commit_lsn``（v2 起再加一个微秒级提交时间戳，供
``AS OF SYSTEM TIME '<时间>'`` 把墙钟时间解析成提交点）。v1 账本仍可读取，
缺失的时间戳按 0 处理，表示“该条不知道提交时刻”。每次 checkpoint 在推进元数据页里的
``checkpoint_lsn`` **之前**原子重写该文件；写入失败就不推进 checkpoint，
WAL 仍保留可恢复的 COMMIT 记录。这样不会出现“元数据说已 checkpoint，但
账本和 WAL 都没有旧提交”的窗口。

账本只保留最近 ``max_entries`` 条提交，避免长跑库无限增长。更早的提交在
目标点不早于历史下界时可以由“水位前已提交”假设覆盖；超出保留窗口的
未知 ``xmax`` 仍走严格报错，不猜已删除版本的状态。
"""

from __future__ import annotations

import os
import struct
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from ..errors import StorageError

_MAGIC = b"LUMENCGL"
_VERSION = 2
#: 兼容读取的最小版本；v1 条目没有提交时间戳。
_LEGACY_VERSION = 1
#: magic(8) + version(2) + count(8)
_HEADER = struct.Struct("<8sHQ")
#: v2 条目：xid, commit_lsn, commit_time（微秒，epoch UTC，0 表示未知）
_ENTRY = struct.Struct("<QQQ")
#: v1 条目：只有 xid 与 commit_lsn
_ENTRY_V1 = struct.Struct("<QQ")


def format_commit_time(stamp_us: int) -> str:
    """把微秒提交时间格式化成 UTC 的 ISO-8601；0 表示未知。"""
    if stamp_us <= 0:
        return "unknown"
    moment = datetime.fromtimestamp(stamp_us / 1_000_000, tz=timezone.utc)
    return moment.isoformat(sep=" ", timespec="microseconds").replace(
        "+00:00", "Z"
    )


def _replace_with_retry(src: Path, dst: Path) -> None:
    """Windows 上 ``os.replace`` 可能被杀毒/索引短暂锁住目标文件。

    副本读账本与 checkpoint 重写账本会并发；一次 ``WinError 5`` 不代表
    账本损坏，源文件仍在。有限退避重试吸收瞬时锁，其他异常照常抛出。
    """
    last: PermissionError | None = None
    for attempt in range(8):
        try:
            os.replace(src, dst)
            return
        except PermissionError as exc:
            last = exc
            if attempt < 7:
                time.sleep(0.02 * (attempt + 1))
    assert last is not None
    raise last


class CommitLedger:
    """磁盘上的提交 LSN 账本；读写都按 LSN 升序。"""

    def __init__(
        self,
        path: str | Path,
        *,
        max_entries: int = 100_000,
        read_only: bool = False,
    ) -> None:
        if max_entries <= 0:
            raise ValueError("commit ledger 的 max_entries 必须是正整数")
        self.path = Path(path)
        self.max_entries = int(max_entries)
        self.read_only = bool(read_only)
        self._lock = threading.Lock()
        self._entries = self._load()

    # -- 读 -----------------------------------------------------------------

    def _load(self) -> list[tuple[int, int, int]]:
        if not self.path.exists():
            return []
        data = self.path.read_bytes()
        if len(data) < _HEADER.size:
            raise StorageError(
                "提交账本文件被截断",
                detail=f"{self.path} 只有 {len(data)} 字节",
                hint="从备份恢复该文件，或删除后让 WAL 重新构建账本",
            )
        magic, version, count = _HEADER.unpack_from(data, 0)
        if magic != _MAGIC:
            raise StorageError(
                "提交账本文件魔数不匹配",
                detail=f"{self.path} magic={magic!r}",
                hint="确认数据目录没有被别的数据库文件覆盖",
            )
        if version == _LEGACY_VERSION:
            entry = _ENTRY_V1
        elif version == _VERSION:
            entry = _ENTRY
        else:
            raise StorageError(
                f"不支持的提交账本版本 {version}",
                detail=f"当前支持版本 {_LEGACY_VERSION} 与 {_VERSION}",
            )
        expected = _HEADER.size + count * entry.size
        if len(data) != expected:
            raise StorageError(
                "提交账本条目数与文件长度不符",
                detail=f"count={count} expected={expected} actual={len(data)}",
                hint="检查磁盘是否损坏，或从备份恢复",
            )
        entries: list[tuple[int, int, int]] = []
        pos = _HEADER.size
        for _ in range(count):
            if entry is _ENTRY_V1:
                xid, lsn = entry.unpack_from(data, pos)
                stamp = 0
            else:
                xid, lsn, stamp = entry.unpack_from(data, pos)
            pos += entry.size
            if xid <= 0 or lsn <= 0:
                raise StorageError(
                    "提交账本包含非法条目",
                    detail=f"xid={xid} lsn={lsn}",
                )
            entries.append((int(xid), int(lsn), int(stamp)))
        return entries

    def entries(self) -> list[tuple[int, int]]:
        """返回当前账本中的 ``(xid, commit_lsn)``，按 LSN 升序。"""
        with self._lock:
            return [(xid, lsn) for xid, lsn, _stamp in self._entries]

    def stamped_entries(self) -> list[tuple[int, int, int]]:
        """返回 ``(xid, commit_lsn, commit_time_us)``；时间未知的条目为 0。

        ``commit_time_us`` 是提交时的墙钟时间（``time.time_ns() // 1000``），
        与 ``time.time()`` 同一时基。旧版（v1）账本没有这个字段。
        """
        with self._lock:
            return list(self._entries)

    # -- 写 -----------------------------------------------------------------

    def _compact(
        self,
        entries: Iterable[tuple] | dict[int, int],
    ) -> list[tuple[int, int, int]]:
        by_xid: dict[int, tuple[int, int]] = {}
        #: 调用方重写账本时可能只给 ``(xid, lsn)``（例如从 WAL 重建）；同一
        #: xid 已知的提交时刻必须保住，否则一次 checkpoint 就把时间抹掉。
        known_stamps = {
            xid: stamp for xid, _lsn, stamp in self._entries if stamp
        }
        items = entries.items() if isinstance(entries, dict) else entries
        for item in items:
            values = tuple(item)
            if len(values) >= 3:
                xid, lsn, stamp = values[0], values[1], values[2]
            elif len(values) == 2:
                xid, lsn = values
                stamp = 0
            else:  # pragma: no cover - 调用方错误
                raise ValueError("提交账本条目必须是 (xid, lsn[, time])")
            xid = int(xid)
            lsn = int(lsn)
            stamp = int(stamp or 0) or known_stamps.get(xid, 0)
            if xid <= 0 or lsn <= 0:
                continue
            previous = by_xid.get(xid)
            if previous is None or lsn > previous[0]:
                by_xid[xid] = (lsn, stamp)
            elif lsn == previous[0] and stamp and not previous[1]:
                by_xid[xid] = (lsn, stamp)
        ordered = sorted(
            ((xid, lsn, stamp) for xid, (lsn, stamp) in by_xid.items()),
            key=lambda item: (item[1], item[0]),
        )
        return ordered[-self.max_entries :]

    def _encode(self, entries: Iterable[tuple[int, int, int]]) -> bytes:
        body = bytearray(_HEADER.pack(_MAGIC, _VERSION, len(entries)))
        for xid, lsn, stamp in entries:
            body.extend(_ENTRY.pack(xid, lsn, max(0, int(stamp))))
        return bytes(body)

    def to_bytes(self, max_lsn: int | None = None) -> bytes:
        """导出当前账本的完整二进制，供基准备份/增量备份携带。

        ``max_lsn`` 用于把账本裁剪到数据文件对应的 checkpoint：并发
        checkpoint 可能在数据文件快照之后又写入更新的提交点，不能把
        这些“账本领先数据”的条目发给副本。
        """
        with self._lock:
            entries = self._entries
            if max_lsn is not None:
                limit = int(max_lsn)
                entries = [item for item in entries if item[1] <= limit]
            return self._encode(entries)

    def write(
        self, entries: Iterable[tuple] | dict[int, int]
    ) -> list[tuple[int, int, int]]:
        """原子重写账本并 fsync；返回实际保留的 ``(xid, lsn, time)``。

        条目可以是 ``(xid, lsn)``（没有提交时间，按 0 记）或
        ``(xid, lsn, time_us)``。先写同目录临时文件，再 ``os.replace``，最后
        fsync 目录。这样崩溃不会留下半截账本；旧文件在新文件就位前一直可读。
        """
        if self.read_only:
            return self.stamped_entries()
        retained = self._compact(entries)
        with self._lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            body = self._encode(retained)
            temp = self.path.with_name(self.path.name + ".tmp")
            with open(temp, "w+b") as fh:
                fh.write(body)
                fh.flush()
                os.fsync(fh.fileno())
            _replace_with_retry(temp, self.path)
            self._fsync_dir()
            self._entries = retained
            return list(retained)

    def replace(self, entries: Iterable[tuple]) -> list[tuple[int, int, int]]:
        """同 :meth:`write`；命名给“整表替换”语义的调用方。"""
        return self.write(entries)

    def _fsync_dir(self) -> None:
        """POSIX 上把目录项也落盘；Windows 不支持打开目录，忽略即可。"""
        try:
            fd = os.open(str(self.path.parent), os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)


__all__ = ["CommitLedger", "format_commit_time"]
