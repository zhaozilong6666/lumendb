"""可复用的"真掉电"模型：只有 ``os.fsync`` 过的字节能在崩溃后活下来。

## 为什么需要它

项目里原来的"崩溃"都是这个形状：

    wal.flush()      # 先把 WAL 全刷下去
    dm.close()       # 再直接关句柄

它测的是**事务做到一半**（未提交的 undo），但永远测不到两件更要命的事：

1. **已确认的提交丢了**——只有掉电才会丢掉"客户端已经拿到 COMMIT OK"的事务；
2. **WAL 尾部撕裂**——写到一半的记录，恢复必须靠 CRC 判出来并截断。

Windows 上"关句柄"会把 OS 缓存刷下去，所以那个模型连"少写一条记录"都造不出来。

## 这个模型怎么工作

真实硬件上 ``write()`` 只把数据放进 OS 页缓存，``fsync()`` 之后才算落盘。所以这里：

* 把 WAL 目录下的写入**缓冲在内存里**，真实文件一个字节都不写；
* 只有出现 ``os.fsync(fd)`` 时，才把这批字节真正写进文件（然后交给真 fsync）；
* **崩溃** = 丢掉所有还没 fsync 的字节 + 丢掉内存里的待写记录。

数据文件**不**做缓冲，写入即时生效。这是对 WAL 规则**最狠**的模型：页面总是先到
磁盘，日志却可能还没到——只要有一条"页落盘前没刷日志"的路径，恢复就会读到
改了一半的页，测试立刻炸。

## 恢复位置

``cut_at``/``cut_fraction`` 用来模拟"在第 N 次 fsync 时断电"：那一次 fsync 只把
pending 的前 ``cut_fraction`` 比例写进文件（模拟写到一半断电），之后所有写入全部
丢弃，并抛出 :class:`PowerCut` 让工作负载立刻停下（进程已经没了）。

``cut_fraction=0`` 就是"这次 fsync 完全没发生"。
"""

from __future__ import annotations

import builtins
import os
from pathlib import Path
from typing import Optional


class PowerCut(BaseException):
    # 真实掉电不会被引擎的 except Exception 捕获后继续跑 abort/cleanup；
    # 继承 BaseException 让崩溃立即穿透所有提示性失败处理路径。
    """在断电点从引擎内部抛出来，让工作负载立刻停手。"""


class _DeadHandle:
    """断电之后的"文件"：写入全部丢弃，也不碰真实文件。

    不能简单地退回真实句柄——那样后台线程/清理路径会真的建段文件、真的写字节，
    于是"断电点之后还有数据落盘"，模型自相矛盾（实测表现为重开时文件被占用、
    或者本该丢掉的记录又出现了）。
    """

    def write(self, data) -> int:
        return len(data)

    def flush(self) -> None:
        return None

    def seek(self, *args) -> int:
        return 0

    def truncate(self, *args) -> int:
        return 0

    def fileno(self) -> int:
        return -1

    def close(self) -> None:
        return None

    @property
    def closed(self) -> bool:
        return True


class _BufferedHandle:
    def __init__(self, handle, cut: "PowerCutController", fd: int) -> None:
        self._handle = handle
        self._cut = cut
        self._fd = fd
        cut._handles[fd] = handle

    def write(self, data) -> int:
        if self._cut.dead:
            return len(data)  # 断电之后写什么都不可能落盘
        self._cut._buffers.setdefault(self._fd, bytearray()).extend(data)
        return len(data)

    def flush(self) -> None:
        # Python 层 flush 只把用户态缓冲推给 OS；掉电模型里它不等于持久。
        return None

    def fileno(self) -> int:
        return self._fd

    def __getattr__(self, name):
        return getattr(self._handle, name)


class PowerCutController:
    """接管 WAL 目录下的 ``open`` 与全局 ``os.fsync``。"""

    def __init__(self, root: Path, *, cut_at: Optional[int] = None,
                 cut_fraction: float = 0.0) -> None:
        self.root = Path(root)
        self.cut_at = cut_at
        self.cut_fraction = cut_fraction
        self.fsyncs = 0
        self.dead = False
        self._buffers: dict[int, bytearray] = {}
        self._handles: dict[int, object] = {}
        self._real_open = builtins.open
        self._real_fsync = os.fsync
        self._installed = False

    # -- 安装/卸载 ------------------------------------------------------

    def install(self) -> None:
        builtins.open = self._open  # type: ignore[assignment]
        os.fsync = self.fsync  # type: ignore[assignment]
        self._installed = True

    def uninstall(self) -> None:
        if not self._installed:
            return
        builtins.open = self._real_open  # type: ignore[assignment]
        os.fsync = self._real_fsync  # type: ignore[assignment]
        self._installed = False

    def __enter__(self) -> "PowerCutController":
        self.install()
        return self

    def __exit__(self, *exc) -> None:
        self.uninstall()

    # -- 文件层 ---------------------------------------------------------

    def _open(self, path, mode="r", *args, **kwargs):
        handle = self._real_open(path, mode, *args, **kwargs)
        if self.dead:
            if "wal" in str(Path(path)).lower():
                handle.close()
                return _DeadHandle()  # 断电之后 WAL 不许再有字节落地
            return handle
        # 只管 WAL：数据文件的写入要现场生效，否则分页/读回会拿不到刚写的字节。
        #
        # [Review-Fix] 判据必须**按相对位置**，不能用 'wal' in path。第一版就是后者，
        # 结果 pytest 的临时目录叫 `test_torn_wal_tail_...` 时，整条路径都含 "wal"，
        # 数据文件被当成 WAL 缓冲起来 —— 表现为"页 1 不存在"这种假故障。
        try:
            relative = Path(path).resolve().relative_to(self.root.resolve())
        except (ValueError, OSError):
            return handle
        is_wal = relative.name == "lumendb.wal" or (
            relative.parts and relative.parts[0] == "wal"
        )
        if not is_wal:
            return handle
        if "a" not in mode and "w" not in mode and "+" not in mode:
            return handle
        return _BufferedHandle(handle, self, handle.fileno())

    def fsync(self, fd: int) -> None:
        if self.dead:
            # 进程已经死了：断电之后的每一次 fsync 都不可能成功。
            #
            # 早期版本在这里静默 return，等于让断电后的清理/abort 路径
            # 继续“成功”刷 WAL，然后把 pageLSN 已经指向**丢失日志**的
            # 数据页写进数据文件（数据文件在这个模型里不做缓冲）。恢复
            # 看到 pageLSN 比整个 WAL 还大，就会跳过 redo，再按 loser
            # 二次 undo，把已提交版本从槽目录里截掉（seed 4 / cut=68）。
            # 静默成功是模型自相矛盾：真实的掉电不会给进程第二次机会。
            raise PowerCut()
        self.fsyncs += 1
        if self.cut_at is not None and self.fsyncs == self.cut_at:
            # 断电：最多写进 pending 的一部分（模拟写到一半），然后死掉。
            buffer = self._buffers.pop(fd, None)
            handle = self._handles.get(fd)
            if buffer and self.cut_fraction > 0 and handle is not None:
                keep = int(len(buffer) * self.cut_fraction)
                if keep:
                    handle.write(bytes(buffer[:keep]))
                    handle.flush()
            self.dead = True
            raise PowerCut()
        buffer = self._buffers.pop(fd, None)
        handle = self._handles.get(fd)
        if buffer is not None and handle is not None:
            handle.write(bytes(buffer))
            handle.flush()
        self._real_fsync(fd)

    # -- 崩溃 -----------------------------------------------------------

    def crash(self) -> None:
        """丢掉所有还没 fsync 的字节（``cut_at`` 已经死掉时是幂等的）。"""
        self._buffers.clear()
        self.dead = True


def detach(db, controller: PowerCutController) -> None:
    """把引擎对象放掉，模拟进程消失。

    两件事必须同时发生，否则丢的东西会被凭空补回来：

    1. 丢掉还没 ``fsync`` 的 WAL 字节（``controller.crash()``）；
    2. 丢掉**内存里还没提交给文件的 pending 记录**——``wal.close()`` 会先
       ``flush()`` 一次，把第 2 步丢掉的东西又写下去，那样等于什么都没丢。

    所以这里故意不调 ``wal.close()`` / ``disk.close()``：断电时它们本来就不会
    被调用。
    """
    controller.crash()
    # 先停后台刷盘线程再关句柄：否则它可能正在 flush() 里重新打开段文件，
    # detach 关掉的那个句柄只是它手上的一半，文件仍然被占用（Windows 上
    # 表现为 temp 清理 PermissionError，偶发）。
    tm = db.txns
    cv = getattr(tm, "_flush_cv", None)
    if cv is not None:
        with cv:
            tm._flusher_stop = True
            tm._flush_wanted = False
            cv.notify_all()
        if tm._flusher is not None:
            tm._flusher.join(timeout=5)
            tm._flusher = None
    pending = getattr(db.wal, "_pending", None)
    if pending is not None:
        pending.clear()
    wal_fh = getattr(db.wal, "_fh", None)
    if wal_fh is not None:
        try:
            wal_fh.close()
        except Exception:
            pass
    if not db.disk._fh.closed:
        db.disk._fh.close()
    # 目录锁随进程消失；这里显式释放，才能在同一进程里重开。
    db.disk._lock.release()
    # 断电的进程已经消失：之后重开库的是**新进程**，它的 fsync 必须
    # 恢复正常。否则 controller 还挂在 os.fsync 上且 dead=True，重开库的
    # 恢复/checkpoint 一 fsync 就抛 PowerCut，验证阶段根本跑不起来。
    controller.uninstall()
