"""副本侧的"真掉电"模型：只保留**最后一次 fsync 之前**的文件内容。

## 为什么不能直接复用 WAL 版模型

`tests/crash/power_cut.py` 只缓冲 WAL 的写入（主库的持久性全靠 WAL）。但副本
**不写 WAL**：它把主库的页直接应用进自己的数据文件，再推进 ``replica.lsn``。
所以副本的持久性支点是另外三样东西：

| 文件 | 谁写 | 什么时候算持久 |
|---|---|---|
| `lumendb.data` | `_apply_page_image` / `_apply_page_update` → `flush_all` → `disk.sync()` | 数据文件 fsync 之后 |
| `replica.lsn` | `_write_marker`：写 tmp → fsync → `os.replace` → fsync 目录 | 目录 fsync 之后 |
| `commit-ledger.bin` | `CommitLedger.write`：写 tmp → fsync → replace → fsync 目录 | 同上 |

整条链路依赖一条顺序不变量：**页先落盘，marker 后推进**。反过来的话，崩溃后
副本会从"声称已应用"的位置继续，那一段的页却从来没落过盘——永久分叉，而且
没有任何报错。

## 这个模型做什么

在每个 ``os.fsync`` **成功之后**按类别拍一张快照（数据文件整份内容、marker
内容、账本内容）；在第 ``cut_at`` 次 ``os.fsync`` **之前**抛 ``PowerCut``（等于
这次 fsync 没发生）。``crash()`` 把三份文件还原到最近一次成功 fsync 时的状态。

于是"崩溃发生在 fsync 之间"被精确建模：fsync 之后的写入全部消失，之前的全部
保留。数据文件是用整份内容快照还原的（不是只截断长度），否则**就地更新**的页
（最常见的情况）永远不会"丢"，模型也就测不出 marker 领先于页的问题。

## 不建模的部分（写清楚，免得被当成保证）

* 不模拟"页写了一部分"（4KB 页的撕裂写需要块级故障注入）；
* 不模拟文件系统把 rename 提前/延后（``os.replace`` 视为原子）；
* 快照有大小上限，超了会直接报错而不是静默降级——宁可测试红，也不要假绿。
"""

from __future__ import annotations

import builtins
import os
from pathlib import Path
from typing import Optional

MAX_SNAPSHOT_BYTES = 32 * 1024 * 1024


class PowerCut(Exception):
    """在断电点从引擎内部抛出来，让复制循环立刻停手。"""


class ReplicaPowerCut:
    """接管 ``open`` / ``os.open`` / ``os.fsync``，按 fsync 边界做快照。"""

    def __init__(self, root: Path, *, cut_at: Optional[int] = None) -> None:
        self.root = Path(root)
        self.cut_at = cut_at
        self.count = 0
        self.dead = False
        self.data_path = self.root / "lumendb.data"
        self.marker_path = self.root / "replica.lsn"
        self.ledger_path = self.root / "commit-ledger.bin"
        self._paths: dict[int, str] = {}
        self._real_open = builtins.open
        self._real_os_open = os.open
        self._real_fsync = os.fsync
        self._real_replace = os.replace
        #: 最近一次成功 fsync 之后各文件的内容（bytes）；None 表示那时文件不存在。
        self.data_image: Optional[bytes] = self._read_if_exists(self.data_path)
        self.marker_image: Optional[bytes] = self._read_if_exists(self.marker_path)
        self.ledger_image: Optional[bytes] = self._read_if_exists(self.ledger_path)
        self._installed = False

    # -- 安装/卸载 ------------------------------------------------------

    def install(self) -> None:
        builtins.open = self._open  # type: ignore[assignment]
        os.open = self._os_open  # type: ignore[assignment]
        os.fsync = self.fsync  # type: ignore[assignment]
        os.replace = self.replace  # type: ignore[assignment]
        self._installed = True

    def uninstall(self) -> None:
        if not self._installed:
            return
        builtins.open = self._real_open  # type: ignore[assignment]
        os.open = self._real_os_open  # type: ignore[assignment]
        os.fsync = self._real_fsync  # type: ignore[assignment]
        os.replace = self._real_replace  # type: ignore[assignment]
        self._installed = False

    def __enter__(self) -> "ReplicaPowerCut":
        self.install()
        return self

    def __exit__(self, *exc) -> None:
        self.uninstall()

    # -- 路径登记 --------------------------------------------------------

    def _open(self, path, *args, **kwargs):
        handle = self._real_open(path, *args, **kwargs)
        try:
            self._paths[handle.fileno()] = str(Path(path))
        except (OSError, ValueError):
            pass
        return handle

    def _os_open(self, path, *args, **kwargs):
        fd = self._real_os_open(path, *args, **kwargs)
        try:
            self._paths[fd] = str(Path(path))
        except (OSError, ValueError):
            pass
        return fd

    @staticmethod
    def _read_if_exists(path: Path) -> Optional[bytes]:
        try:
            return path.read_bytes()
        except FileNotFoundError:
            return None

    @staticmethod
    def _write_image(path: Path, image: Optional[bytes]) -> None:
        if image is None:
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            return
        with open(path, "wb") as fh:
            fh.write(image)
            fh.flush()
            os.fsync(fh.fileno())

    # -- fsync -----------------------------------------------------------

    def fsync(self, fd: int) -> None:
        if self.dead:
            return
        path = self._paths.get(fd, "") or self._identify_fd(fd)
        # cut_at 是**1 起**的：cut_at=1 表示"第 1 次 fsync 之前断电"，
        # cut_at=total 表示"最后一次 fsync 之前断电"。用 0 起会让 total 这个点
        # 永远触发不到（实测就是这么发现计数差 1 的）。
        if self.cut_at is not None and self.count + 1 == self.cut_at:
            # 这一次 fsync 没发生：它之前的写入都还在 OS 缓存里，掉电即丢。
            self.dead = True
            raise PowerCut()
        self._real_fsync(fd)
        self.count += 1
        self._snapshot(path)

    def _identify_fd(self, fd: int) -> str:
        """长寿命文件句柄的兜底识别：按 inode 认领三个支点文件。

        ``_paths`` 只能记到**安装模型之后**才打开的 fd。副本的数据文件句柄是
        ``Replica.bootstrap`` 时就打开的，安装模型时它已经在文件表里；如果不
        按 inode 认领，``disk.sync()`` 的 fsync 就落在 "" 上，数据文件快照永远
        停在 bootstrap——模型会把**已经 fsync 过的页**当成丢失（假红）。
        真实崩溃里 fsync 过的页当然还在，所以这个兜底是模型的正确性问题，
        不是放宽判据。
        """
        try:
            stat = os.fstat(fd)
        except OSError:
            return ""
        for candidate in (self.data_path, self.marker_path, self.ledger_path):
            try:
                other = os.stat(candidate)
            except OSError:
                continue
            if (stat.st_dev, stat.st_ino) == (other.st_dev, other.st_ino):
                return str(candidate)
        return ""

    def _snapshot(self, path: str) -> None:
        if not path:
            return
        candidate = Path(path)
        if candidate.is_dir():
            # **目录 fsync 才是 rename 的提交点**：marker / 账本都是
            # "写 tmp → fsync → replace → fsync 目录"，只盯文件 fsync 会漏掉
            # 新内容（实测：漏掉之后，"marker 领先于页"这个致命错误在掉电
            # 用例里完全抓不到，只有顺序不变量那条能抓）。
            if candidate.resolve() == self.root.resolve():
                self.marker_image = self._read_checked(self.marker_path)
                self.ledger_image = self._read_checked(self.ledger_path)
            return
        if candidate == self.data_path:
            self.data_image = self._read_checked(candidate)
        elif candidate in (self.marker_path, self.marker_path.with_name("replica.lsn.tmp")):
            # marker 是先写 tmp 再 replace；这里把"tmp 里已经 fsync 的内容"当作
            # 下一次 replace 会变成的 marker 内容，replace 之后再拍一次。
            image = self._read_checked(candidate)
            if candidate == self.marker_path:
                self.marker_image = image
            elif image is not None and self.marker_path.exists():
                self.marker_image = self._read_checked(self.marker_path)
        elif candidate == self.ledger_path:
            self.ledger_image = self._read_checked(candidate)

    def replace(self, src, dst) -> None:
        """``os.replace``：把 rename 当作"新内容从这一刻起可见"。

        Windows 上 ``os.open(目录)`` 会失败（见 replica._write_marker 的 except
        OSError），也就没有目录 fsync；如果模型只认目录 fsync，marker 的新内容
        永远进不了快照，"marker 领先于页"这个致命错误就测不出来。
        把 rename 当提交点比现实**更严**——现实里可能丢这次 rename（退化成重放，
        安全），模型里则一定保留，于是只会多暴露问题，不会漏。
        """
        self._real_replace(src, dst)
        target = Path(dst)
        if self.dead:
            return
        if target == self.marker_path:
            self.marker_image = self._read_checked(self.marker_path)
        elif target == self.ledger_path:
            self.ledger_image = self._read_checked(self.ledger_path)

    def _read_checked(self, path: Path) -> Optional[bytes]:
        size = path.stat().st_size if path.exists() else 0
        if size > MAX_SNAPSHOT_BYTES:
            raise AssertionError(
                f"掉电模型的快照上限 {MAX_SNAPSHOT_BYTES} 字节被 {path} 超过（{size}）；"
                "把用例的数据量压小，不要放宽上限"
            )
        return self._read_if_exists(path)

    # -- 崩溃 -----------------------------------------------------------

    def crash(self) -> None:
        """把三份文件还原到最后一次成功 fsync 的状态。"""
        self.dead = True
        self._write_image(self.data_path, self.data_image)
        self._write_image(self.marker_path, self.marker_image)
        self._write_image(self.ledger_path, self.ledger_image)


def abandon(replica) -> None:
    """让副本对象消失，模拟进程死亡（不刷页、不写 marker）。"""
    db = getattr(replica, "db", None)
    if db is None:
        return
    # 丢掉内存里还没落盘的脏页：不调用 db.close()（它会 flush_all）。
    for page_id in list(getattr(db.bp, "_dirty", ())):
        db.bp._dirty.discard(page_id)
    try:
        if not db.disk._fh.closed:
            db.disk._fh.close()
    except Exception:
        pass
    try:
        db.wal._pending.clear()  # type: ignore[union-attr]
    except Exception:
        pass
    try:
        wal_fh = getattr(db.wal, "_fh", None)
        if wal_fh is not None:
            wal_fh.close()
    except Exception:
        pass
    try:
        db.disk._lock.release()
    except Exception:
        pass
