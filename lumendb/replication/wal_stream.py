"""极简 TCP 物理 WAL 流。

协议是换行分隔的 JSON，所有二进制内容用 base64：

客户端 -> 服务端
    {"type": "backup"}
    {"type": "replicate", "start_lsn": N, "max_records": M}

服务端 -> 客户端
    {"type": "backup", "checkpoint_lsn": N, "data": "<base64>"}
    {"type": "record", "lsn": N, "xid": N, "rtype": N, "payload": "<base64>"}
    {"type": "end"}
    {"type": "error", "message": "..."}

这是可替换的传输层：``Replica`` 只依赖“按 LSN 递增拿到 LogRecord”的语义，
以后换成二进制帧或 TLS 都不需要改物理重放逻辑。

``WALClient(compress=True)`` 会让请求带 ``compress`` 标志；服务端把每一行
响应变成 ``z<base64(zlib(json))>``，客户端按首字节（``{`` 或 ``z``）解码。
压缩只作用于响应，请求仍然很小；它减少基准备份和 WAL 页数据的网络字节，
不改变 LSN/记录语义。
"""

from __future__ import annotations

import base64
import json
import os
import re
import socket
import ssl
import struct
import tempfile
import threading
import uuid
import zlib
from pathlib import Path
from typing import Any, Iterable, Sequence

from ..errors import RedirectError, StorageError, TransactionError
from ..faults import check as _fault_check
from itertools import islice

from ..storage.page import PAGE_SIZE
from ..storage.wal import CRC_SIZE, LogRecord, LogType
from ._atomic import atomic_replace


def _crc32(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def _record_crc(record: LogRecord) -> int:
    """CRC over the logical frame, excluding the frame's own CRC field.

    不能直接对 ``record.encode()`` 再算 CRC：那等于对“body || crc(body)”
    求 CRC，CRC32 对 self-appending 的 residue 近似常量，改 payload 也可能
    得到同一个值，根本检测不出损坏。
    """
    data = record.encode()
    if record.has_crc:
        data = data[:-CRC_SIZE]
    return _crc32(data)


def _decode_blob(data: dict, *, what: str) -> bytes:
    """解码 base64 传输块，并在带 ``crc`` 字段时校验内容。"""
    raw = base64.b64decode(data["data"])
    if "crc" in data:
        expected = int(data["crc"])
        actual = _crc32(raw)
        if expected != actual:
            raise StorageError(
                f"{what} CRC 校验失败",
                detail=(
                    f"expect=0x{expected:08x} actual=0x{actual:08x}"
                ),
            )
    return raw


def _encode_line(payload: dict, compress: bool = False) -> bytes:
    raw = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
    if not compress:
        return raw
    # 压缩行以 ``z`` 开头；未压缩行以 ``{`` 开头，客户端据首字节区分。
    body = base64.b64encode(zlib.compress(raw[:-1])).decode("ascii")
    return ("z" + body + "\n").encode("ascii")


def _decode_line(line: bytes) -> dict:
    line = line.strip()
    if line.startswith(b"{"):
        return json.loads(line.decode("utf-8"))
    if line.startswith(b"z"):
        raw = zlib.decompress(base64.b64decode(line[1:]))
        return json.loads(raw.decode("utf-8"))
    raise ValueError("无法识别的复制流行格式")


def _send_line(
    sock: socket.socket,
    payload: dict,
    *,
    compress: bool = False,
    binary_records: bool = False,
) -> None:
    """发送一条消息。

    ``binary_records`` 只对 WAL 记录生效：记录走无 base64 的二进制定长帧，
    其余消息（hello/status/backup/error/end）保持 JSON 行——客户端按首字节
    分派，所以两种格式可以在同一条流里混用。
    """
    if binary_records and payload.get("type") == "record":
        sock.sendall(_encode_binary_record(payload))
        return
    sock.sendall(_encode_line(payload, compress=compress))


#: 二进制记录帧的固定头长度：lsn(8) + xid(8) + rtype(2) + has_crc(1) + crc(4)
#: 单条复制请求行的字节上限：超过就拒绝并关闭连接（有界读取，防内存打爆）。
_MAX_REQUEST_BYTES = 8 * 1024 * 1024
_BIN_RECORD_HEADER = 23


def _encode_binary_record(payload: dict) -> bytes:
    """WAL 记录 -> ``B`` + 长度 + 定长头 + 原始 payload。

    为什么值得：JSON 行每条记录要写约 85 B 的字段名与标点，而页 diff 的
    payload 常常只有几十字节——800 KB 的流里记录数 8k+ 时，JSON 头占了大半。
    原始字节直接发，不走 base64，也不带字段名。
    """
    body = (
        struct.pack(
            "!QQHBI",
            int(payload["lsn"]),
            int(payload["xid"]),
            int(payload["rtype"]),
            1 if payload.get("has_crc") else 0,
            int(payload.get("crc", 0)),
        )
        + base64.b64decode(payload["payload"])
    )
    return b"B" + struct.pack("!I", len(body)) + body


def _decode_binary_record(body: bytes) -> dict:
    lsn, xid, rtype, has_crc, crc = struct.unpack(
        "!QQHBI", body[:_BIN_RECORD_HEADER]
    )
    return {
        "type": "record",
        "lsn": lsn,
        "xid": xid,
        "rtype": rtype,
        # 直接给原始字节：再 base64 一遍是无谓的往返（编码 + 解码各一次）。
        "payload": body[_BIN_RECORD_HEADER:],
        "has_crc": bool(has_crc),
        "crc": crc,
    }


def _iter_messages(file):
    """按首字节分派的消息迭代器（JSON 行与二进制记录帧可混用）。"""
    while True:
        first = file.read(1)
        if not first:
            return
        if first == b"B":
            header = file.read(4)
            if len(header) < 4:
                raise ValueError("复制流被截断：二进制帧头不完整")
            total = struct.unpack("!I", header)[0]
            body = b""
            while len(body) < total:
                chunk = file.read(total - len(body))
                if not chunk:
                    raise ValueError("复制流被截断：二进制帧主体不完整")
                body += chunk
            yield _decode_binary_record(body)
            continue
        line = first + file.readline()
        if not line.strip():
            continue
        yield _decode_line(line)


def _record_to_json(record: LogRecord) -> dict:
    # 复制流也带校验和：JSON/base64 保护不了 payload 内的位翻转，接收端
    # 在反序列化后必须能拒绝损坏记录，而不是把它当成合法 WAL 重放。
    return {
        "type": "record",
        "lsn": record.lsn,
        "xid": record.xid,
        "rtype": int(record.rtype),
        "payload": base64.b64encode(record.payload).decode("ascii"),
        "has_crc": bool(record.has_crc),
        "crc": _record_crc(record),
    }


def read_slot(path: str | Path) -> int:
    """读取复制槽的 ``confirmed_lsn``；不存在或损坏时返回 0。"""
    slot = Path(path)
    if not slot.exists():
        return 0
    try:
        return int(slot.read_text().strip() or "0")
    except (OSError, ValueError):
        return 0


def _record_from_json(data: dict) -> LogRecord:
    # 老版本服务端既不发送 has_crc，也不发送 crc；此时必须按“无 CRC 的
    # 旧记录”解码，否则本地重新编码会多出 4 字节，LSN 边界和后续记录
    # 的连续性都会被误判。
    if "has_crc" in data:
        has_crc = bool(data["has_crc"])
    else:
        has_crc = "crc" in data
    raw_payload = data["payload"]
    if isinstance(raw_payload, str):
        raw_payload = base64.b64decode(raw_payload)
    record = LogRecord(
        lsn=int(data["lsn"]),
        xid=int(data["xid"]),
        rtype=int(data["rtype"]),
        payload=raw_payload,
        has_crc=has_crc,
    )
    if "crc" in data:
        expected = int(data["crc"])
        actual = _record_crc(record)
        if expected != actual:
            raise StorageError(
                "复制记录 CRC 校验失败",
                detail=(
                    f"lsn={record.lsn} expect=0x{expected:08x} "
                    f"actual=0x{actual:08x}"
                ),
            )
    return record


class WALServer:
    """把主库 WAL 暴露成只读 TCP 流。"""

    def __init__(
        self,
        primary,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        slot_path: str | Path | None = None,
        slot_dir: str | Path | None = None,
        token: str | None = None,
        ssl_context: ssl.SSLContext | None = None,
        redirect_to: tuple[str, int] | None = None,
        idle_timeout: float = 10.0,
    ) -> None:
        if slot_path is not None and slot_dir is not None:
            raise ValueError("slot_path 与 slot_dir 只能配置一个")
        self.primary = primary
        #: 长连接的空闲超时：超时后回收处理线程，不当成错误。
        self.idle_timeout = float(idle_timeout)
        #: 已接受的 TCP 连接总数（诊断用：验证 keepalive 真的复用了连接）。
        self.connection_count = 0
        self.token = token
        self.ssl_context = ssl_context
        self.redirect_to = redirect_to
        self.slot_path = Path(slot_path) if slot_path is not None else None
        self.slot_dir = Path(slot_dir) if slot_dir is not None else None
        self._confirmed_lsn = 0
        self._replica_slots: dict[str, int] = {}
        self._slot_lock = threading.Lock()
        if self.slot_dir is not None:
            self.slot_dir.mkdir(parents=True, exist_ok=True)
            for path in self.slot_dir.glob("*.confirmed"):
                self._replica_slots[path.name[: -len(".confirmed")]] = read_slot(path)
            self._refresh_retain()
        if self.slot_path is not None:
            self._confirmed_lsn = read_slot(self.slot_path)
            retain = getattr(primary.wal, "retain_lsn", None)
            if retain is not None and self._confirmed_lsn:
                primary.wal.retain_lsn = self._confirmed_lsn
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((host, port))
        self._sock.listen(8)
        self._sock.settimeout(0.2)
        self.host, self.port = self._sock.getsockname()
        self._thread: threading.Thread | None = None
        self._handlers: list[threading.Thread] = []
        #: 活跃连接。长连接（keepalive）复用之后，只关 listen socket 是不够的：
        #: 已经建立的那条连接仍会在 ``_handle`` 的 readline 上等下一个请求，
        #: 服务"停了"却还在应答，探活/故障判断会被骗。``stop()`` 要把它一起关掉。
        self._conns: set[socket.socket] = set()
        self._conns_lock = threading.Lock()
        #: 待续传的快照缓存槽。只留一份：新请求顶掉旧的，旧的临时文件删除。
        #: 续传身份是 ``token`` 而不是 ``checkpoint_lsn``——后者每次
        #: ``snapshot_file`` 都会前进，无法用来判断"是不是同一份快照"。
        self._snapshot: dict[str, Any] | None = None
        self._snapshot_token: str | None = None
        self._snapshot_lock = threading.Lock()

    def _replica_id(self, request: dict) -> str | None:
        raw = request.get("replica_id")
        if raw is None:
            return None
        replica_id = str(raw)
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", replica_id):
            raise StorageError("replica_id 只能包含字母、数字、下划线、点和短横线")
        return replica_id

    def _slot_confirm(self, replica_id: str | None) -> int:
        if replica_id is None:
            return self._confirmed_lsn
        with self._slot_lock:
            return self._replica_slots.get(replica_id, 0)

    def _refresh_retain(self) -> None:
        """多副本时保留点取所有已知槽位确认 LSN 的最小值。"""
        retain = getattr(self.primary.wal, "retain_lsn", None)
        if retain is None:
            return
        with self._slot_lock:
            if self._replica_slots:
                self.primary.wal.retain_lsn = min(self._replica_slots.values())
            else:
                self.primary.wal.retain_lsn = 0

    def list_slots(self) -> dict[str, int]:
        with self._slot_lock:
            return dict(self._replica_slots)

    def drop_slot(self, replica_id: str) -> bool:
        """删除一个确认槽位；副本退役时使用，调用方自行确认它不再需要 WAL。"""
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", replica_id):
            raise StorageError("replica_id 只能包含字母、数字、下划线、点和短横线")
        with self._slot_lock:
            existed = replica_id in self._replica_slots
            self._replica_slots.pop(replica_id, None)
            path = self.slot_dir / f"{replica_id}.confirmed" if self.slot_dir else None
        if path is not None:
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        self._refresh_retain()
        return existed

    def _persist_replica_slot(self, replica_id: str, lsn: int) -> None:
        if self.slot_dir is None:
            return
        target = self.slot_dir / f"{replica_id}.confirmed"
        tmp = target.with_name(target.name + ".tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(str(lsn))
            fh.flush()
            os.fsync(fh.fileno())
        atomic_replace(tmp, target)
        try:
            dir_fd = os.open(self.slot_dir, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass

    def _record_replica_ack(self, replica_id: str, lsn: int) -> int:
        lsn = max(0, int(lsn))
        with self._slot_lock:
            if lsn > self._replica_slots.get(replica_id, 0):
                self._replica_slots[replica_id] = lsn
                self._persist_replica_slot(replica_id, lsn)
        self._refresh_retain()
        return self._slot_confirm(replica_id)

    def start(self) -> "WALServer":
        self._thread = threading.Thread(
            target=self._accept_loop, name="lumendb-wal-server", daemon=True
        )
        self._thread.start()
        return self

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if self.ssl_context is not None:
                try:
                    conn = self.ssl_context.wrap_socket(conn, server_side=True)
                except (ssl.SSLError, OSError):
                    try:
                        conn.close()
                    except OSError:
                        pass
                    continue
            conn.settimeout(float(getattr(self, "idle_timeout", 10.0)))
            self.connection_count = getattr(self, "connection_count", 0) + 1
            with self._conns_lock:
                self._conns.add(conn)
            # 周期性 follower 会不断开新连接；只保留还活着的处理线程，
            # 否则长期运行的服务会无限累积已结束的线程对象。
            self._handlers[:] = [h for h in self._handlers if h.is_alive()]
            handler = threading.Thread(target=self._handle, args=(conn,), daemon=True)
            self._handlers.append(handler)
            handler.start()

    def _handle(self, conn: socket.socket) -> None:
        """处理一条 TCP 连接上的请求。

        连接**可以复用**：处理完一个请求后继续等下一个（``WALClient(keepalive=
        True)`` 用它省掉反复握手）。每个请求自己带 ``compress`` / ``format``，
        所以同一连接上可以混用压缩与二进制帧。空闲超过 ``idle_timeout`` 或对方
        关闭时静默退出；任何一个请求处理出错都写 error 并结束这条连接——出错后
        流可能已经半截，继续复用会把残包当成下一个请求。
        """
        compress = False
        try:
            file = conn.makefile("rb")
            while True:
                # 有界读取：``readline()`` 不带上限，对端发一条几百 MB 的"行"
                # 就能把这个线程的内存打爆。请求本身（含 base64 参数）最多几
                # KB，8 MB 已经是极宽松的上限。
                line = file.readline(_MAX_REQUEST_BYTES + 1)
                if not line:
                    return
                if len(line) > _MAX_REQUEST_BYTES:
                    _send_line(
                        conn,
                        {"type": "error", "message": "复制请求行过长"},
                        compress=False,
                    )
                    return
                request = _decode_line(line)
                compress = bool(request.get("compress"))
                binary_records = request.get("format") == "bin"
                if self.token is not None and request.get("token") != self.token:
                    _send_line(
                        conn,
                        {"type": "error", "message": "复制流认证失败"},
                        compress=compress,
                    )
                    return
                if self.redirect_to is not None:
                    _send_line(
                        conn,
                        {
                            "type": "redirect",
                            "host": self.redirect_to[0],
                            "port": int(self.redirect_to[1]),
                        },
                        compress=compress,
                    )
                    return
                kind = request.get("type")
                if kind == "backup":
                    self._handle_backup(conn, request)
                elif kind == "backup_stream":
                    self._handle_backup_stream(conn, request)
                elif kind == "incremental":
                    self._handle_incremental(conn, request)
                elif kind == "replicate":
                    self._handle_replicate(conn, request, binary_records)
                elif kind == "ack":
                    self._handle_ack(conn, request)
                elif kind == "status":
                    self._handle_status(conn, request)
                elif kind == "slots":
                    self._handle_slots(conn, request)
                elif kind == "ping":
                    # 应用层心跳：长连接下 TCP 半开（对端进程没了但连接还在
                    # ESTABLISHED）不会立刻报错，只有一次真实往返才能把它变成
                    # 可捕获的超时/断开。顺手带上当前 LSN，省一次 status。
                    _send_line(
                        conn,
                        {"type": "pong", "lsn": int(self.primary.wal.next_lsn)},
                        compress=compress,
                    )
                else:
                    _send_line(
                        conn,
                        {"type": "error", "message": "未知复制请求"},
                        compress=compress,
                    )
                    return
        except socket.timeout:
            # 长连接空闲超时：安静地回收线程，不当作错误。
            return
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            try:
                _send_line(
                    conn, {"type": "error", "message": str(exc)}, compress=compress
                )
            except OSError:
                pass
        finally:
            with self._conns_lock:
                self._conns.discard(conn)
            try:
                conn.close()
            except OSError:
                pass

    def _send_ledger_chunks(
        self,
        conn: socket.socket,
        *,
        compress: bool,
        chunk_size: int,
        checkpoint_lsn: int,
    ) -> None:
        """把持久提交账本作为独立分块随基准备份发送。

        账本可能比一个 chunk 大，单独分块而不是塞进 ``backup_end``，
        避免控制消息无限膨胀；每块自带 CRC，客户端整包校验后再原子落盘。
        只发送 commit_lsn 不晚于本次 checkpoint 的条目，避免账本领先于
        已拷贝的数据文件。
        """
        ledger = self.primary.commit_ledger.to_bytes(checkpoint_lsn)
        for offset in range(0, len(ledger), chunk_size):
            chunk = ledger[offset : offset + chunk_size]
            _send_line(
                conn,
                {
                    "type": "ledger_chunk",
                    "data": base64.b64encode(chunk).decode("ascii"),
                    "crc": _crc32(chunk),
                },
                compress=compress,
            )

    def _handle_backup(self, conn: socket.socket, request: dict) -> None:
        compress = bool(request.get("compress"))
        try:
            data, checkpoint_lsn = self.primary.snapshot()
        except TransactionError as exc:
            _send_line(conn, {"type": "error", "message": str(exc)}, compress=compress)
            return
        replica_id = self._replica_id(request)
        if replica_id is not None:
            self._record_replica_ack(replica_id, checkpoint_lsn)
        retain = getattr(self.primary.wal, "retain_lsn", None)
        if retain is not None and self.slot_dir is None:
            self.primary.wal.retain_lsn = checkpoint_lsn
        ledger = self.primary.commit_ledger.to_bytes(checkpoint_lsn)
        _send_line(
            conn,
            {
                "type": "backup",
                "checkpoint_lsn": checkpoint_lsn,
                "data": base64.b64encode(data).decode("ascii"),
                "crc": _crc32(data),
                # 账本是跨 checkpoint 的历史窗口；只传数据文件会让副本在
                # 基准备份后丢失旧提交点，AS OF 只能退回到空账本。
                "ledger": base64.b64encode(ledger).decode("ascii"),
                "ledger_crc": _crc32(ledger),
            },
            compress=compress,
        )

    def _snapshot_cache_put(self, path: Path, checkpoint_lsn: int, total: int) -> str:
        """把刚拷好的快照登记为"唯一可续传的那份"，返回它的 token。

        缓存只留一份：顶掉旧的就删旧的临时文件。多留几份会让长期运行的
        主库攒一屋子快照文件，而并发续传两份不同快照本身也没有意义。
        """
        token = uuid.uuid4().hex
        with self._snapshot_lock:
            stale = self._snapshot
            self._snapshot = {
                "token": token,
                "path": str(path),
                "checkpoint_lsn": int(checkpoint_lsn),
                "total_bytes": int(total),
            }
            self._snapshot_token = token
        if stale is not None:
            try:
                Path(stale["path"]).unlink()
            except OSError:
                # Windows 上文件可能还被上一次续传的读句柄占着；留着不影响
                # 正确性，下次顶掉时再试一次。
                pass
        return token

    def _handle_backup_stream(self, conn: socket.socket, request: dict) -> None:
        """分块发送整份数据文件，支持断点续传。

        续传的身份是**快照 token**，不是 checkpoint_lsn：``snapshot_file``
        每次调用都会先跑一次 checkpoint，``checkpoint_lsn`` 因此每次都会
        前进（哪怕库完全没变），拿它当"是不是同一份快照"的判据等于永远
        判 false，续传永远不会命中。所以服务端把拷好的临时文件留在缓存槽
        里、给它一个 token，客户端下次带同一个 token 回来就能接着发。
        """
        compress = bool(request.get("compress"))
        chunk_size = max(
            4096, min(int(request.get("chunk_size", 256 * 1024)), 8 * 1024 * 1024)
        )
        resume_token = request.get("resume_token")
        offset = max(0, int(request.get("offset", 0) or 0))
        replica_id = self._replica_id(request)

        temp_path: Path
        fh = None
        with self._snapshot_lock:
            cached = dict(self._snapshot) if self._snapshot is not None else None
        if (
            cached is not None
            and resume_token is not None
            and str(resume_token) == cached["token"]
            and 0 <= offset <= cached["total_bytes"]
        ):
            checkpoint_lsn = cached["checkpoint_lsn"]
            total_bytes = cached["total_bytes"]
            temp_path = Path(cached["path"])
            start = offset
            resume_ok = True
        else:
            fd, name = tempfile.mkstemp(prefix="lumendb-backup-", suffix=".data")
            os.close(fd)
            temp_path = Path(name)
            try:
                checkpoint_lsn = self.primary.snapshot_file(temp_path)
            except TransactionError as exc:
                try:
                    temp_path.unlink()
                except OSError:
                    pass
                _send_line(conn, {"type": "error", "message": str(exc)}, compress=compress)
                return
            total_bytes = temp_path.stat().st_size
            start = 0
            resume_ok = False

        try:
            # 先拿到读句柄再登记缓存：登记后别的请求可能把这份文件顶掉并
            # 删除，句柄在手就不会读到半截。
            fh = open(temp_path, "rb")
            if not resume_ok:
                self._snapshot_cache_put(temp_path, checkpoint_lsn, total_bytes)
            if replica_id is not None:
                self._record_replica_ack(replica_id, checkpoint_lsn)
            retain = getattr(self.primary.wal, "retain_lsn", None)
            if retain is not None and self.slot_dir is None:
                self.primary.wal.retain_lsn = checkpoint_lsn
            with self._snapshot_lock:
                token = self._snapshot_token
            _send_line(
                conn,
                {
                    "type": "backup_begin",
                    "checkpoint_lsn": checkpoint_lsn,
                    "resume_ok": bool(resume_ok),
                    "offset": start,
                    "total_bytes": total_bytes,
                    "snapshot_token": token,
                },
                compress=compress,
            )
            if start:
                fh.seek(start)
            while True:
                chunk = fh.read(chunk_size)
                if not chunk:
                    break
                _send_line(
                    conn,
                    {
                        "type": "backup_chunk",
                        "data": base64.b64encode(chunk).decode("ascii"),
                        "crc": _crc32(chunk),
                    },
                    compress=compress,
                )
            self._send_ledger_chunks(
                conn,
                compress=compress,
                chunk_size=chunk_size,
                checkpoint_lsn=checkpoint_lsn,
            )
            _send_line(
                conn,
                {"type": "backup_end", "checkpoint_lsn": checkpoint_lsn},
                compress=compress,
            )
        finally:
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass

    def _handle_incremental(self, conn: socket.socket, request: dict) -> None:
        """页级增量基准备份：只传 pageLSN > base_lsn 的页。

        请求可以带 ``page_ids`` 点名要页（分叉截断用）：副本本地写过、
        leader 从未碰过的页按"变化"是筛不出来的，必须由副本点名。
        """
        compress = bool(request.get("compress"))
        base_lsn = max(0, int(request.get("base_lsn", 0)))
        raw_ids = request.get("page_ids")
        page_ids = None
        if raw_ids is not None:
            if not isinstance(raw_ids, list):
                _send_line(
                    conn,
                    {"type": "error", "message": "page_ids 必须是数组"},
                    compress=compress,
                )
                return
            try:
                page_ids = [int(pid) for pid in raw_ids]
            except (TypeError, ValueError):
                _send_line(
                    conn,
                    {"type": "error", "message": "page_ids 必须是整数数组"},
                    compress=compress,
                )
                return
        fd, temp_name = tempfile.mkstemp(prefix="lumendb-pages-", suffix="")
        os.close(fd)
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        temp_dir = Path(temp_name + ".dir")
        temp_dir.mkdir(parents=True, exist_ok=True)
        try:
            try:
                checkpoint_lsn, count = self.primary.snapshot_pages(
                    base_lsn, temp_dir, page_ids=page_ids
                )
            except TransactionError as exc:
                _send_line(conn, {"type": "error", "message": str(exc)}, compress=compress)
                return
            _send_line(
                conn,
                {
                    "type": "incremental_begin",
                    "checkpoint_lsn": checkpoint_lsn,
                    "page_count": count,
                    # leader 数据文件的总页数。副本在"分歧尾巴截断"时要按
                    # 这个数把本地文件截短：分叉历史可能给副本分配过
                    # leader 从未有过的页，光覆盖页内容截不掉它们。
                    "num_pages": int(self.primary.disk.num_pages),
                },
                compress=compress,
            )
            for path in sorted(temp_dir.glob("*.page")):
                page_id = int(path.stem)
                page_data = path.read_bytes()
                _send_line(
                    conn,
                    {
                        "type": "page",
                        "page_id": page_id,
                        "data": base64.b64encode(page_data).decode("ascii"),
                        "crc": _crc32(page_data),
                    },
                    compress=compress,
                )
            self._send_ledger_chunks(
                conn,
                compress=compress,
                chunk_size=256 * 1024,
                checkpoint_lsn=checkpoint_lsn,
            )
            _send_line(
                conn,
                {"type": "incremental_end", "checkpoint_lsn": checkpoint_lsn},
                compress=compress,
            )
        finally:
            for path in list(temp_dir.glob("*")):
                try:
                    path.unlink()
                except OSError:
                    pass
            try:
                temp_dir.rmdir()
            except OSError:
                pass

    def _handle_replicate(
        self, conn: socket.socket, request: dict, binary_records: bool = False
    ) -> None:
        compress = bool(request.get("compress"))
        start_lsn = int(request.get("start_lsn", 0))
        max_records = max(0, int(request.get("max_records", 1000)))
        base_lsn = getattr(self.primary.wal, "base_lsn", 0)
        if base_lsn and start_lsn + 1 < base_lsn:
            _send_line(
                conn,
                {
                    "type": "error",
                    "message": "副本落后于主库已回收的 WAL，需要重新基准备份",
                },
                compress=compress,
            )
            return
        retain = getattr(self.primary.wal, "retain_lsn", None)
        if retain is not None and self.slot_dir is None and start_lsn > 0:
            self.primary.wal.retain_lsn = start_lsn
        self._refresh_retain()

        # 批必须切在**事务边界**。一条 DML 会拆成多条 WAL 记录（表页一条、
        # 每个索引页各一条），按记录数硬切会让副本在组边界看到"表页已应用、
        # 索引页未应用"——顺序扫描与索引扫描对不上，严重时 BTreeInvariantError
        # （见 docs/replication-correctness.md）。
        #
        # 做法：先取 max_records 条，再回退到批内**最后一个** COMMIT/ABORT 之后。
        # 批内一个事务都没结束时（单事务超过 max_records）只能整批发出去，
        # 退化到"下一批继续"，此时窗口仍在但不会卡死。
        limit = max_records if max_records else None
        stream = self.primary.wal.iter_records(start_lsn + 1)
        records = list(islice(stream, limit)) if limit else list(stream)
        cut = len(records)
        for index, record in enumerate(records):
            if record.rtype in (LogType.COMMIT, LogType.ABORT):
                cut = index + 1
        if cut < len(records):
            records = records[:cut]
        for record in records:
            _send_line(
                conn,
                _record_to_json(record),
                compress=compress,
                binary_records=binary_records,
            )
        _send_line(
            conn,
            {"type": "end", "next_lsn": self.primary.wal.next_lsn},
            compress=compress,
        )

    def _handle_slots(self, conn: socket.socket, request: dict) -> None:
        compress = bool(request.get("compress"))
        _send_line(
            conn,
            {"type": "slots", "slots": self.list_slots()},
            compress=compress,
        )

    def _handle_status(self, conn: socket.socket, request: dict) -> None:
        wal = self.primary.wal
        replica_id = self._replica_id(request)
        _send_line(
            conn,
            {
                "type": "status",
                "current_lsn": int(getattr(wal, "last_lsn", 0)),
                "base_lsn": getattr(wal, "base_lsn", 0),
                "confirmed_lsn": self._slot_confirm(replica_id),
                "replica_id": replica_id,
            },
            compress=bool(request.get("compress")),
        )

    def _handle_ack(self, conn: socket.socket, request: dict) -> None:
        compress = bool(request.get("compress"))
        replica_id = self._replica_id(request)
        lsn = max(0, int(request.get("lsn", 0)))
        if replica_id is None:
            if lsn > self._confirmed_lsn:
                self._confirmed_lsn = lsn
                retain = getattr(self.primary.wal, "retain_lsn", None)
                if retain is not None:
                    self.primary.wal.retain_lsn = lsn
                if self.slot_path is not None:
                    tmp = self.slot_path.with_name(self.slot_path.name + ".tmp")
                    tmp.write_text(str(lsn), encoding="utf-8")
                    atomic_replace(tmp, self.slot_path)
            confirmed = self._confirmed_lsn
        else:
            confirmed = self._record_replica_ack(replica_id, lsn)
        _send_line(
            conn,
            {"type": "ack", "confirmed_lsn": confirmed, "replica_id": replica_id},
            compress=compress,
        )

    def stop(self) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass
        # 关掉所有已建立的长连接：否则复用的那条连接会继续应答，
        # "服务已停"与"还能连上"同时成立（探活会被骗）。
        with self._conns_lock:
            live = list(self._conns)
            self._conns.clear()
        for conn in live:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                conn.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=2)
        for handler in list(self._handlers):
            handler.join(timeout=1)
        # 缓存的待续传快照是临时文件，服务停了就没有续传对象了。
        with self._snapshot_lock:
            cached = self._snapshot
            self._snapshot = None
            self._snapshot_token = None
        if cached is not None:
            try:
                Path(cached["path"]).unlink()
            except OSError:
                pass


class WALClient:
    def __init__(
        self,
        host: str,
        port: int,
        timeout: float = 10.0,
        *,
        token: str | None = None,
        compress: bool = False,
        ssl_context: ssl.SSLContext | None = None,
        server_hostname: str | None = None,
        replica_id: str | None = None,
        follow_redirects: bool = False,
        binary_records: bool = False,
        keepalive: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.token = token
        self.compress = compress
        self.ssl_context = ssl_context
        self.server_hostname = server_hostname or host
        self._explicit_hostname = server_hostname is not None
        self.replica_id = replica_id
        self.follow_redirects = follow_redirects
        #: 记录走 ``B`` 前缀的二进制帧（无 base64 / 无 JSON 字段名）。
        #: 非记录消息仍是 JSON 行，接收端按首字节分派。
        self.binary_records = binary_records
        #: 复用同一条 TCP 连接发多个请求（服务端 ``_handle`` 按请求循环）。
        #: 一个 ``WALClient`` 实例同一时刻只允许一个在途请求，所以内部用锁
        #: 串行化；连接坏了就关掉，下一次请求自动重连。
        self.keepalive = keepalive
        self._sock: socket.socket | None = None
        self._io_lock = threading.RLock()
        self.redirects = 0
        #: 最近一次 ``incremental_to`` 里 leader 报的总页数（None 表示旧
        #: 服务端没带这个字段）。分叉截断用它把本地文件截短。
        self.last_incremental_num_pages: int | None = None
        #: 最近一次 ``backup_to`` 的续传协商结果（诊断/测试用）：主库是否
        #: 接受了断点、从第几个字节开始发、整份快照有多大。
        self.last_backup_resume_ok: bool | None = None
        self.last_backup_resume_offset: int | None = None
        self.last_backup_total_bytes: int | None = None
        #: 最近一次 ``backup_to`` 实际收到的字节数（续传时明显小于总量）。
        self.last_backup_received_bytes: int = 0

    def close(self) -> None:
        """关闭 keepalive 连接（普通模式没有长连接，调用无副作用）。"""
        with self._io_lock:
            sock = self._sock
            self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def _connect(self) -> socket.socket:
        # 注入点放在建连之前：模拟"对端进程不在/端口没人听"，也就是
        # ConnectionRefusedError 这一类，而不是连上之后才出错。
        _fault_check("replication.connect")
        sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        if self.ssl_context is not None:
            sock = self.ssl_context.wrap_socket(
                sock, server_hostname=self.server_hostname
            )
        sock.settimeout(self.timeout)
        return sock

    def _exchange(self, sock: socket.socket, payload: dict, _depth: int) -> Iterable[dict]:
        # 发送/接收分开注入：真实现场里"发不出去"（对端已断）和"发出去收不到"
        # 是两种不同的故障，恢复路径也不一样（前者立刻重连，后者可能已经半提交）。
        _fault_check("replication.send")
        _send_line(sock, payload)
        _fault_check("replication.recv")
        file = sock.makefile("rb")
        for data in _iter_messages(file):
            if data.get("type") == "error":
                raise StorageError(data.get("message", "复制请求失败"))
            if data.get("type") == "redirect":
                target_host = str(data.get("host", ""))
                target_port = int(data.get("port", 0))
                if self.follow_redirects and _depth < 3:
                    self.host = target_host
                    self.port = target_port
                    if not self._explicit_hostname:
                        self.server_hostname = target_host
                    self.redirects += 1
                    yield from self._request(payload, _depth + 1)
                    return
                raise RedirectError(target_host, target_port)
            yield data

    def _request(self, payload: dict, _depth: int = 0) -> Iterable[dict]:
        payload = dict(payload)
        if self.token is not None:
            payload["token"] = self.token
        if self.compress:
            payload["compress"] = True
        if self.binary_records:
            payload["format"] = "bin"
        if self.replica_id is not None:
            payload["replica_id"] = self.replica_id
        if not self.keepalive:
            sock = self._connect()
            try:
                yield from self._exchange(sock, payload, _depth)
            finally:
                try:
                    sock.close()
                except OSError:
                    pass
            return
        with self._io_lock:
            if self._sock is None:
                self._sock = self._connect()
            sock = self._sock
            try:
                yield from self._exchange(sock, payload, _depth)
            except (OSError, StorageError):
                # 连接坏了（对端重启/半包/超时）：丢掉它，下一次请求重连。
                # 错误照常抛给调用方——"明确失败"比静默重试安全。
                self.close()
                raise

    @staticmethod
    def _install_ledger(directory: str | Path, payload: bytes) -> None:
        """把收到的账本原子写到目标目录的 ``commit-ledger.bin``。"""
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        sidecar = directory / "commit-ledger.bin"
        tmp = sidecar.with_name(sidecar.name + ".part")
        with open(tmp, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        atomic_replace(tmp, sidecar)
        try:
            dir_fd = os.open(directory, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    def backup_to(
        self,
        target: str | Path,
        *,
        chunk_size: int = 256 * 1024,
        resume: bool = False,
    ) -> int:
        """分块接收基准备份并落盘，返回基础 checkpoint LSN。

        ``resume=True`` 时若目标旁边留着上次中断的 ``<name>.part`` 与它的
        进度文件，就把进度文件里的**快照 token** 带回给主库，主库认这个
        token 才接着发剩余字节；不认（换了快照、服务重启过、或它根本不
        支持续传）就从头覆盖。

        **为什么用 token 而不是 checkpoint_lsn**：主库的 ``snapshot_file``
        每次调用都会先跑一次 checkpoint，``checkpoint_lsn`` 因此每次都
        前进（库完全没变也一样）。拿它当"是不是同一份快照"的判据永远为
        false，续传永远不会命中。token 由服务端在拷完快照后生成并随
        ``backup_begin`` 下发，是唯一能稳定标识"这份字节序列"的东西。
        """
        target = Path(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(target.name + ".part")
        sidecar = target.with_name(target.name + ".part.progress")
        resume_token: str | None = None
        offset = 0
        self.last_backup_resume_ok = None
        self.last_backup_resume_offset = None
        self.last_backup_total_bytes = None
        self.last_backup_received_bytes = 0
        if resume and tmp.exists() and sidecar.exists():
            recorded_token: str | None = None
            recorded_off = -1
            try:
                parts = sidecar.read_text(encoding="utf-8").split()
                recorded_token = parts[0]
                recorded_off = int(parts[1])
            except (OSError, ValueError, IndexError):
                recorded_token, recorded_off = None, -1
            size = tmp.stat().st_size
            # 只信任"进度文件说的字节数"：崩在 write 与写进度之间时文件
            # 可能比进度多出半块，按文件大小续会把这半块当已确认收下。
            if recorded_token and 0 <= recorded_off <= size:
                resume_token = recorded_token
                offset = recorded_off
        try:
            checkpoint_lsn = None
            ledger = bytearray()
            mode = "r+b" if offset else "wb"
            with open(tmp, mode) as fh:
                if offset:
                    fh.seek(offset)
                    fh.truncate()
                else:
                    fh.truncate(0)
                request = {"type": "backup_stream", "chunk_size": chunk_size}
                token_for_request: str | None = None
                if resume_token is not None and offset:
                    request["resume_token"] = resume_token
                    request["offset"] = offset
                started = False
                for data in self._request(request):
                    kind = data.get("type")
                    if kind == "backup_begin":
                        checkpoint_lsn = int(data["checkpoint_lsn"])
                        self.last_backup_resume_ok = bool(data.get("resume_ok"))
                        self.last_backup_resume_offset = int(
                            data.get("offset", 0) or 0
                        )
                        self.last_backup_total_bytes = int(
                            data.get("total_bytes", 0) or 0
                        )
                        token_for_request = data.get("snapshot_token")
                        if not data.get("resume_ok"):
                            # 主库换了快照（或它根本不支持续传）：丢掉本地
                            # 残片，从这个偏移重写。
                            start = max(0, int(data.get("offset", 0) or 0))
                            fh.seek(start)
                            fh.truncate()
                        started = True
                        self._write_progress(
                            sidecar, token_for_request, checkpoint_lsn, fh.tell()
                        )
                    elif kind == "backup_chunk":
                        chunk = _decode_blob(data, what="基准备份分块")
                        fh.write(chunk)
                        self.last_backup_received_bytes += len(chunk)
                        if checkpoint_lsn is not None:
                            self._write_progress(
                                sidecar, token_for_request, checkpoint_lsn, fh.tell()
                            )
                    elif data.get("type") == "ledger_chunk":
                        ledger.extend(
                            _decode_blob(data, what="提交账本分块")
                        )
                    elif data.get("type") == "backup_end":
                        checkpoint_lsn = int(data["checkpoint_lsn"])
                        break
            if checkpoint_lsn is None:
                raise StorageError("基准备份流没有结束标记")
            atomic_replace(tmp, target)
            try:
                sidecar.unlink()
            except FileNotFoundError:
                pass
            if ledger:
                # 数据文件先就位，账本再原子替换：如果中途崩溃，最坏是
                # 新数据没有账本（历史读显式不可用），而不是旧账本配新
                # 数据造成静默错读。账本损坏时 Database 打开即报错。
                self._install_ledger(target.parent, bytes(ledger))
            return checkpoint_lsn
        except Exception:
            # ``resume=True`` 时**保留**残片和进度：下一次调用正是靠它们
            # 接着收。普通调用保留原语义（失败即清干净），免得用户以为
            # 目录里那个 .part 是有效数据。
            if not resume:
                for path in (tmp, sidecar):
                    try:
                        path.unlink()
                    except FileNotFoundError:
                        pass
            raise

    @staticmethod
    def _write_progress(
        sidecar: Path,
        token: str | None,
        checkpoint_lsn: int,
        offset: int,
    ) -> None:
        """把"哪份快照的第几个字节"写进进度文件。

        第一段是服务端下发的快照 token（续传的唯一身份），第二段是已收到
        的字节数，第三段是 checkpoint_lsn（仅用于诊断/日志）。每块都写
        一次：崩溃丢掉的最多是最后一块，重发一块的代价远小于整份快照。
        用 ``str`` 而不是二进制，方便人工查看与排错。
        """
        if not token:
            # 没有 token 就没有续传身份，进度文件写出去也没人认。
            return
        payload = f"{token} {int(offset)} {int(checkpoint_lsn)}"
        try:
            sidecar.write_text(payload, encoding="utf-8")
        except OSError:
            # 进度文件写不了不影响正确性：下次只是从更早的位置重传。
            pass

    def incremental_to(
        self,
        target_dir: str | Path,
        base_lsn: int,
        *,
        page_ids: Sequence[int] | None = None,
    ) -> tuple[int, int]:
        """接收页级增量备份，返回 ``(checkpoint_lsn, page_count)``。

        只写回传输来的页文件；调用方负责在副本数据库关闭时把它们落回
        数据文件，然后重新打开数据库。

        ``page_ids`` 让主库**点名**发送这些页（分叉截断用）：本地写过而
        主库从未碰过的页，靠"pageLSN > base_lsn"永远筛不出来。
        """
        target = Path(target_dir)
        target.mkdir(parents=True, exist_ok=True)
        checkpoint_lsn = None
        expected_count = None
        page_count = 0
        num_pages = None
        ledger = bytearray()
        request: dict[str, Any] = {
            "type": "incremental",
            "base_lsn": int(base_lsn),
        }
        if page_ids is not None:
            request["page_ids"] = [int(pid) for pid in page_ids]
        for data in self._request(request):
            if data.get("type") == "incremental_begin":
                checkpoint_lsn = int(data["checkpoint_lsn"])
                expected_count = int(data.get("page_count", 0))
                raw_pages = data.get("num_pages")
                if raw_pages is not None:
                    try:
                        num_pages = max(1, int(raw_pages))
                    except (TypeError, ValueError):
                        num_pages = None
            elif data.get("type") == "page":
                page_id = int(data["page_id"])
                page_bytes = _decode_blob(data, what=f"增量页 {page_id}")
                if len(page_bytes) != PAGE_SIZE:
                    raise StorageError(
                        "增量基准备份页大小不正确",
                        detail=(
                            f"page_id={page_id} bytes={len(page_bytes)} "
                            f"expected={PAGE_SIZE}"
                        ),
                    )
                (target / f"{page_id:08d}.page").write_bytes(page_bytes)
                page_count += 1
            elif data.get("type") == "ledger_chunk":
                ledger.extend(_decode_blob(data, what="提交账本分块"))
            elif data.get("type") == "incremental_end":
                checkpoint_lsn = int(data["checkpoint_lsn"])
                break
        if checkpoint_lsn is None:
            raise StorageError("增量基准备份缺少结束标记")
        if expected_count is not None and page_count != expected_count:
            raise StorageError(
                "增量基准备份页数不完整",
                detail=f"收到 {page_count} 页，期望 {expected_count} 页",
            )
        if ledger:
            # 页文件由调用方在关闭数据库后落回数据文件；账本必须先就位，
            # 这样重开后的 AS OF 与 SHOW COMMIT LOG 立即覆盖新 checkpoint。
            self._install_ledger(target, bytes(ledger))
        if num_pages is not None:
            # 交给调用方：它决定要不要按这个页数把本地文件截短。
            self.last_incremental_num_pages = num_pages
        return checkpoint_lsn, page_count

    def backup(self) -> tuple[bytes, int]:
        for data in self._request({"type": "backup"}):
            if data.get("type") == "backup":
                return (
                    _decode_blob(data, what="基准备份"),
                    int(data["checkpoint_lsn"]),
                )
        raise StorageError("主库没有返回基准备份")

    def ack(self, lsn: int) -> int:
        for data in self._request({"type": "ack", "lsn": lsn}):
            if data.get("type") == "ack":
                return int(data["confirmed_lsn"])
        return 0

    def ping(self) -> int:
        """应用层心跳：发一条 ``ping``，返回主库当前 WAL LSN。

        没有响应（对端超时/断开）时抛 ``StorageError``，而不是像
        ``status()`` 那样返回全 0——探活要能区分"活着但没数据"与"根本没连上"。
        keepalive 模式下复用同一条 TCP 连接。
        """
        for data in self._request({"type": "ping"}):
            if data.get("type") == "pong":
                return int(data.get("lsn", 0))
        raise StorageError("主库没有回应 ping")

    def status(self) -> dict:
        """读取主库当前 LSN、WAL 基础 LSN 和槽位确认 LSN。"""
        for data in self._request({"type": "status"}):
            if data.get("type") == "status":
                return {
                    "current_lsn": int(data.get("current_lsn", 0)),
                    "base_lsn": int(data.get("base_lsn", 0)),
                    "confirmed_lsn": int(data.get("confirmed_lsn", 0)),
                }
        return {"current_lsn": 0, "base_lsn": 0, "confirmed_lsn": 0}

    def slots(self) -> dict[str, int]:
        for data in self._request({"type": "slots"}):
            if data.get("type") == "slots":
                return {str(k): int(v) for k, v in data.get("slots", {}).items()}
        return {}

    def fetch(self, start_lsn: int, max_records: int = 1000) -> list[LogRecord]:
        records: list[LogRecord] = []
        for data in self._request(
            {"type": "replicate", "start_lsn": start_lsn, "max_records": max_records}
        ):
            if data.get("type") == "record":
                records.append(_record_from_json(data))
            elif data.get("type") == "end":
                break
        return records
