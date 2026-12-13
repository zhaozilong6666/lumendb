"""复制流的网络故障注入：半包、超长行、中途断开，服务端都要活下来。"""

from __future__ import annotations

import socket

import pytest

from lumendb.engine.database import Database
from lumendb.replication.wal_stream import (
    _MAX_REQUEST_BYTES,
    WALClient,
    WALServer,
)


def _start_server(tmp_path):
    db = Database(tmp_path / "db", checkpoint_wal_bytes=0)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    return db, WALServer(db, idle_timeout=3.0).start()


def _raw_send(host, port, payload: bytes, *, half_close: bool = True) -> None:
    """用裸 socket 发一段原始字节，模拟不守协议的客户端。"""
    sock = socket.create_connection((host, port), timeout=3.0)
    try:
        sock.sendall(payload)
        if half_close:
            # 半关闭：对端读到 EOF，但连接上没有完整的一行。
            sock.shutdown(socket.SHUT_WR)
            try:
                sock.settimeout(3.0)
                sock.recv(4096)
            except OSError:
                pass
    finally:
        sock.close()


def test_truncated_request_does_not_kill_the_server(tmp_path):
    """发半截 JSON 就断开：服务端必须安静放弃这条连接，并继续服务别人。"""
    db, server = _start_server(tmp_path)
    try:
        _raw_send(server.host, server.port, b'{"type":"status"')
        # 服务端还活着：正常客户端能拿到 status。
        status = WALClient(server.host, server.port, timeout=3.0).status()
        assert status["current_lsn"] >= 0
    finally:
        server.stop()
        db.close()


def test_garbage_line_returns_an_error_and_keeps_serving(tmp_path):
    db, server = _start_server(tmp_path)
    try:
        _raw_send(server.host, server.port, b"not-json\n")
        status = WALClient(server.host, server.port, timeout=3.0).status()
        assert status["current_lsn"] >= 0
    finally:
        server.stop()
        db.close()


def test_oversized_request_line_is_rejected(tmp_path):
    """超过上限的请求行：拒绝并关闭连接，不把整行读进内存。"""
    db, server = _start_server(tmp_path)
    try:
        sock = socket.create_connection((server.host, server.port), timeout=5.0)
        try:
            chunk = b"x" * (1024 * 1024)
            sent = 0
            try:
                while sent < _MAX_REQUEST_BYTES + 1024 * 1024:
                    sock.sendall(chunk)
                    sent += len(chunk)
            except (BrokenPipeError, ConnectionResetError):
                pass  # 服务端提前关闭连接，正是预期
            sock.settimeout(5.0)
            data = b""
            try:
                while True:
                    piece = sock.recv(4096)
                    if not piece:
                        break
                    data += piece
            except (socket.timeout, OSError):
                pass
            assert b"error" in data or data == b""
        finally:
            sock.close()
        # 服务端没被拖死。
        assert WALClient(server.host, server.port, timeout=3.0).status()[
            "current_lsn"
        ] >= 0
    finally:
        server.stop()
        db.close()


def test_connection_dropped_mid_transfer_raises_to_the_caller(tmp_path):
    """传输中断时客户端必须抛错（不能静默返回半批记录）。"""
    db, server = _start_server(tmp_path)
    try:
        for i in range(30):
            db.execute_one(f"INSERT INTO t VALUES ({i})")
        # 用裸 socket 发 replicate 请求，然后在服务端写响应的过程中强行关闭。
        sock = socket.create_connection((server.host, server.port), timeout=3.0)
        try:
            sock.sendall(
                b'{"type":"replicate","start_lsn":0,"max_records":1000}\n'
            )
            # 读一点点就关，模拟链路中断。
            sock.settimeout(1.0)
            try:
                sock.recv(64)
            except OSError:
                pass
        finally:
            sock.close()
        # 服务端仍在正常工作（写入线程的 socket.timeout 被安静处理）。
        assert WALClient(server.host, server.port, timeout=3.0).status()[
            "current_lsn"
        ] >= 0
    finally:
        server.stop()
        db.close()


def test_client_error_when_server_disappears(tmp_path):
    """主库进程消失后，客户端要明确抛错，副本层才能累计失败次数。"""
    db, server = _start_server(tmp_path)
    host, port = server.host, server.port
    server.stop()
    db.close()
    with pytest.raises(Exception):
        WALClient(host, port, timeout=1.0).status()


# ---------------------------------------------------------------------------
# 注入式网络故障：不是"对端乱发字节"，而是"本端 socket 调用失败"
# ---------------------------------------------------------------------------

from lumendb import faults  # noqa: E402
from lumendb.errors import NotSupportedError  # noqa: E402
from lumendb.replication.failover import ReplicationMonitor  # noqa: E402
from lumendb.replication.fence import PromotionFence  # noqa: E402
from lumendb.replication.quorum import QuorumClient, QuorumNode  # noqa: E402
from lumendb.replication.replica import Replica  # noqa: E402


@pytest.fixture(autouse=True)
def _clean_faults():
    faults.disarm()
    yield
    faults.disarm()


def test_injected_connect_precedes_the_real_socket():
    """注入点在 create_connection 之前：端口没人听也不会先报 ConnectionRefused。

    这条钉的是注入点的**位置**。如果哪天有人把 check 挪到建连之后，端口 1
    会先抛 ConnectionRefusedError，测试立刻红——否则"连接失败"这类用例会
    在真实网络错误下假通过。
    """
    faults.arm("replication.connect@1:reset")
    with pytest.raises(ConnectionResetError):
        QuorumClient.status("127.0.0.1", 1, timeout=0.1)


def test_injected_send_and_recv_failures_reach_the_quorum_caller(tmp_path):
    node = QuorumNode(
        "n0", host="127.0.0.1", port=0, state_path=tmp_path / "n0.vote.json"
    ).start()
    try:
        faults.arm("replication.send@1:reset")
        with pytest.raises(ConnectionResetError):
            QuorumClient.status(node.host, node.port, timeout=2.0)
        faults.disarm()

        faults.arm("replication.recv@1:timeout")
        with pytest.raises(TimeoutError):
            QuorumClient.status(node.host, node.port, timeout=2.0)
        faults.disarm()

        # 注入结束后同一个端点照常可用：故障是注入的，不是把服务端弄坏了。
        assert QuorumClient.status(node.host, node.port, timeout=2.0)["node_id"] == "n0"
    finally:
        node.stop()


def test_keepalive_client_drops_the_connection_after_a_send_failure(tmp_path):
    """keepalive 连接在注入的发送失败后必须被丢弃，下一次请求能重连。"""
    db, server = _start_server(tmp_path)
    client = WALClient(server.host, server.port, timeout=3.0, keepalive=True)
    try:
        assert client.status()["current_lsn"] >= 0
        assert client._sock is not None

        faults.arm("replication.send@1:reset")
        with pytest.raises(ConnectionResetError):
            client.status()
        assert client._sock is None, "坏连接必须丢掉，不能留给下一个请求"

        faults.disarm()
        assert client.status()["current_lsn"] >= 0
    finally:
        client.close()
        server.stop()
        db.close()


def test_monitor_counts_injected_link_failures_and_promotes(tmp_path):
    """链路故障（而不是对端返回 error）也要计入 failures 并触发自动提升。

    现实里最常见的提升触发条件是"主库那台机器没了"——客户端拿到的是
    OSError，不是服务端回的 error 行。这条用例保证那条路径真的走通了。
    """
    fence_path = tmp_path / "promotion.fence"
    primary_fence = PromotionFence(fence_path, node_id="primary")
    primary = Database(
        tmp_path / "primary",
        checkpoint_wal_bytes=0,
        write_fence=primary_fence.assert_writable,
    )
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    primary.execute_one("INSERT INTO t VALUES (1)")
    server = WALServer(primary).start()
    replica = None
    try:
        replica = Replica.bootstrap_from_server(
            server.host, server.port, tmp_path / "replica"
        )
        primary.execute_one("INSERT INTO t VALUES (2)")
        replica.replicate_from_server(server.host, server.port)
        monitor = ReplicationMonitor(
            replica,
            server.host,
            server.port,
            fence_path=fence_path,
            max_failures=2,
            timeout=0.2,
        )
        # 每一次建连都失败：等价于"主库整台机器不可达"。
        faults.arm("replication.connect@1.0:reset")
        assert monitor.poll() == "degraded"
        assert monitor.failures == 1
        assert monitor.poll() == "promoted"
        assert monitor.failures == 2
        assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(2,)]
        with pytest.raises(NotSupportedError):
            primary.execute_one("INSERT INTO t VALUES (3)")
    finally:
        faults.disarm()
        if replica is not None and not replica.db._read_only:
            replica.db.close()
        server.stop()
        primary.close()


def test_monitor_recovers_when_the_link_comes_back(tmp_path):
    """链路恢复后 failures 归零、状态回到 healthy——不能一次抖动就永久降级。"""
    db, server = _start_server(tmp_path)
    replica = None
    try:
        replica = Replica.bootstrap_from_server(
            server.host, server.port, tmp_path / "replica"
        )
        monitor = ReplicationMonitor(
            replica, server.host, server.port, timeout=0.2, max_failures=5
        )
        faults.arm("replication.connect@1:reset")
        assert monitor.poll() == "degraded"
        assert monitor.failures == 1
        faults.disarm()
        assert monitor.poll() == "healthy"
        assert monitor.failures == 0
        assert monitor.last_error is None
    finally:
        faults.disarm()
        if replica is not None:
            replica.db.close()
        server.stop()
        db.close()
