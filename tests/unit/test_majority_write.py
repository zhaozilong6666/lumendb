"""多数派写确认：失去多数派就停写。

这组用例盯着一个具体的失效场景：网络分区把集群切成两半，两边各自
以为自己是主库、各自写自己的 WAL。fence 和 TTL 租约都是**事后**拦下
旧主库（旧主库下一笔写被拒），但在租约还没过期、没有别的节点提升的
窗口里，两个分区都已经产生了本地成功的数据。要真正消掉这个窗口，只能
在**写之前**问一句"我还算不算多数派一侧"。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import (
    RETRY_STATEMENT,
    NotSupportedError,
    QuorumUnavailableError,
    retry_policy,
)
from lumendb.replication import Replica, WALServer
from lumendb.replication.quorum import MajorityWriteGuard, QuorumNode


def _make_primary(tmp_path):
    return Database(tmp_path / "primary", checkpoint_wal_bytes=0)


def _cluster(tmp_path, count: int = 3, prefix: str = "n"):
    nodes = []
    for i in range(count):
        nodes.append(
            QuorumNode(
                f"{prefix}{i}",
                state_path=tmp_path / f"{prefix}{i}.vote.json",
                timeout=5.0,
            ).start()
        )
    peers = {node.node_id: (node.host, node.port) for node in nodes}
    for node in nodes:
        node.peers = {
            peer_id: address
            for peer_id, address in peers.items()
            if peer_id != node.node_id
        }
    return nodes


def _stop(nodes):
    for node in nodes:
        node.stop()


def _leader(nodes):
    """把 n0 当 leader：先打一轮心跳，让 last_acks 有意义。"""
    leader = nodes[0]
    leader.heartbeat_round(10)
    return leader


# ---------------------------------------------------------------------------
# 闸门本身
# ---------------------------------------------------------------------------


def test_error_code_is_retryable_and_not_a_commit_unknown():
    """57P03 与 40003 必须分开：一个是"没写"，一个是"不知道写没写"。"""
    error = QuorumUnavailableError("失去多数派")
    assert error.sqlstate == "57P03"
    assert retry_policy(error) == RETRY_STATEMENT


def test_unknown_state_passes_by_default(tmp_path):
    """一轮心跳都没跑过时默认放行。

    否则单机、或刚提升还没跑第一轮心跳的主库，会在第一笔写上就被拒——
    那不是"失去多数派"，只是"还不知道"。
    """
    nodes = _cluster(tmp_path)
    try:
        assert nodes[0].majority_observed() is None
        nodes[0].check_majority()  # 不抛
    finally:
        _stop(nodes)


def test_unknown_state_rejects_in_strict_mode(tmp_path):
    nodes = _cluster(tmp_path)
    try:
        nodes[0].require_majority_strict = True
        with pytest.raises(QuorumUnavailableError, match="还没有心跳证据"):
            nodes[0].check_majority()
    finally:
        _stop(nodes)


def test_majority_present_allows_writes(tmp_path):
    nodes = _cluster(tmp_path)
    try:
        leader = _leader(nodes)
        assert leader.last_acks == 3
        assert leader.majority_observed() is True
        leader.check_majority()
    finally:
        _stop(nodes)


def test_losing_majority_stops_writes(tmp_path):
    nodes = _cluster(tmp_path)
    try:
        leader = _leader(nodes)
        nodes[1].stop()
        nodes[2].stop()
        # 再打一轮：只有自己应答。
        acks, errors = leader.heartbeat_round(10)
        assert acks == 1
        assert errors, "两个 peer 都不可达，应该有错误记录"
        assert leader.majority_observed() is False
        with pytest.raises(QuorumUnavailableError, match="失去多数派"):
            leader.check_majority()
    finally:
        _stop(nodes)


def test_one_lost_peer_in_three_node_cluster_is_survivable(tmp_path):
    """3 节点丢 1 个仍有 2/2，必须继续可写——否则单点故障就停服。"""
    nodes = _cluster(tmp_path)
    try:
        leader = _leader(nodes)
        nodes[2].stop()
        acks, _errors = leader.heartbeat_round(10)
        assert acks == 2
        assert leader.majority() == 2
        assert leader.majority_observed() is True
        leader.check_majority()
    finally:
        _stop(nodes)


def test_stale_measurement_is_invalidated_by_resizing(tmp_path):
    """扩容后旧的应答数不能再当证据。

    3 节点时 acks=2 正好过半；扩到 5 节点后多数派是 3，同一个 acks=2
    已经不够了。如果继续拿旧数字判断，闸门会在扩容瞬间放行本来不该放的写。
    """
    nodes = _cluster(tmp_path)
    extra = _cluster(tmp_path / "extra", count=2, prefix="x")
    try:
        leader = _leader(nodes)
        assert leader.majority_observed() is True
        # 模拟配置变更：加上两个新 peer（地址用真实监听的端口）。
        for node in extra:
            leader.peers[node.node_id] = (node.host, node.port)
        assert leader.cluster_size == 5
        assert leader.majority() == 3
        # 旧的 acks=2 不再代表多数派 → 退回未知态，而不是直接判成"够"。
        assert leader.majority_observed() is None
    finally:
        _stop(nodes)
        _stop(extra)


def test_guard_runs_the_inner_fence_first():
    """租约失效比"暂时联系不上多数派"更根本，必须排在前面报。"""

    class Node:
        def check_majority(self):
            raise AssertionError("inner 已经失败，不该走到多数派检查")

    def inner():
        raise NotSupportedError("没有有效写租约")

    guard = MajorityWriteGuard(Node(), inner=inner)
    with pytest.raises(NotSupportedError, match="没有有效写租约"):
        guard.assert_writable()
    assert guard.rejections == 0


def test_guard_counts_rejections(tmp_path):
    nodes = _cluster(tmp_path)
    try:
        leader = _leader(nodes)
        nodes[1].stop()
        nodes[2].stop()
        leader.heartbeat_round(10)
        guard = MajorityWriteGuard(leader)
        for _ in range(3):
            with pytest.raises(QuorumUnavailableError):
                guard()
        assert guard.rejections == 3
    finally:
        _stop(nodes)


# ---------------------------------------------------------------------------
# 接到提升路径上
# ---------------------------------------------------------------------------


def test_promotion_refuses_majority_without_heartbeat(tmp_path):
    """没有心跳循环，闸门只会永远停在"未知"——装了等于没装，直接拒绝。"""
    primary = _make_primary(tmp_path)
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    primary.execute_one("INSERT INTO t VALUES (1)")
    replica = Replica.bootstrap(primary, tmp_path / "replica")
    nodes = _cluster(tmp_path)
    try:
        with pytest.raises(NotSupportedError, match="多数派写确认需要心跳循环"):
            replica.promote_with_quorum(nodes[0], require_majority=True)
        assert replica.db._read_only is True
    finally:
        _stop(nodes)
        replica.db.close()
        primary.close()


def test_promoted_primary_stops_writing_after_partition(tmp_path):
    """主库提升后失去多数派：下一笔写必须被拒，且数据没写进去。"""
    primary = _make_primary(tmp_path)
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    primary.execute_one("INSERT INTO t VALUES (1)")
    server = WALServer(primary)
    replica = None
    nodes = _cluster(tmp_path)
    try:
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        replica.promote_with_quorum(
            nodes[0],
            require_majority=True,
            heartbeat_interval=0.05,
        )
        guard = replica.majority_guard()
        assert guard is not None
        replica.execute_one("INSERT INTO t VALUES (2)")
        # 分区：另两个节点不可达。等后台心跳自己发现。
        nodes[1].stop()
        nodes[2].stop()
        deadline = 0
        # 已停止的 peer 在 Windows 上可能要等到 RPC 超时才返回错误，
        # 一轮心跳就可能超过 2s；4s 的等待上限在满负载 CI 上太紧。
        while guard.node.majority_observed() is not False and deadline < 500:
            import time

            time.sleep(0.02)
            deadline += 1
        assert guard.node.majority_observed() is False, "心跳应识别出失去多数派"
        with pytest.raises(QuorumUnavailableError, match="失去多数派"):
            replica.execute_one("INSERT INTO t VALUES (3)")
        # 关键是"没写进去"：恢复多数派后行数应仍是 2。
        assert replica.execute_one("SELECT COUNT(*) FROM t").rows == [(2,)]
    finally:
        _stop(nodes)
        if replica is not None:
            replica.db.close()
        server.stop()
        primary.close()


def test_step_down_turns_writes_into_read_only_refusals(tmp_path):
    """降级后闸门不再参与：句柄已按只读重开，报的是"只读库拒绝写入"。"""
    primary = _make_primary(tmp_path)
    primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    replica = None
    nodes = _cluster(tmp_path)
    try:
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        replica.promote_with_quorum(
            nodes[0],
            require_majority=True,
            heartbeat_interval=0.05,
        )
        replica.execute_one("INSERT INTO t VALUES (1)")
        replica.step_down("test")
        assert replica.db._read_only is True
        # 降级是把句柄换成只读库，写语句在只读闸门就被挡住——不是报
        # "失去多数派"。这个区别对客户端有意义：前者要换节点，后者重试。
        with pytest.raises(NotSupportedError, match="只读"):
            replica.execute_one("INSERT INTO t VALUES (2)")
    finally:
        _stop(nodes)
        if replica is not None:
            replica.db.close()
        primary.close()
