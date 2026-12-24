"""选举看门狗故障注入：心跳中断/抖动/回调异常/自停/重启竞态。

对应文献中的 watchdog fault injection：不只看“会触发”，还要看在心跳
存活、回调失败、看门狗自身被停止/重启这些注入下是否误报或失活。
"""

import random
import time

import pytest

from lumendb.replication.quorum import QuorumNode

BASE = 0.18


@pytest.fixture
def node(tmp_path):
    n = QuorumNode("n0", state_path=tmp_path / "n0.vote.json", timeout=1.0).start()
    try:
        n.election_timeout = BASE
        yield n
    finally:
        n.stop()


def _beat(node, term=1):
    node.heartbeat(term, "leader", 0, commit_lsn=0)


def _feed(node, *, duration, interval, jitter=0.0):
    """按给定间隔向 follower 注入心跳；返回是否提前被打断。"""
    end = time.monotonic() + duration
    while time.monotonic() < end:
        _beat(node)
        time.sleep(interval + random.uniform(0.0, jitter))
    return True


def test_heartbeat_blackout_fires_and_recovery_silences(node):
    fired = []
    node.on_leader_lost = lambda: fired.append(time.monotonic())
    node.start_election_watchdog()
    try:
        _feed(node, duration=0.7, interval=BASE / 3)
        assert not fired, "心跳正常时不应误报 leader lost"

        time.sleep(BASE * 3)
        assert fired, "心跳中断超过选举周期必须触发 on_leader_lost"

        count = len(fired)
        _feed(node, duration=0.6, interval=BASE / 3)
        assert len(fired) == count, "恢复心跳后不应继续触发"
    finally:
        node.stop_election_watchdog()


def test_jittered_but_live_heartbeats_do_not_trigger(node):
    fired = []
    node.on_leader_lost = lambda: fired.append(time.monotonic())
    node.start_election_watchdog()
    try:
        _feed(node, duration=1.2, interval=BASE * 0.45, jitter=BASE * 0.25)
        assert not fired, "心跳抖动但未超过选举周期时不应误报"
    finally:
        node.stop_election_watchdog()


def test_callback_exception_does_not_kill_watchdog(node):
    fired = []

    def _raising():
        fired.append(time.monotonic())
        raise RuntimeError("injected callback failure")

    node.on_leader_lost = _raising
    node.start_election_watchdog()
    try:
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and len(fired) < 2:
            time.sleep(0.02)
        assert len(fired) >= 2, "回调抛异常后看门狗线程必须存活并继续工作"
        assert node._watchdog_thread is not None and node._watchdog_thread.is_alive()
    finally:
        node.stop_election_watchdog()


def test_self_stop_inside_callback_does_not_deadlock(node):
    fired = []

    def _self_stop():
        fired.append(time.monotonic())
        node.stop_election_watchdog()

    node.on_leader_lost = _self_stop
    node.start_election_watchdog()
    try:
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and not fired:
            time.sleep(0.02)
        assert fired, "回调应被触发"
        # 回调里调用 stop_election_watchdog 不能等待自身 join 而卡死。
        assert node._watchdog_thread is None
        count = len(fired)
        time.sleep(BASE * 2)
        assert len(fired) == count, "自停后不应再触发"
    finally:
        node.stop_election_watchdog()


def test_start_stop_race_leaves_no_late_callbacks(node):
    fired = []
    node.on_leader_lost = lambda: fired.append(time.monotonic())
    for _ in range(12):
        node.start_election_watchdog()
        _beat(node)
        node.stop_election_watchdog()
    count = len(fired)
    time.sleep(BASE * 2)
    assert len(fired) == count, "已停止的看门狗不应在竞态后补发回调"
