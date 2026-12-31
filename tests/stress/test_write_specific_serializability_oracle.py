"""写特定可串行化（Write-Specific Serializability）oracle。

文献依据：Cui, Z., Dou, W., Gao, Y., Yang, R., Zheng, Y., Song, J., Feng, Y.,
Wei, J. (2025). *Simple Testing Can Expose Most Critical Transaction Bugs:
Understanding and Detecting Write-Specific Serializability Violations in
Database Systems*. PVLDB 18(8):2547-2560. doi:10.14778/3742728.3742747。

判据：并发调度的最终库状态必须与「同一批已提交事务的某个串行调度」的最终
库状态完全一致。与依赖图 oracle（``test_snapshot_isolation_graph_oracle.py``）
互补：后者检查边/环的形状，本 oracle 直接检查最终状态，因此能抓到依赖边看
似合法、最终却丢失更新的实现缺陷。

适用范围：本 oracle 面向**写写冲突类**盲写事务；SI 允许写偏斜，所以读-写
依赖类工作负载只用于负向对照（证明判据能拒绝非串行状态，而非空判据）。
"""

from __future__ import annotations

import itertools
import random
import threading

import pytest

from lumendb.engine.database import Database
from lumendb.errors import SerializationError
from lumendb.server.pgwire import PGWireServer, Session
from lumendb.sql.parser import parse_sql


def _run(server: PGWireServer, session: Session, sql: str):
    return [server._run_statement(session, stmt) for stmt in parse_sql(sql)]


def _rows(server: PGWireServer, session: Session, sql: str) -> list:
    return _run(server, session, sql)[0].rows


def serializable_write_states(
    initial: tuple[int, ...],
    txns: dict[str, dict[int, int]],
) -> set[tuple[int, ...]]:
    """枚举所有串行顺序的写集应用结果（独立参照求值器）。"""
    keys = list(range(1, len(initial) + 1))
    states = set()
    for order in itertools.permutations(txns):
        state = dict(zip(keys, initial))
        for tid in order:
            for key, value in txns[tid].items():
                state[key] = value
        states.add(tuple(state[k] for k in keys))
    return states


def serializable_program_states(
    initial: tuple[int, ...],
    programs: dict[str, tuple[int, int, int]],
) -> set[tuple[int, ...]]:
    """读-条件-写事务的串行语义参照：(read_key, write_key, value)。"""
    keys = list(range(1, len(initial) + 1))
    states = set()
    for order in itertools.permutations(programs):
        state = dict(zip(keys, initial))
        for tid in order:
            read_key, write_key, value = programs[tid]
            if state[read_key] == 0:
                state[write_key] = value
        states.add(tuple(state[k] for k in keys))
    return states


def _read_state(db: Database, n_keys: int) -> tuple[int, ...]:
    rows = db.execute_one("SELECT id, v FROM kv ORDER BY id").rows
    assert len(rows) == n_keys
    return tuple(row[1] for row in rows)


@pytest.mark.parametrize("seed", [11, 23, 37, 53, 71])
def test_blind_write_schedule_matches_some_serial_schedule(tmp_path, seed):
    """写写冲突盲写：并发最终状态必须落在某个串行调度的合法状态集合内。"""
    rng = random.Random(seed)
    n_keys = 6
    n_writers = 6
    initial = (0,) * n_keys
    db = Database(tmp_path / "db", concurrent_dml=True)
    server = PGWireServer(db)
    db.execute_one("CREATE TABLE kv (id INT PRIMARY KEY, v INT)")
    db.execute_one(
        "INSERT INTO kv VALUES "
        + ", ".join(f"({k}, 0)" for k in range(1, n_keys + 1))
    )

    writes: dict[str, dict[int, int]] = {}
    committed: dict[str, dict[int, int]] = {}
    write_lock = threading.Lock()
    barrier = threading.Barrier(n_writers)

    def worker(i: int):
        tid = f"W{i}"
        keys = sorted(rng.sample(range(1, n_keys + 1), rng.choice([1, 1, 2])))
        value = 100 + i
        txn_writes = {k: value for k in keys}
        with write_lock:
            writes[tid] = txn_writes
        session = Session(database=db)
        barrier.wait()
        for _attempt in range(4):
            _run(server, session, "BEGIN")
            try:
                for k in keys:
                    _run(server, session, f"UPDATE kv SET v = {value} WHERE id = {k}")
                _run(server, session, "COMMIT")
                with write_lock:
                    committed[tid] = txn_writes
                return
            except SerializationError:
                _run(server, session, "ROLLBACK")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n_writers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(committed) >= 3, f"冲突不足，无法构成有效写写调度：{writes}"
    touched = [k for k in range(1, n_keys + 1)
               if sum(k in w for w in committed.values()) >= 2]
    assert touched, f"没有真实写写冲突：{committed}"
    actual = _read_state(db, n_keys)
    legal = serializable_write_states(initial, committed)
    assert actual in legal, f"最终状态 {actual} 不属于任何串行调度 {sorted(legal)}"
    db.close()


def test_negative_controls_reject_non_serial_states():
    """合成负向对照：丢失更新、脏写、写偏斜都必须被判据拒绝。"""
    initial = (0, 0)
    txns = {"T1": {1: 10}, "T2": {2: 20}}
    legal = serializable_write_states(initial, txns)
    assert (10, 20) in legal

    # 1) 丢失一个已提交事务的写（lost update）
    assert (10, 0) not in legal
    # 2) 混入已中止事务的写（dirty write）
    assert (10, 999) not in legal

    # 3) 写偏斜：SI 允许，但不属于任何串行程序调度的结果
    programs = {"T1": (2, 1, 1), "T2": (1, 2, 1)}
    skew_legal = serializable_program_states(initial, programs)
    assert skew_legal == {(1, 0), (0, 1)}
    assert (1, 1) not in skew_legal
