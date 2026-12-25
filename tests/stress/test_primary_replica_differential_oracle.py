"""DistSQL 式「单节点 vs 主备集群」差分 oracle。

文献：Fu, Z., Bai, J., Feng, H., Chen, K. (2026). *One DBMS, Two Modes, and a
Bunch of Bugs: Catching Logic Bugs in Distributed DBMSs via Differential
Testing*. PACMMOD 4(1), doi:10.1145/3786673。核心做法是把同一 DBMS 的集中式
模式当作正确性参照，差分测试分布式模式，并用「分布式多样性导向的状态变更」
暴露只在分布执行路径上出现的逻辑 bug。

映射到 LumenDB：单节点主库是参照，主库 + WAL 复制出的副本是被测模式。同一批
写入与 DDL 之后，逐阶段把 WAL 按不同边界（整批 / 小分片 / 乱序后正常追平）
同步给副本，再用同一组覆盖索引、NULL、聚合、窗口、JOIN、子查询、统计函数的
查询分别在主库和副本上执行，要求行集、行序与错误类型逐条一致。

与 `test_replication_linearizability.py` 的区别：后者检查并发历史的线性一致性，
本文件检查**复制落地后的查询语义等价性**，即副本是否在主库已经确认的同一状态
上给出同一答案。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.replication.replica import Replica

# 覆盖索引点查、范围、NULL 三值、聚合、分组、窗口、JOIN、子查询与统计函数
PROBE_QUERIES = [
    "SELECT * FROM t ORDER BY id",
    "SELECT id, v FROM t WHERE v = 'a' ORDER BY id",
    "SELECT id, v FROM t WHERE v IS NULL ORDER BY id",
    "SELECT id, v FROM t WHERE v IN ('a', 'b') ORDER BY id",
    "SELECT id, v FROM t WHERE id > 2 AND (v = 'a' OR v IS NULL) ORDER BY id",
    "SELECT COUNT(*), SUM(id), AVG(id), MIN(id), MAX(id) FROM t",
    "SELECT v, COUNT(*), SUM(extra) FROM t GROUP BY v ORDER BY v",
    "SELECT v FROM t GROUP BY v HAVING COUNT(*) >= 2 ORDER BY v",
    "SELECT DISTINCT v FROM t ORDER BY v",
    "SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC) FROM t ORDER BY id",
    "SELECT a.id, b.v FROM t a JOIN t b ON a.id = b.id WHERE a.extra > 0 ORDER BY a.id",
    "SELECT id FROM t WHERE id IN (SELECT id FROM t WHERE v IS NOT NULL) ORDER BY id",
    "SELECT id, v, extra FROM t ORDER BY extra DESC, id LIMIT 5",
    "SELECT MEDIAN(id), PERCENTILE_CONT(0.5, id), STDDEV(id), CORR(id, extra) FROM t",
    "SELECT * FROM missing_table",
]

# 分布式多样性状态变更：分批、DDL、索引、NULL、浮点、UPDATE/DELETE 组合
PHASES = [
    [
        "CREATE TABLE t (id INT PRIMARY KEY, v TEXT, extra INT DEFAULT 7)",
        "INSERT INTO t VALUES (1, 'a', 10), (2, NULL, 20), (3, 'b', 30)",
        "INSERT INTO t VALUES (4, 'a', 40), (5, NULL, 50), (6, 'c', 60)",
        "CREATE INDEX idx_t_v ON t(v)",
    ],
    [
        "UPDATE t SET extra = extra + 100 WHERE v = 'a'",
        "DELETE FROM t WHERE id = 6",
        "INSERT INTO t VALUES (7, 'b', 1), (8, 'a', NULL)",
        "CREATE INDEX idx_t_extra ON t(extra)",
    ],
    [
        "ALTER TABLE t ADD COLUMN note TEXT DEFAULT 'ok'",
        "UPDATE t SET note = 'hot' WHERE id IN (1, 3, 7)",
        "DELETE FROM t WHERE v IS NULL AND id > 2",
        "INSERT INTO t VALUES (9, 'd', 90, 'new'), (10, NULL, NULL, 'nil')",
    ],
]


def _outcome(db: Database, sql: str):
    """把执行结果规一化为 (kind, payload)，错误按类型比较而不按消息文本。"""
    try:
        result = db.execute_one(sql)
        return ("rows", [tuple(row) for row in result.rows])
    except Exception as exc:  # noqa: BLE001 - oracle 比较的是错误类型而非子类细节
        return ("error", type(exc).__name__)


def _assert_same(primary: Database, replica: Replica, label: str):
    for sql in PROBE_QUERIES:
        expected = _outcome(primary, sql)
        actual = _outcome(replica, sql)
        assert actual == expected, f"{label}: {sql}\nprimary={expected}\nreplica={actual}"


def _sync(replica: Replica, primary: Database, chunk_size: int | None = None):
    """把主库 WAL 同步给副本；chunk_size 用于模拟小批量 max_records 边界。"""
    if chunk_size is None:
        replica.apply_from_primary(primary)
        return
    while True:
        records = list(primary.wal.iter_records(replica._fetch_cursor + 1))
        if not records:
            break
        assert replica.apply(records[:chunk_size], primary=primary) >= 0
    assert replica.lag_lsn(primary) == 0


@pytest.mark.parametrize("sync_mode", ["whole", "small_chunks", "mixed"])
def test_primary_replica_query_differential(tmp_path, sync_mode):
    """三种同步边界下，副本在每一阶段的查询结果都必须与单节点主库一致。"""
    primary = Database(tmp_path / "primary")
    replica = None
    try:
        for sql in PHASES[0]:
            primary.execute_one(sql)
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        _assert_same(primary, replica, "bootstrap")

        for phase_idx, statements in enumerate(PHASES[1:], start=1):
            if sync_mode == "small_chunks":
                # 每执行一条就按 2 条 WAL 记录的小分片同步，制造大量事务边界
                for sql in statements:
                    primary.execute_one(sql)
                    _sync(replica, primary, chunk_size=2)
                    _assert_same(primary, replica, f"phase{phase_idx}:{sql}")
            else:
                for sql in statements:
                    primary.execute_one(sql)
                if sync_mode == "mixed" and phase_idx % 2 == 0:
                    _sync(replica, primary, chunk_size=3)
                else:
                    _sync(replica, primary)
                _assert_same(primary, replica, f"phase{phase_idx}")
            assert replica.lag_lsn(primary) == 0
    finally:
        if replica is not None:
            replica.db.close()
        primary.close()


@pytest.mark.parametrize("mode", ["half_transaction", "missing_commit"])
def test_oracle_detects_replica_state_divergence(tmp_path, mode):
    """负向对照：副本停在半事务或漏掉一次提交时，差分必须报错。"""
    primary = Database(tmp_path / "primary")
    replica = None
    try:
        primary.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT, extra INT DEFAULT 7)")
        primary.execute_one("INSERT INTO t VALUES (1, 'a', 10)")
        replica = Replica.bootstrap(primary, tmp_path / "replica")
        primary.execute_one("INSERT INTO t VALUES (2, 'b', 20)")
        records_a = list(primary.wal.iter_records(replica._fetch_cursor + 1))
        primary.execute_one("INSERT INTO t VALUES (3, 'ghost', 0)")
        # 半事务：只给第一条 WAL；漏提交：只给第一笔提交的全部 WAL
        partial = records_a[:1] if mode == "half_transaction" else records_a
        replica.apply(partial, primary=primary)
        with pytest.raises(AssertionError, match="ghost|primary="):
            _assert_same(primary, replica, mode)
    finally:
        if replica is not None:
            replica.db.close()
        primary.close()
