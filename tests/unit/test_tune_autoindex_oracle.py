"""TUNE 自动索引 oracle（AutoIndexer 式落地）。

``SHOW INDEX SUGGESTIONS`` 的建议不只是给人看——``TUNE INDEXES [FOR t]`` 把
分值足够高（score ≥ 3）且写放大可控的建议真正落成索引，已有索引的列不动，
建完清空 workload 统计（信号已消费）。``TUNE CLUSTER`` 同理把聚集建议落成
CLUSTER。oracle 四层：

1. 真实建索引：TUNE 后索引存在且查询结果不变（差分）；
2. 分值门槛：只有范围命中（score = 2 < 3）的列不建；
3. 写放大门槛：ANALYZE 后 churn 高的表跳过（AutoIndexer 式代价门槛）；
4. 事务内拒绝 + 无 workload 时不做事。
"""

from __future__ import annotations

import random
import tempfile
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError


def _db() -> Database:
    rng = random.Random(31)
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    batch = []
    for i in range(600):
        batch.append(f"({i}, {rng.randrange(10000)})")
        if len(batch) == 100:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
    return db


def _index_names(db: Database) -> set[str]:
    table = db.executor._catalog.get_table("t")
    return set(table.indexes)


def test_tune_creates_index_and_clears_signal():
    """等值命中 ≥ 1 次（score ≥ 3）→ TUNE 真建索引，统计清空。"""
    db = _db()
    db.execute_one("ANALYZE t")
    for _ in range(4):
        db.execute_one("SELECT * FROM t WHERE id = 5")
    db.execute_one("TUNE INDEXES FOR t")
    assert "ix_t_id" in _index_names(db)
    # 信号已消费：SHOW 不再建议
    rows = db.execute_one("SHOW INDEX SUGGESTIONS FOR t").rows
    assert rows == []
    # 查询结果不变（差分）：索引存在不影响正确性
    expected = tuple(db.execute_one("SELECT count(*) FROM t WHERE id = 5").rows)
    assert expected == ((1,),)


def test_tune_score_threshold():
    """只有范围命中（score = 2 < 3）的列不建索引。"""
    db = _db()
    db.execute_one("ANALYZE t")
    db.execute_one("SELECT * FROM t WHERE v > 100")
    db.execute_one("TUNE INDEXES FOR t")
    assert _index_names(db) == set()


def test_tune_skips_high_churn():
    """ANALYZE 后 churn 高（写放大不可控）→ 跳过，tag 说明。

    小表（200 行）让写放大门槛（行数 10% = 20）低于自动统计阈值（50），
    churn 能停在门槛之上而不被自动 ANALYZE 重置。
    """
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    batch = []
    for i in range(200):
        batch.append(f"({i}, {i})")
        if len(batch) == 100:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
    for _ in range(3):
        db.execute_one("SELECT * FROM t WHERE id = 5")
    db.execute_one("ANALYZE t")
    # 25 次值变更 UPDATE 超过 200 行的 10% churn（25 > 20）
    for i in range(25):
        db.execute_one(f"UPDATE t SET v = {i} WHERE id = {i}")
    result = db.execute_one("TUNE INDEXES FOR t")
    assert "ix_t_id" not in _index_names(db)
    assert "跳过" in result.tag


def test_tune_skips_without_stats():
    """统计未采集（从未 ANALYZE）→ TUNE 不动（UTune 式不确定性门槛）。"""
    db = _db()
    for _ in range(4):
        db.execute_one("SELECT * FROM t WHERE id = 5")
    result = db.execute_one("TUNE INDEXES FOR t")
    assert _index_names(db) == set()
    assert any("统计未采集" in row[0] for row in result.rows)


def test_tune_rejected_in_transaction():
    """事务块内 TUNE 被拒绝（结构变更无法按语句回滚）。"""
    db = _db()
    db.execute_one("SELECT * FROM t WHERE id = 5")
    with pytest.raises(NotSupportedError):
        db.execute_one("BEGIN")
        db.execute_one("TUNE INDEXES FOR t")
    db.execute_one("ROLLBACK")


def test_tune_noop_without_workload():
    """无 workload 信号时 TUNE 不做事（AutoIndexer 不凭空建索引）。"""
    db = _db()
    db.execute_one("ANALYZE t")
    result = db.execute_one("TUNE INDEXES FOR t")
    assert _index_names(db) == set()
    assert "0 个索引已建" in result.tag


def test_tune_drops_unused_indexes():
    """AutoIndexer 另一半：TUNE INDEXES 削掉统计窗口内从未命中的非约束索引。

    用过的索引保留；唯一索引不动；本轮刚建的索引不删（还没机会被用）。
    """
    db = _db()
    db.execute_one("ANALYZE t")
    db.execute_one("SELECT * FROM t WHERE id = 5")
    db.execute_one("CREATE INDEX ix_manual ON t (v)")
    result = db.execute_one("TUNE INDEXES FOR t")
    names = [row[0] for row in result.rows]
    assert any(n.startswith("t.id（score=") for n in names)  # 建
    assert any("ix_manual" in n for n in names)  # 删未用
    table = db.executor._catalog.get_table("t")
    assert "ix_manual" not in table.indexes
    assert "ix_t_id" in table.indexes


def test_tune_keeps_used_indexes():
    """用过的索引不被 TUNE 删（idx_scan > 0）。"""
    db = _db()
    db.execute_one("ANALYZE t")
    db.execute_one("CREATE INDEX ix_used ON t (v)")
    db.execute_one("SELECT * FROM t WHERE v = 3")
    db.execute_one("TUNE INDEXES FOR t")
    table = db.executor._catalog.get_table("t")
    assert "ix_used" in table.indexes


def test_tune_cluster_applies_recluster():
    """TUNE CLUSTER 把聚集建议落成 CLUSTER：聚集后范围剪枝可观测。"""
    db = _db()
    # 范围谓词命中 v（乱序列）：触发聚集建议
    for _ in range(3):
        db.execute_one("SELECT * FROM t WHERE v > 100")
    result = db.execute_one("TUNE CLUSTER FOR t")
    assert "t (v)" in [row[0] for row in result.rows]
    import re

    text = " ".join(r[0] for r in db.execute_one("EXPLAIN ANALYZE SELECT count(*) FROM t WHERE v > 100 AND v < 200").rows)
    m = re.search(r"pages_pruned=(\d+)", text)
    assert m is not None and int(m.group(1)) > 0
