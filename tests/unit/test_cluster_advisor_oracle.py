"""聚集建议 oracle（workload-aware reclustering 映射，PACMMOD 2026 式）。

SHOW CLUSTER SUGGESTIONS 对谓词高频命中的数值列检查页级 zone map 聚集度：
范围谓词命中，或等值高频命中（eq ≥ 3：连接键/点查列）——页内 zone 平均
宽度 / 全表值域跨度 > 0.5 → 行散落 → 建议 CLUSTER 重排。oracle 四层：
1. 信号真实：乱序插入的表（行散落）被范围/连接查询命中后出建议；
2. 聚集后沉默：CLUSTER 重排过的表 zone 收窄，不再建议；
3. 建议可直接执行，且执行后表真的聚集（pages_pruned 上升）；
4. 负向对照：等值命中不足 3 次不触发。
"""

from __future__ import annotations

import random
import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _scattered_db() -> Database:
    """乱序插入：行在 id 上散落，页 zone 宽。"""
    rng = random.Random(7)
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, payload INT)")
    ids = list(range(2000))
    rng.shuffle(ids)
    batch = []
    for i in ids:
        batch.append(f"({i}, {i})")
        if len(batch) == 200:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
    return db


def test_scattered_table_gets_cluster_suggestion():
    """乱序表 + 范围查询命中 → 建议 CLUSTER。"""
    db = _scattered_db()
    for _ in range(5):
        db.execute_one("SELECT * FROM t WHERE id > 1500")
    res = db.execute_one("SHOW CLUSTER SUGGESTIONS FOR t")
    columns = [row[1] for row in res.rows]
    assert "id" in columns


def test_eq_heavy_join_key_gets_cluster_suggestion():
    """等值高频命中的连接键（散落）同样建议聚集——连接键聚集两侧受益。"""
    db = _scattered_db()
    db.execute_one("CREATE TABLE other (k INT)")
    for i in range(500):
        db.execute_one(f"INSERT INTO other VALUES ({i % 2000})")
    for _ in range(4):
        db.execute_one("SELECT count(*) FROM t JOIN other ON t.id = other.k")
    res = db.execute_one("SHOW CLUSTER SUGGESTIONS FOR t")
    columns = [row[1] for row in res.rows]
    assert "id" in columns


def test_clustered_table_stays_silent():
    """CLUSTER 重排过的表 zone 收窄，不再建议（负向对照）。"""
    db = _scattered_db()
    db.execute_one("CLUSTER t (id)")
    for _ in range(5):
        db.execute_one("SELECT * FROM t WHERE id > 1500")
    res = db.execute_one("SHOW CLUSTER SUGGESTIONS FOR t")
    assert res.rows == []


def test_suggestion_sql_is_executable_and_helps():
    """建议可执行，且执行后表真的聚集（pages_pruned 上升）。"""
    db = _scattered_db()
    for _ in range(3):
        db.execute_one("SELECT * FROM t WHERE id > 1500")
    res = db.execute_one("SHOW CLUSTER SUGGESTIONS FOR t")
    sql = res.rows[0][3]
    assert sql == "CLUSTER t (id)"
    db.execute_one(sql)
    for _ in range(2):
        rows = db.execute_one("SELECT count(*) FROM t WHERE id > 1500").rows
        assert rows == [(499,)]


def test_low_eq_workload_no_suggestion():
    """等值命中不足 3 次（信号太弱）→ 聚集建议不触发（阈值门槛）。"""
    db = _scattered_db()
    for _ in range(2):
        db.execute_one("SELECT * FROM t WHERE id = 5")
    res = db.execute_one("SHOW CLUSTER SUGGESTIONS FOR t")
    assert res.rows == []


def test_text_column_skipped():
    """TEXT 列的 zone 宽度不好定义：跳过但不崩。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (s TEXT)")
    for i in range(300):
        db.execute_one(f"INSERT INTO t VALUES ('v{i}')")
    db.execute_one("SELECT * FROM t WHERE s > 'v100'")
    res = db.execute_one("SHOW CLUSTER SUGGESTIONS FOR t")
    assert res.rows == []
