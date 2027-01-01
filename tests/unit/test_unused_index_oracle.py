"""SHOW UNUSED INDEXES oracle（AutoIndexer 式索引使用反馈，删索引的另一半）。

``SHOW INDEX SUGGESTIONS`` 管建，``SHOW UNUSED INDEXES`` 管删：执行期累计
每个索引被 IndexScan 命中的次数（idx_scan），ANALYZE 时清零窗口。从未被
命中的非约束索引建议 DROP——索引只写不读是纯写放大；主键/唯一约束索引
删了表就废了，不建议；统计窗口未开（从未 ANALYZE）的表不报。

oracle 四层：
1. 只报未用索引：建两个索引、只用其中一个，SHOW 只列另一个；
2. 用过的索引不报；
3. 约束索引（UNIQUE）永不建议；
4. ANALYZE 重置窗口：清零后再查，两个都算未用。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    batch = []
    for i in range(300):
        batch.append(f"({i}, {i % 7})")
        if len(batch) == 100:
            db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO t VALUES " + ", ".join(batch))
    db.execute_one("CREATE INDEX ix_used ON t (id)")
    db.execute_one("CREATE INDEX ix_unused ON t (v)")
    db.execute_one("ANALYZE t")
    return db


def test_only_unused_indexes_listed():
    """只用 ix_used 点查：SHOW UNUSED INDEXES 只列 ix_unused。"""
    db = _db()
    db.execute_one("SELECT * FROM t WHERE id = 5")
    res = db.execute_one("SHOW UNUSED INDEXES FOR t")
    names = [row[1] for row in res.rows]
    assert names == ["ix_unused"]


def test_used_index_not_listed():
    """用过的索引不出现在未用清单里（idx_scan > 0）。"""
    db = _db()
    db.execute_one("SELECT * FROM t WHERE id = 5")
    db.execute_one("SELECT * FROM t WHERE id = 6")
    res = db.execute_one("SHOW UNUSED INDEXES FOR t")
    assert [row[1] for row in res.rows] == ["ix_unused"]
    # DROP 建议可直接执行
    suggestion = res.rows[0][3]
    assert suggestion == "DROP INDEX ix_unused"


def test_constraint_index_never_suggested():
    """UNIQUE 约束索引永不建议（删了约束就没了）。"""
    db = _db()
    db.execute_one("CREATE UNIQUE INDEX uq ON t (id)")
    db.execute_one("SELECT * FROM t WHERE id = 5")
    res = db.execute_one("SHOW UNUSED INDEXES FOR t")
    names = [row[1] for row in res.rows]
    assert "uq" not in names
    assert "ix_unused" in names


def test_analyze_resets_usage_window():
    """ANALYZE 重置 idx_scan 窗口：清零后两个索引都算未用。"""
    db = _db()
    db.execute_one("SELECT * FROM t WHERE id = 5")
    assert [row[1] for row in db.execute_one("SHOW UNUSED INDEXES FOR t").rows] == [
        "ix_unused"
    ]
    db.execute_one("ANALYZE t")
    names = [row[1] for row in db.execute_one("SHOW UNUSED INDEXES FOR t").rows]
    assert sorted(names) == ["ix_unused", "ix_used"]


def test_no_window_no_suggestion():
    """统计窗口未开（从未 ANALYZE）：不报，避免建完就误删。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT)")
    db.execute_one("INSERT INTO t VALUES (1)")
    db.execute_one("CREATE INDEX ix_a ON t (id)")
    res = db.execute_one("SHOW UNUSED INDEXES FOR t")
    assert res.rows == []


def test_drop_suggestion_is_executable():
    """建议的 DROP INDEX 真的能执行（顾问闭环可落地）。"""
    db = _db()
    db.execute_one("SELECT * FROM t WHERE id = 5")
    res = db.execute_one("SHOW UNUSED INDEXES FOR t")
    drop_sql = res.rows[0][3]
    db.execute_one(drop_sql)
    table = db.executor._catalog.get_table("t")
    assert "ix_unused" not in table.indexes
    # 查询结果不变（差分）：删掉未用索引不影响正确性
    assert tuple(db.execute_one("SELECT count(*) FROM t WHERE id = 5").rows) == ((1,),)
