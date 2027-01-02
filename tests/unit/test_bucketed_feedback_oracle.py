"""桶化查询反馈 oracle（ISOMER/Bespoke-Card 式数值桶泛化）。

此前数值范围/等值反馈按字面量字符串建键，只有完全相同的常量才能命中反馈；
ANALYZE 已给出列值域 min/max，可按 64 桶归一化，让邻近常量共享观测。
oracle 四层：

1. 范围反馈落桶后，同桶未见下界也能复用观测，远桶不误命中；
2. 等值反馈同时保留旧 ``None`` 键（兼容无字面量观测）与数值桶键；
3. 越界数值夹到边界桶，不崩溃也不扩散到全列；
4. TUNE STATISTICS ... INVALIDATE FEEDBACK 清空桶与值域边界。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT)")
    db.execute_one("INSERT INTO t VALUES " + ", ".join(f"({i})" for i in range(1, 1001)))
    db.execute_one("ANALYZE t")
    return db


def test_range_feedback_generalizes_within_bucket():
    """id > 501 的观测按值域落桶，邻近的 id > 505 命中同一桶，远桶不命中。"""
    db = _db()
    try:
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE id > 501")
        entries = db.execute_one("SHOW QUERY FEEDBACK FOR t").rows
        range_buckets = [
            row[3] for row in entries if row[2] == ">" and str(row[3]).startswith("b")
        ]
        assert len(range_buckets) == 1
        sel = db.catalog.feedback.lookup("t", "id", ">", 501)
        assert sel is not None
        # 同一桶内的未见下界共享反馈（泛化）
        assert db.catalog.feedback.lookup("t", "id", ">", 505) == sel
        # 远桶不误命中
        assert db.catalog.feedback.lookup("t", "id", ">", 990) is None
    finally:
        db.close()


def test_equality_feedback_keeps_none_key_and_adds_bucket():
    """等值反馈保留旧 None 键以兼容，同时提供数值桶键。"""
    db = _db()
    try:
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE id = 700")
        assert db.catalog.feedback.lookup("t", "id", "=", None) is not None
        sel = db.catalog.feedback.lookup("t", "id", "=", 700)
        assert sel is not None
        assert db.catalog.feedback.lookup("t", "id", "=", 703) == sel
        entries = db.execute_one("SHOW QUERY FEEDBACK FOR t").rows
        eq_keys = [row[3] for row in entries if row[2] == "="]
        assert "None" in eq_keys
        assert any(str(k).startswith("b") for k in eq_keys)
    finally:
        db.close()


def test_out_of_domain_value_clamps_to_boundary_bucket():
    """ANALYZE 后新插入的值超出旧值域时夹到边界桶，不越界建键。"""
    db = _db()
    try:
        db.execute_one(
            "INSERT INTO t VALUES " + ", ".join(f"({i})" for i in range(1001, 1201))
        )
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE id > 1100")
        sel = db.catalog.feedback.lookup("t", "id", ">", 1100)
        assert sel is not None
        assert db.catalog.feedback.lookup("t", "id", ">", 1150) == sel
        entries = db.execute_one("SHOW QUERY FEEDBACK FOR t").rows
        assert any(row[3] == "b63" for row in entries if row[2] == ">")
    finally:
        db.close()


def test_invalidate_feedback_clears_buckets_and_bounds():
    """TUNE STATISTICS ... INVALIDATE FEEDBACK 清空桶反馈与值域边界。"""
    db = _db()
    try:
        db.execute_one("EXPLAIN ANALYZE SELECT * FROM t WHERE id > 501")
        assert db.catalog.feedback.lookup("t", "id", ">", 505) is not None
        db.execute_one("TUNE STATISTICS FOR t INVALIDATE FEEDBACK")
        assert db.catalog.feedback.lookup("t", "id", ">", 505) is None
        assert db.execute_one("SHOW QUERY FEEDBACK FOR t").rows == []
    finally:
        db.close()
