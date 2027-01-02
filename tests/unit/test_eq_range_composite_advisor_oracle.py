"""等值前缀 + 范围后缀复合索引建议 oracle（AutoAdmin 式列序规则）。

绑定器已支持 ``[等值列...] + [范围列]`` 的复合前缀范围访问，但顾问此前只
统计「两列等值共现」，看不到 ``a = 1 AND b > 2`` 这类最高频的实时查询形状。
本 oracle 四层：

1. 同 Scan 的等值+范围共现 ≥3 次给出有序复合建议 (a, b) 与 eq-range 用量；
2. TUNE 落成后绑定器识别复合前缀范围，且不改变查询结果；
3. 负向对照：只有单列范围不产生复合建议；
4. VERIFY BUDGET 1 用 what-if 代价选中复合索引并降低估计代价。
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (a INT, b INT, c INT)")
    db.execute_one(
        "INSERT INTO t VALUES "
        + ", ".join(f"({i % 10}, {i}, {i % 3})" for i in range(1000))
    )
    return db


def test_eq_range_cooccurrence_suggests_ordered_composite():
    """a = 2 AND b > 500 高频共现 → 建议 (a, b) 而非 (b, a)。"""
    db = _db()
    try:
        for _ in range(5):
            db.execute_one("SELECT * FROM t WHERE a = 2 AND b > 500")
        db.execute_one("ANALYZE t")
        rows = db.execute_one("SHOW INDEX SUGGESTIONS FOR t").rows
        composite = [r for r in rows if r[1] == "a, b"]
        assert len(composite) == 1
        assert composite[0][2] == "eq-range=5"
        assert composite[0][4].startswith("CREATE INDEX ix_t_a_b ON t (a, b)")
        assert not any(r[1] == "b, a" for r in rows)
    finally:
        db.close()


def test_tuned_composite_used_with_same_results():
    """TUNE 建出复合索引后走 IndexRangeScan，结果与无索引一致。"""
    db = _db()
    try:
        for _ in range(5):
            db.execute_one("SELECT * FROM t WHERE a = 2 AND b > 500")
        db.execute_one("ANALYZE t")
        sql = "SELECT * FROM t WHERE a = 3 AND b > 600"
        before = db.execute_one(sql).rows
        db.execute_one("TUNE INDEXES FOR t")
        assert "ix_t_a_b" in db.catalog.get_table("t").indexes
        plan = " ".join(r[0] for r in db.execute_one("EXPLAIN " + sql).rows)
        assert "ix_t_a_b" in plan
        assert "prefix_equal" in plan or "IndexRangeScan" in plan
        assert db.execute_one(sql).rows == before
    finally:
        db.close()


def test_range_only_query_does_not_suggest_composite():
    """负向对照：没有等值前缀时不凭空建议复合索引。"""
    db = _db()
    try:
        for _ in range(5):
            db.execute_one("SELECT * FROM t WHERE b > 500")
        db.execute_one("ANALYZE t")
        rows = db.execute_one("SHOW INDEX SUGGESTIONS FOR t").rows
        assert len(rows) == 1 and rows[0][1] == "b"
    finally:
        db.close()


def test_verify_budget_selects_eq_range_composite(tmp_path):
    """what-if 代价门控选中 (a, b) 复合索引，估计代价显著下降。"""
    db = _db()
    try:
        for _ in range(5):
            db.execute_one("SELECT * FROM t WHERE a = 2 AND b > 500")
        db.execute_one("ANALYZE t")
        wl = tmp_path / "wl.jsonl"
        wl.write_text(
            json.dumps({"sql": "SELECT * FROM t WHERE a = 4 AND b > 700"}) + "\n",
            encoding="utf-8",
        )
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 1")
        assert "ix_t_a_b" in db.catalog.get_table("t").indexes
        assert "保留" in res.tag
        hist = db.execute_one("SHOW TUNING HISTORY").rows
        assert float(hist[0][2]) > float(hist[0][3])
    finally:
        db.close()
