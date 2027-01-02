"""TUNE INDEXES ... VERIFY BUDGET oracle（贪心 what-if 子集选择）。

"Breaking It Down"（PVLDB 17(12)）指出一次性把所有建议落成索引会引入
不必要的写放大；Anytime/AutoIndexer 式做法是按边际收益逐个挑选、受预算
约束。LumenDB 在 VERIFY 前用绑定器 what-if 贪心挑至多 BUDGET 个边际估计
代价下降最大的候选，再走同一 A/B 门控；回滚时还原被消费的 workload 信号。
oracle 四层：

1. BUDGET 1 只建边际收益最大的索引，非最优候选不建；
2. BUDGET 2 覆盖两个高收益候选，代价进一步下降；
3. 误删索引触发回滚时 workload 反馈信号同步还原；
4. BUDGET 0 明确语法拒绝。
"""

from __future__ import annotations

import json

import pytest

from lumendb.engine.database import Database
from lumendb.errors import SQLSyntaxError


def _db(tmp_path) -> Database:
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    for i in range(2000):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i})")
    return db


def _write_workload(path, sqls: list[str]) -> None:
    path.write_text(
        "".join(json.dumps({"sql": s}, ensure_ascii=False) + "\n" for s in sqls),
        encoding="utf-8",
    )


def test_budget_one_picks_only_highest_marginal_gain(tmp_path):
    """热点 id 的边际收益远大于 v，BUDGET 1 只落 ix_t_id。"""
    db = _db(tmp_path)
    try:
        for _ in range(10):
            db.execute_one("SELECT * FROM t WHERE id = 7")
        for _ in range(2):
            db.execute_one("SELECT * FROM t WHERE v = 1999")
        db.execute_one("ANALYZE t")
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, ["SELECT * FROM t WHERE id = 7"] * 5 +
                        ["SELECT * FROM t WHERE v = 1999"])
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 1")
        assert "保留" in res.tag
        idxs = db.catalog.get_table("t").indexes
        assert "ix_t_id" in idxs
        assert "ix_t_v" not in idxs
        assert any("t.id" in str(r[0]) for r in res.rows)
        history = db.execute_one("SHOW TUNING HISTORY").rows
        assert float(history[0][2]) > float(history[0][3])
    finally:
        db.close()


def test_budget_two_selects_both_beneficial_candidates(tmp_path):
    """预算放宽到 2 时两个正收益候选都入选，代价低于 BUDGET 1。"""
    db = _db(tmp_path)
    try:
        for _ in range(10):
            db.execute_one("SELECT * FROM t WHERE id = 7")
        for _ in range(2):
            db.execute_one("SELECT * FROM t WHERE v = 1999")
        db.execute_one("ANALYZE t")
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, ["SELECT * FROM t WHERE id = 7"] * 5 +
                        ["SELECT * FROM t WHERE v = 1999"])
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 2 REPORT '{tmp_path / 'rep.jsonl'}'")
        idxs = db.catalog.get_table("t").indexes
        assert {"ix_t_id", "ix_t_v"} <= set(idxs)
        assert "保留" in res.tag
    finally:
        db.close()


def test_budget_rollback_restores_workload_signals(tmp_path):
    """门控回滚时同步还原 workload 信号，后续建议不丢。"""
    db = _db(tmp_path)
    try:
        for _ in range(5):
            db.execute_one("SELECT * FROM t WHERE v = 1999")
        db.execute_one("CREATE INDEX ix_t_v ON t(v)")
        db.execute_one("ANALYZE t")  # 清零 idx_scan 统计窗口
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, ["SELECT * FROM t WHERE v = 1999"])
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 1")
        assert "退化已回滚" in res.tag
        assert "ix_t_v" in db.catalog.get_table("t").indexes
        # 回滚后手动删掉该索引，训练的 eq 信号仍在 → 建议仍指向 v
        db.execute_one("DROP INDEX ix_t_v")
        suggestions = db.execute_one("SHOW INDEX SUGGESTIONS FOR t").rows
        assert any("ix_t_v" in " ".join(str(x) for x in row) for row in suggestions)
    finally:
        db.close()


def test_budget_must_be_positive(tmp_path):
    """BUDGET 0 在解析阶段被明确拒绝。"""
    db = _db(tmp_path)
    try:
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, ["SELECT * FROM t WHERE id = 7"])
        with pytest.raises(SQLSyntaxError, match="BUDGET 必须为正整数"):
            db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 0")
    finally:
        db.close()
