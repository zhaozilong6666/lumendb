"""索引前缀支配剪枝 oracle（AutoAdmin/DB2 式索引合并与预算节省）。

``TUNE INDEXES ... VERIFY`` 的贪心 what-if 循环可能同时选中 ``(k,v)``
与它的前缀 ``(k)``：前者已覆盖后者的等值读收益，后者只多付写放大。按前缀
支配关系剔除冗余候选，省出预算且保持查询结果与访问路径等价。oracle 三层：

1. 选中复合索引后剔除被支配的前缀候选，并在 notice 中可核查；
2. 结果等价 + 前缀谓词复用复合索引；
3. 负向对照：非前缀关系的两个候选互不剪枝。
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _db(tmp_path: Path) -> Database:
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE t (id INT, k INT, v INT, g INT)")
    db.execute_one(
        "INSERT INTO t VALUES "
        + ", ".join(f"({i}, {i % 20}, {i}, {i % 100})" for i in range(3000))
    )
    return db


def _workload(tmp_path: Path, sqls: list[str]) -> Path:
    wl = tmp_path / "wl.jsonl"
    wl.write_text(
        "".join(json.dumps({"sql": s}) + "\n" for s in sqls), encoding="utf-8"
    )
    return wl


def test_prefix_candidate_pruned_after_composite(tmp_path):
    """(k,v) 先选，(k) 被前缀支配剪枝，notice 明确报告。"""
    db = _db(tmp_path)
    try:
        sqls = (
            ["SELECT * FROM t WHERE k = 7"] * 6
            + ["SELECT * FROM t WHERE k = 7 AND v BETWEEN 100 AND 200"] * 6
            + ["SELECT * FROM t WHERE g = 1"] * 6
        )
        wl = _workload(tmp_path, sqls)
        for sql in sqls:
            db.execute_one(sql)
        db.execute_one("ANALYZE t")
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 3")
        names = set(db.catalog.get_table("t").indexes)
        assert "ix_t_k_v" in names
        assert "ix_t_k" not in names
        assert res.notice and "前缀支配剪枝" in res.notice
    finally:
        db.close()


def test_pruning_keeps_prefix_query_results_and_path(tmp_path):
    """剪掉 (k) 后，k 等值查询复用 (k,v) 且结果逐行一致。"""
    db = _db(tmp_path)
    try:
        sql = "SELECT * FROM t WHERE k = 7"
        sqls = (
            [sql] * 6
            + ["SELECT * FROM t WHERE k = 7 AND v BETWEEN 100 AND 200"] * 6
            + ["SELECT * FROM t WHERE g = 1"] * 6
        )
        wl = _workload(tmp_path, sqls)
        for s in sqls:
            db.execute_one(s)
        expected = db.execute_one(sql).rows
        db.execute_one("ANALYZE t")
        db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 3")
        assert db.execute_one(sql).rows == expected
        plan = "\n".join(r[0] for r in db.execute_one("EXPLAIN " + sql).rows)
        assert "ix_t_k_v" in plan
    finally:
        db.close()


def test_non_prefix_candidates_are_not_pruned(tmp_path):
    """负向对照：不同列前缀 (k) 与 (g) 互不支配，预算内都可选中。"""
    db = _db(tmp_path)
    try:
        sqls = ["SELECT * FROM t WHERE k = 7"] * 8 + ["SELECT * FROM t WHERE g = 1"] * 8
        wl = _workload(tmp_path, sqls)
        for sql in sqls:
            db.execute_one(sql)
        db.execute_one("ANALYZE t")
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 2")
        assert {"ix_t_k", "ix_t_g"} <= set(db.catalog.get_table("t").indexes)
        assert res.notice is None or "前缀支配剪枝" not in res.notice
    finally:
        db.close()
