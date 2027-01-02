"""SHOW INDEX BENEFIT oracle（what-if 代价收益 vs 写放大门控）。

AutoIndexer / Anytime 式代价感知索引选择：仅按谓词频次打分会把"读收益很小、
写放大很大"的索引也建出来。LumenDB 用绑定器 what-if 模拟候选索引在同一只读
workload 上的估计代价下降，再扣掉 ``churn × 列数 × INDEX_WRITE_UNIT_COST``，
净收益 > 0 才建议建。oracle 四层：

1. 点查 workload 上高收益候选净收益为正、代价下降，只读且可重复；
2. 训练信号命中的列在留出 workload 上无收益时净收益转负（不建议）；
3. 写 churn 上升只推高写惩罚、不改变 what-if 读收益；
4. 非只读 workload 拒绝，未 ANALYZE 的表按不确定性门槛跳过。
"""

from __future__ import annotations

import json

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError


def _db(tmp_path) -> Database:
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    for i in range(2000):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i})")
    return db


def _write_workload(path, *sqls: str) -> None:
    path.write_text(
        "".join(json.dumps({"sql": s}, ensure_ascii=False) + "\n" for s in sqls),
        encoding="utf-8",
    )


def _benefit_rows(db: Database, path) -> list[tuple]:
    return db.execute_one(f"SHOW INDEX BENEFIT FOR t USING '{path}'").rows


def test_benefit_recommends_high_gain_candidate_readonly(tmp_path):
    """点查 workload 上候选索引读收益显著为正，且视图完全只读。"""
    db = _db(tmp_path)
    try:
        for _ in range(5):
            db.execute_one("SELECT * FROM t WHERE id = 7")
        db.execute_one("ANALYZE t")
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, "SELECT * FROM t WHERE id = 7")
        res = db.execute_one(f"SHOW INDEX BENEFIT FOR t USING '{wl}'")
        assert [c.name for c in res.columns] == [
            "table", "columns", "score", "before_cost", "after_cost",
            "read_gain", "write_penalty", "net_benefit", "verdict",
        ]
        assert len(res.rows) == 1
        row = res.rows[0]
        assert row[0] == "t" and row[1] == "id"
        assert float(row[4]) < float(row[3])
        assert float(row[5]) > 0
        assert float(row[7]) > 0 and row[8] == "建议建"
        # 虚拟 what-if 索引没有残留在目录里，重复查询结果一致
        assert not any(
            k.startswith("__whatif_index_probe_")
            for k in db.catalog.get_table("t").indexes
        )
        assert db.execute_one(f"SHOW INDEX BENEFIT FOR t USING '{wl}'").rows == res.rows
    finally:
        db.close()


def test_benefit_negative_on_holdout_without_read_gain(tmp_path):
    """训练信号存在但留出 workload 不查该列：写惩罚使净收益为负。"""
    db = _db(tmp_path)
    try:
        for _ in range(5):
            db.execute_one("SELECT * FROM t WHERE v = 1999")
        db.execute_one("ANALYZE t")
        for i in range(10):
            db.execute_one(f"UPDATE t SET v = v + 1 WHERE id = {i}")
        wl = tmp_path / "holdout.jsonl"
        _write_workload(wl, "SELECT count(*) FROM t WHERE id > 0")
        rows = _benefit_rows(db, wl)
        assert len(rows) == 1
        assert rows[0][1] == "v"
        assert float(rows[0][5]) == 0.0
        assert float(rows[0][6]) > 0
        assert float(rows[0][7]) < 0 and rows[0][8] == "不建议"
    finally:
        db.close()


def test_benefit_write_churn_only_increases_penalty(tmp_path):
    """追加更新只提高写惩罚，不改变同一 workload 的 what-if 读收益。"""
    db = _db(tmp_path)
    try:
        for _ in range(5):
            db.execute_one("SELECT * FROM t WHERE v = 1999")
        db.execute_one("ANALYZE t")
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, "SELECT count(*) FROM t WHERE id > 0")
        before = _benefit_rows(db, wl)[0]
        for i in range(30):
            db.execute_one(f"UPDATE t SET v = v + 1 WHERE id = {i}")
        after = _benefit_rows(db, wl)[0]
        assert float(after[5]) == float(before[5])
        assert float(after[6]) > float(before[6])
        assert float(after[7]) < float(before[7])
    finally:
        db.close()


def test_benefit_rejects_dml_workload(tmp_path):
    """非只读 workload 明确拒绝，避免 half-baked 收益估计。"""
    db = _db(tmp_path)
    try:
        db.execute_one("ANALYZE t")
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, "INSERT INTO t VALUES (9999, 9999)")
        with pytest.raises(NotSupportedError, match="只接受只读 SELECT"):
            _benefit_rows(db, wl)
    finally:
        db.close()


def test_benefit_skips_unanalyzed_table(tmp_path):
    """统计未采集时按 UTune 不确定性门槛跳过，不输出伪收益。"""
    db = _db(tmp_path)
    try:
        for _ in range(5):
            db.execute_one("SELECT * FROM t WHERE id = 7")
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, "SELECT * FROM t WHERE id = 7")
        assert _benefit_rows(db, wl) == []
    finally:
        db.close()
