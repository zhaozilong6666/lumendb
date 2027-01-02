"""TUNE INDEXES ... VERIFY oracle（调优动作的确定性代价 A/B 门控）。

"Breaking It Down: An In-depth Study of Index Advisors"（PVLDB 17(12)）
与 QPR-detection 共同确立：索引调优必须对照 workload 做前后评估，坏变更要能
识别并撤销。LumenDB 用绑定器估计代价 ``Σ plan.estimated.total`` 作 A/B
判据（确定性、不受计时噪声影响），退化 >5% 时把非约束索引变更回滚到快照。
oracle 五层：

1. 有效索引被保留，逐条前后代价写进 REPORT；
2. 误删在用索引导致代价退化时自动回滚并恢复索引；
3. 含 DML 的 workload 被拒绝（只读约束）；
4. VERIFY 只接入 TUNE INDEXES，TUNE CLUSTER/STATISTICS 明确报错；
5. 无索引变更时不误判回滚。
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


def _write_workload(path, sql: str) -> None:
    path.write_text(json.dumps({"sql": sql}) + "\n", encoding="utf-8")


def test_verify_keeps_beneficial_index_and_writes_report(tmp_path):
    """点查 workload 上建索引使估计代价下降，索引保留并落盘逐条报告。"""
    db = _db(tmp_path)
    try:
        wl, rep = tmp_path / "wl.jsonl", tmp_path / "rep.jsonl"
        _write_workload(wl, "SELECT * FROM t WHERE id = 7")
        for _ in range(5):
            db.execute_one("SELECT * FROM t WHERE id = 7")
        db.execute_one("ANALYZE t")
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}' REPORT '{rep}'")
        assert "保留" in res.tag and "退化已回滚" not in res.tag
        assert "ix_t_id" in db.catalog.get_table("t").indexes
        entries = [
            json.loads(line)
            for line in rep.read_text(encoding="utf-8").splitlines()
        ]
        assert len(entries) == 1
        assert entries[0]["sql"] == "SELECT * FROM t WHERE id = 7"
        assert entries[0]["after_cost"] < entries[0]["before_cost"]
    finally:
        db.close()


def test_verify_rolls_back_regressive_index_drop(tmp_path):
    """删掉正在服务但因统计窗口清零被判未用的索引→代价退化→自动恢复。"""
    db = _db(tmp_path)
    try:
        db.execute_one("CREATE INDEX ix_t_v ON t(v)")
        db.execute_one("ANALYZE t")  # 清零 idx_scan 统计窗口
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, "SELECT * FROM t WHERE v = 1999")
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}'")
        assert "退化已回滚 1 项" in res.tag
        assert ("回滚删索引：t.ix_t_v",) in res.rows
        assert "ix_t_v" in db.catalog.get_table("t").indexes
        # 回滚后代价与调优前一致（差分）
        plan = [
            row[0]
            for row in db.execute_one(
                "EXPLAIN SELECT * FROM t WHERE v = 1999"
            ).rows
        ]
        assert any("IndexScan" in line or "ix_t_v" in line for line in plan)
    finally:
        db.close()


def test_verify_rejects_dml_workload(tmp_path):
    """非只读 workload 明确拒绝，不悄悄按半批语句算代价。"""
    db = _db(tmp_path)
    try:
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, "INSERT INTO t VALUES (9999, 9999)")
        with pytest.raises(NotSupportedError, match="只接受只读 SELECT"):
            db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}'")
    finally:
        db.close()


def test_verify_only_supported_for_tune_indexes(tmp_path):
    """TUNE CLUSTER / TUNE STATISTICS 不接受 VERIFY，明确报错。"""
    db = _db(tmp_path)
    try:
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, "SELECT * FROM t WHERE id = 7")
        for stmt in ("TUNE CLUSTER VERIFY", "TUNE STATISTICS VERIFY"):
            with pytest.raises(NotSupportedError, match="VERIFY 仅支持 TUNE INDEXES"):
                db.execute_one(f"{stmt} '{wl}'")
    finally:
        db.close()


def test_verify_no_change_keeps_without_false_rollback(tmp_path):
    """无索引变更且无建议时报告保留，不产生虚假回滚。"""
    db = _db(tmp_path)
    try:
        db.execute_one("ANALYZE t")
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, "SELECT count(*) FROM t")
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}'")
        assert "保留" in res.tag and "退化已回滚" not in res.tag
        assert db.catalog.get_table("t").indexes == {}
    finally:
        db.close()


def test_tuning_history_audits_verify_decisions(tmp_path):
    """SHOW TUNING HISTORY 逐条审计代价门控决策（保留 / 回滚），只读。"""
    db = _db(tmp_path)
    try:
        wl_good, wl_bad = tmp_path / "good.jsonl", tmp_path / "bad.jsonl"
        _write_workload(wl_good, "SELECT * FROM t WHERE id = 7")
        _write_workload(wl_bad, "SELECT * FROM t WHERE v = 1999")
        for _ in range(5):
            db.execute_one("SELECT * FROM t WHERE id = 7")
        db.execute_one("ANALYZE t")
        db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl_good}'")
        db.execute_one("CREATE INDEX ix_t_v ON t(v)")
        db.execute_one("ANALYZE t")  # 清零 idx_scan 统计窗口
        db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl_bad}'")
        res = db.execute_one("SHOW TUNING HISTORY")
        assert [c.name for c in res.columns] == [
            "seq", "workload", "before_cost", "after_cost",
            "verdict", "applied", "rolled_back",
        ]
        assert len(res.rows) == 2
        assert res.rows[0][4] == "保留"
        assert float(res.rows[0][2]) > float(res.rows[0][3])
        assert "回滚" in res.rows[1][4]
        assert "ix_t_v" in res.rows[1][6]
        assert db.execute_one("SHOW TUNING HISTORY").rows == res.rows
    finally:
        db.close()
