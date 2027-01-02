"""SHOW WORKLOAD DRIFT oracle（负载漂移检测，PACMMOD 2026 式）。

自适应索引/反馈组件在负载分布变化后旧决策会失效。LumenDB 把基线 workload
文件与当前执行窗口都归约为 SQL 模板（字面量归一化），用 Jensen-Shannon 散度
量化漂移并给出稳定/轻度漂移/显著漂移判定。oracle 四层：

1. 同模板不同字面量判定稳定（JSD = 0，字面量归一化正确）；
2. 新模板出现时 JSD 上升并报显著漂移；
3. FOR table 只比较该表相关语句，避免跨表噪声；
4. 当前窗口无样本时明确报样本不足。
"""

from __future__ import annotations

import json

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError


def _db(tmp_path) -> Database:
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    db.execute_one("CREATE TABLE u (id INT, v INT)")
    db.execute_one("INSERT INTO t VALUES (1, 1)")
    db.execute_one("INSERT INTO u VALUES (1, 1)")
    db.execute_one("CAPTURE WORKLOAD TO '" + str(tmp_path / "clear.jsonl") + "'")
    return db


def _write_workload(path, *sqls: str) -> None:
    path.write_text(
        "".join(json.dumps({"sql": s}, ensure_ascii=False) + "\n" for s in sqls),
        encoding="utf-8",
    )


def test_drift_stable_with_different_literals(tmp_path):
    """字面量变化不改变模板，JSD=0 判定稳定。"""
    db = _db(tmp_path)
    try:
        base = tmp_path / "base.jsonl"
        _write_workload(
            base, "SELECT * FROM t WHERE id = 1", "SELECT * FROM t WHERE id = 2"
        )
        db.execute_one("SELECT * FROM t WHERE id = 7")
        db.execute_one("SELECT * FROM t WHERE id = 8")
        res = db.execute_one(f"SHOW WORKLOAD DRIFT USING '{base}'")
        assert [c.name for c in res.columns] == [
            "baseline_stmts", "current_stmts", "jsd", "l1",
            "new_templates", "vanished_templates", "verdict",
        ]
        row = res.rows[0]
        assert row[0] == 2 and row[1] == 2
        assert float(row[2]) == 0.0 and float(row[3]) == 0.0
        assert row[4] == 0 and row[5] == 0 and row[6] == "稳定"
        # 只读：重复观测结果一致
        assert db.execute_one(f"SHOW WORKLOAD DRIFT USING '{base}'").rows == res.rows
    finally:
        db.close()


def test_drift_detects_new_template(tmp_path):
    """基线只有 id 点查，当前出现 v 点查 → 新模板与显著漂移。"""
    db = _db(tmp_path)
    try:
        base = tmp_path / "base.jsonl"
        _write_workload(base, "SELECT * FROM t WHERE id = 1")
        db.execute_one("SELECT * FROM t WHERE v = 1")
        db.execute_one("SELECT * FROM t WHERE v = 2")
        row = db.execute_one(f"SHOW WORKLOAD DRIFT USING '{base}'").rows[0]
        assert float(row[2]) >= 0.30
        assert row[4] == 1 and row[5] == 1
        assert row[6] == "显著漂移"
    finally:
        db.close()


def test_drift_for_table_isolates_cross_table_noise(tmp_path):
    """FOR t 只看 t 的语句，u 的模板变化不污染 t 的漂移判定。"""
    db = _db(tmp_path)
    try:
        base = tmp_path / "base.jsonl"
        _write_workload(
            base, "SELECT * FROM t WHERE id = 1", "SELECT * FROM u WHERE id = 1"
        )
        db.execute_one("SELECT * FROM t WHERE id = 9")
        db.execute_one("SELECT * FROM u WHERE v = 9")
        db.execute_one("SELECT * FROM u WHERE v = 10")
        t_row = db.execute_one(f"SHOW WORKLOAD DRIFT USING '{base}' FOR t").rows[0]
        u_row = db.execute_one(f"SHOW WORKLOAD DRIFT USING '{base}' FOR u").rows[0]
        assert t_row[6] == "稳定" and float(t_row[2]) == 0.0
        assert u_row[6] == "显著漂移" and float(u_row[2]) >= 0.30
    finally:
        db.close()


def test_drift_insufficient_samples(tmp_path):
    """当前窗口无查询文本时明确报样本不足，不伪造 JSD。"""
    db = _db(tmp_path)
    try:
        base = tmp_path / "base.jsonl"
        _write_workload(base, "SELECT * FROM t WHERE id = 1")
        row = db.execute_one(f"SHOW WORKLOAD DRIFT USING '{base}'").rows[0]
        assert row[6] == "样本不足" and float(row[2]) == 0.0
    finally:
        db.close()


def test_tune_verify_strict_drift_refuses_drifted_workload(tmp_path):
    """STRICT DRIFT 下 A/B 门控拒绝显著漂移的 VERIFY workload（UTune 式）。"""
    db = _db(tmp_path)
    try:
        wl = tmp_path / "old.jsonl"
        _write_workload(wl, "SELECT * FROM t WHERE id = 1")
        db.execute_one("SELECT * FROM t WHERE v = 9")
        db.execute_one("ANALYZE t")
        with pytest.raises(NotSupportedError, match="显著漂移"):
            db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}' STRICT DRIFT")
        # 非严格模式只给 notice 提醒，不阻断既有调优路径
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}'")
        assert res.notice and "显著漂移" in res.notice
    finally:
        db.close()


def test_tune_verify_accepts_matching_workload(tmp_path):
    """模板一致时不误拒，正常走代价 A/B 门控。"""
    db = _db(tmp_path)
    try:
        wl = tmp_path / "match.jsonl"
        _write_workload(wl, "SELECT * FROM t WHERE id = 7")
        db.execute_one("SELECT * FROM t WHERE id = 7")
        db.execute_one("ANALYZE t")
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}'")
        assert "保留" in res.tag
    finally:
        db.close()
