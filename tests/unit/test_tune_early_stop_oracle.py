"""TUNE INDEXES ... VERIFY BUDGET TOLERANCE oracle（Esc 式早停校验）。

Esc（VLDB 2025）指出 what-if 收益递减后继续评估候选是浪费：给定容忍度 ε，
边际收益低于首轮收益的 ε 倍即提前停止。LumenDB 在贪心 BUDGET 循环里实现
该判据，并通过 Result.notice 报告早停轮次与未评估候选数。oracle 三层：

1. TOLERANCE=0 跑满预算，两个候选都落地；
2. TOLERANCE=0.2 在收益陡降处早停，只建最高收益索引并给出 notice；
3. 负容忍度明确语法拒绝。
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


def test_tolerance_zero_runs_full_budget(tmp_path):
    """ε=0 不做早停，预算内两个正收益候选都建出。"""
    db = _db(tmp_path)
    try:
        for _ in range(10):
            db.execute_one("SELECT * FROM t WHERE id = 7")
        for _ in range(2):
            db.execute_one("SELECT * FROM t WHERE v = 1999")
        db.execute_one("ANALYZE t")
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, ["SELECT * FROM t WHERE id = 7"] * 10 +
                        ["SELECT * FROM t WHERE v = 1999"])
        res = db.execute_one(f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 2 TOLERANCE 0")
        assert {"ix_t_id", "ix_t_v"} <= set(db.catalog.get_table("t").indexes)
        assert res.notice is None or "Esc 早停" not in res.notice
    finally:
        db.close()


def test_tolerance_stops_at_diminishing_return(tmp_path):
    """ε=0.2 时第 2 轮边际收益不足首轮 20%，提前停止且 notice 可核查。"""
    db = _db(tmp_path)
    try:
        for _ in range(10):
            db.execute_one("SELECT * FROM t WHERE id = 7")
        for _ in range(2):
            db.execute_one("SELECT * FROM t WHERE v = 1999")
        db.execute_one("ANALYZE t")
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, ["SELECT * FROM t WHERE id = 7"] * 10 +
                        ["SELECT * FROM t WHERE v = 1999"])
        res = db.execute_one(
            f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 2 TOLERANCE 0.2"
        )
        idxs = db.catalog.get_table("t").indexes
        assert "ix_t_id" in idxs and "ix_t_v" not in idxs
        assert res.notice and "Esc 早停" in res.notice
        assert "tolerance=0.2" in res.notice
        assert "保留" in res.tag
    finally:
        db.close()


def test_negative_tolerance_rejected(tmp_path):
    """负容忍度在解析阶段拒绝。"""
    db = _db(tmp_path)
    try:
        wl = tmp_path / "wl.jsonl"
        _write_workload(wl, ["SELECT * FROM t WHERE id = 7"])
        with pytest.raises(SQLSyntaxError, match="TOLERANCE 之后期望非负小数"):
            db.execute_one(
                f"TUNE INDEXES FOR t VERIFY '{wl}' BUDGET 2 TOLERANCE -0.1"
            )
    finally:
        db.close()
