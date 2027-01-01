"""CAPTURE/REPLAY WORKLOAD oracle（索引顾问的评估方法论）。

workload capture/replay 是索引顾问 A/B 评估的标准方法（"Breaking It Down"
VLDB 2024 的 advisor benchmark 范式）：执行期记录真实查询/DML 文本，
REPLAY 在调优前后重放同一批语句，量化 TUNE/索引/聚集的真实收益。
oracle 五层：

1. capture：执行过的查询/DML 进 workload 文件；
2. 噪声过滤：SHOW/EXPLAIN/事务控制不进日志；
3. replay：重放同一批语句，数据状态被复现；
4. 容错：坏语句报 error 不中断整批重放；
5. A/B 闭环：capture → TUNE → replay 全流程。
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    for i in range(200):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 7})")
    return db


def test_capture_writes_workload_file():
    """执行过的查询/DML 进 workload 文件（JSONL）。"""
    db = _db()
    path = Path(tempfile.mkdtemp()) / "wl.jsonl"
    db.execute_one("SELECT * FROM t WHERE id = 5")
    db.execute_one("UPDATE t SET v = v + 1 WHERE id = 5")
    res = db.execute_one(f"CAPTURE WORKLOAD TO '{path}'")
    # _db() 的 200 条 INSERT 也在日志里：至少含 SELECT 与 UPDATE
    assert res.rows[0][1] >= 2
    lines = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert all("sql" in entry for entry in lines)
    assert any("SELECT * FROM t WHERE id = 5" in entry["sql"] for entry in lines)
    assert any("UPDATE t SET v = v + 1 WHERE id = 5" in entry["sql"] for entry in lines)


def test_capture_filters_noise():
    """SHOW/EXPLAIN/事务控制不进日志（重放它们没有意义）。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT)")
    db.execute_one("SHOW TABLES")
    db.execute_one("EXPLAIN SELECT * FROM t")
    db.execute_one("BEGIN")
    db.execute_one("COMMIT")
    path = Path(tempfile.mkdtemp()) / "wl.jsonl"
    res = db.execute_one(f"CAPTURE WORKLOAD TO '{path}'")
    assert res.rows[0][1] == 0
    assert not path.exists() or path.read_text(encoding="utf-8") == ""


def test_replay_reproduces_data_state():
    """重放同一批语句：UPDATE 被重放后数据状态一致（差分）。"""
    db = _db()
    path = Path(tempfile.mkdtemp()) / "wl.jsonl"
    db.execute_one("UPDATE t SET v = 100 WHERE id = 5")
    db.execute_one(f"CAPTURE WORKLOAD TO '{path}'")
    # 撤销重放前的改动：删行重建，重放应复现 v=100
    db.execute_one("DELETE FROM t WHERE id = 5")
    db.execute_one("INSERT INTO t VALUES (5, 0)")
    res = db.execute_one(f"REPLAY WORKLOAD FROM '{path}'")
    assert res.rows[0][1] == "ok"
    row = db.execute_one("SELECT v FROM t WHERE id = 5").rows[0]
    assert row[0] == 100


def test_replay_reports_errors_without_interrupting():
    """坏语句报 error 不中断整批重放。"""
    db = _db()
    path = Path(tempfile.mkdtemp()) / "wl.jsonl"
    path.write_text(
        json.dumps({"sql": "SELECT * FROM t WHERE id = 1"}) + "\n"
        + json.dumps({"sql": "SELECT * FROM no_such_table"}) + "\n"
        + json.dumps({"sql": "SELECT count(*) FROM t"}) + "\n",
        encoding="utf-8",
    )
    res = db.execute_one(f"REPLAY WORKLOAD FROM '{path}'")
    statuses = [row[1] for row in res.rows]
    assert statuses == ["ok", "error: TableNotFoundError", "ok"]
    assert "error 1" in res.tag


def test_ab_loop_capture_tune_replay():
    """A/B 闭环：capture → TUNE 建索引 → replay 全程可用。"""
    db = _db()
    for _ in range(4):
        db.execute_one("SELECT * FROM t WHERE id = 9")
    path = Path(tempfile.mkdtemp()) / "wl.jsonl"
    db.execute_one(f"CAPTURE WORKLOAD TO '{path}'")
    db.execute_one("ANALYZE t")
    db.execute_one("TUNE INDEXES FOR t")
    res = db.execute_one(f"REPLAY WORKLOAD FROM '{path}'")
    assert all(row[1] == "ok" for row in res.rows)
    assert "error 0" in res.tag
