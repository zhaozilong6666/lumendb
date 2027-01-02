"""CAPTURE WORKLOAD ... HOLDOUT oracle（训练/留出集划分防调优过拟合）。

"Breaking It Down: An In-depth Study of Index Advisors"（PVLDB 17(12)）
指出索引顾问必须在未见语句上评估，否则会过拟合调优时的 workload。LumenDB
按语句文本 SHA-256 首字节做确定性 70/30 划分：相同语句总落同一侧，训练/留出
两集不重不漏，留出集可直接喂给 ``TUNE INDEXES ... VERIFY`` 与 ``REPLAY``。
oracle 五层：

1. 划分不重不漏，行数与 tag 一致；
2. 同一语句重复出现始终落在同一侧（内容哈希而非位置）；
3. 跨库/跨次捕获结果完全一致（确定性）；
4. 留出集语句不进入训练信号（`_workload`），VERIFY 在未见语句上评估；
5. 留出集可直接与 REPLAY REPORT/BASELINE 组合 A/B。
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _sqls(path: Path) -> list[str]:
    return [
        json.loads(line)["sql"]
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def _db_with_queries(tmp_path, queries: list[str]) -> Database:
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    for i in range(2000):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 50})")
    db.executor._workload_log.clear()  # 只捕获本次业务查询，不夹带建表 INSERT
    for sql in queries:
        db.execute_one(sql)
    return db


def test_holdout_split_is_disjoint_and_complete(tmp_path):
    """训练 ∪ 留出 = 原 workload，二者不相交。"""
    queries = [f"SELECT * FROM t WHERE id = {i}" for i in range(60)]
    queries += [f"SELECT * FROM t WHERE v = {i % 50}" for i in range(40)]
    db = _db_with_queries(tmp_path, queries)
    try:
        train, test = tmp_path / "train.jsonl", tmp_path / "test.jsonl"
        res = db.execute_one(
            f"CAPTURE WORKLOAD TO '{train}' HOLDOUT '{test}'"
        )
        a, b = _sqls(train), _sqls(test)
        assert len(res.rows) == 2
        assert res.rows[0][1] == len(a) and res.rows[1][1] == len(b)
        assert len(a) + len(b) == len(queries)
        assert not (set(a) & set(b))
        assert set(a) | set(b) == set(queries)
        assert "训练" in res.tag and "留出" in res.tag
    finally:
        db.close()


def test_holdout_assignment_depends_only_on_sql_text(tmp_path):
    """相同语句多次执行总落同一侧；不同 DB 上重放捕获划分完全一致。"""
    queries = ["SELECT * FROM t WHERE id = 7"] * 5 + [
        f"SELECT * FROM t WHERE id = {i}" for i in range(30)
    ]
    dbs = []
    for suffix in ("a", "b"):
        path = tmp_path / suffix
        db = _db_with_queries(path, queries)
        train, test = path / "train.jsonl", path / "test.jsonl"
        db.execute_one(f"CAPTURE WORKLOAD TO '{train}' HOLDOUT '{test}'")
        dbs.append((train, test))
        db.close()
    assert _sqls(dbs[0][0]) == _sqls(dbs[1][0])
    assert _sqls(dbs[0][1]) == _sqls(dbs[1][1])
    first = "SELECT * FROM t WHERE id = 7"
    assert all(
        first in _sqls(train) for train, _test in dbs
    ) or all(
        first in _sqls(test) for _train, test in dbs
    )


def test_holdout_workload_evaluates_unseen_statements(tmp_path):
    """留出集语句不参与训练信号，TUNE VERIFY 在未见语句上评估代价。"""
    train, test = tmp_path / "train.jsonl", tmp_path / "test.jsonl"
    train_sqls = [f"SELECT * FROM t WHERE id = {i}" for i in range(4)]
    test_sqls = [
        "SELECT * FROM t WHERE id = 777",
        "SELECT * FROM t WHERE v = 7",
    ]
    db = _db_with_queries(tmp_path, train_sqls + test_sqls)
    try:
        # 确定性哈希划分已知：验证 train/test 所有语句都不重复即可
        res = db.execute_one(f"CAPTURE WORKLOAD TO '{train}' HOLDOUT '{test}'")
        assert len(_sqls(train)) + len(_sqls(test)) == len(train_sqls + test_sqls)
        # 只把训练集语句送回执行以重建顾问信号；留出集保持未见
        db.executor._workload.clear()
        for sql in _sqls(train):
            db.execute_one(sql)
        db.execute_one("ANALYZE t")
        rep = tmp_path / "rep.jsonl"
        v = db.execute_one(f"TUNE INDEXES VERIFY '{test}' REPORT '{rep}'")
        assert "保留" in v.tag or "退化已回滚" in v.tag
        entries = [
            json.loads(line) for line in rep.read_text(encoding="utf-8").splitlines()
        ]
        assert len(entries) == len(_sqls(test))
        # 留出集可与 REPLAY BASELINE 组合
        before = tmp_path / "before.jsonl"
        db.execute_one(f"REPLAY WORKLOAD FROM '{test}' REPORT '{before}'")
        after = db.execute_one(
            f"REPLAY WORKLOAD FROM '{test}' BASELINE '{before}'"
        )
        assert all(row[1] == "ok" for row in after.rows)
    finally:
        db.close()


def test_holdout_by_template_prevents_shape_leakage(tmp_path):
    """BY TEMPLATE：同形状不同字面量不跨训练/留出集，评估未见查询形状。"""
    queries = [f"SELECT * FROM t WHERE id = {i}" for i in range(30)]
    queries += [f"SELECT * FROM t WHERE v = {i}" for i in range(30)]
    db = _db_with_queries(tmp_path, queries)
    try:
        train, test = tmp_path / "train.jsonl", tmp_path / "test.jsonl"
        res = db.execute_one(
            f"CAPTURE WORKLOAD TO '{train}' HOLDOUT '{test}' BY TEMPLATE"
        )
        assert "按模板" in res.tag
        a, b = _sqls(train), _sqls(test)
        assert len(a) + len(b) == len(queries)
        assert not (set(a) & set(b))
        assert set(a) | set(b) == set(queries)
        for tmpl in ("WHERE ID =", "WHERE V ="):
            in_a = [s for s in a if tmpl in s.upper()]
            in_b = [s for s in b if tmpl in s.upper()]
            assert not (in_a and in_b), tmpl
    finally:
        db.close()


def test_default_holdout_may_split_same_template(tmp_path):
    """负向对照：默认按语句文本哈希时同模板的字面量会跨集（可能泄漏形状）。"""
    queries = [f"SELECT * FROM t WHERE id = {i}" for i in range(30)]
    db = _db_with_queries(tmp_path, queries)
    try:
        train, test = tmp_path / "train.jsonl", tmp_path / "test.jsonl"
        res = db.execute_one(f"CAPTURE WORKLOAD TO '{train}' HOLDOUT '{test}'")
        assert "按模板" not in res.tag
        a, b = _sqls(train), _sqls(test)
        assert a and b
    finally:
        db.close()
