"""JOIN ON 等值谓词纳入索引顾问 workload 统计的 oracle。

``SHOW INDEX SUGGESTIONS`` 此前只统计单表谓词（``WHERE col = 1``）；连接查询
的 ON 等值列（外键连接列是索引收益最大的场景之一）一直漏统计。oracle
三层：

1. 连接列被统计：``a JOIN b ON a.k = b.k`` 高频出现后，SHOW 对两侧 k 列
   都给出建议；
2. 建议可直接执行且查询结果不变（差分）；
3. 负向对照：无连接的纯单表查询不产生连接列建议（只统计真连接）。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE parent (id INT)")
    db.execute_one("CREATE TABLE child (pid INT, v INT)")
    batch = []
    for i in range(400):
        batch.append(f"({i}, {i % 5})")
        if len(batch) == 100:
            db.execute_one("INSERT INTO child VALUES " + ", ".join(batch))
            batch = []
    if batch:
        db.execute_one("INSERT INTO child VALUES " + ", ".join(batch))
    for i in range(400):
        db.execute_one(f"INSERT INTO parent VALUES ({i})")
    return db


def test_join_columns_get_suggestions():
    """连接查询高频后，连接列两侧都进入索引建议。"""
    db = _db()
    for _ in range(4):
        db.execute_one(
            "SELECT count(*) FROM child JOIN parent ON child.pid = parent.id"
        )
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR child")
    cols = {row[1] for row in res.rows}
    assert "pid" in cols
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR parent")
    cols = {row[1] for row in res.rows}
    assert "id" in cols


def test_join_suggestion_is_executable():
    """建议的 CREATE INDEX 可执行，且连接查询结果不变（差分）。"""
    db = _db()
    for _ in range(4):
        db.execute_one(
            "SELECT count(*) FROM child JOIN parent ON child.pid = parent.id"
        )
    before = tuple(
        db.execute_one(
            "SELECT count(*) FROM child JOIN parent ON child.pid = parent.id"
        ).rows
    )
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR child")
    sql = next(row[4] for row in res.rows if row[1] == "pid")
    db.execute_one(sql)
    after = tuple(
        db.execute_one(
            "SELECT count(*) FROM child JOIN parent ON child.pid = parent.id"
        ).rows
    )
    assert before == after == ((400,),)


def test_single_table_queries_do_not_tally_join_columns():
    """负向对照：纯单表等值查询不产生连接列统计（child.pid 不被建议）。"""
    db = _db()
    for _ in range(4):
        db.execute_one("SELECT * FROM child WHERE v = 3")
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR child")
    cols = {row[1] for row in res.rows}
    assert "pid" not in cols


def test_implicit_join_tallied():
    """隐式连接（逗号 FROM + WHERE 等值）同样计入连接列统计。"""
    db = _db()
    for _ in range(4):
        db.execute_one(
            "SELECT count(*) FROM child, parent WHERE child.pid = parent.id"
        )
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR child")
    cols = {row[1] for row in res.rows}
    assert "pid" in cols
