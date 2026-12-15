"""``col LIKE 'prefix%'`` 走 B+ 树前缀范围扫描。

索引路径只是加速，语义仍要与 Filter 完全一致；因此这里既测计划形状，
也测结果集，还测那些**必须退回** Filter 的模式形状。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


def _plan(db: Database, sql: str) -> str:
    return "\n".join(row[0] for row in db.execute_one("EXPLAIN " + sql).rows)


def _rows(db: Database, sql: str):
    return list(db.execute_one(sql).rows)


def _seed(tmp_path):
    db = Database(tmp_path / "like")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
    for i, name in enumerate(
        ["alice", "alina", "bob", "bobby", "carol", "ALICE", "amy", "ann", "a", None]
    ):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {('NULL' if name is None else repr(name))})")
    db.execute_one("CREATE INDEX ix_name ON t (name)")
    return db


def test_like_prefix_uses_index_and_returns_same_rows(tmp_path):
    db = _seed(tmp_path)
    try:
        plan = _plan(db, "SELECT id FROM t WHERE name LIKE 'ali%'")
        assert "IndexRangeScan t [ix_name(name)]" in plan, plan
        assert "LIKE 'ali'%" in plan, plan
        assert "LIKE 前缀谓词命中索引" in plan, plan
        assert "代价 index≈" in plan and "< seq≈" in plan, plan
        assert _rows(db, "SELECT id FROM t WHERE name LIKE 'ali%' ORDER BY id") == [
            (0,),
            (1,),
        ]
    finally:
        db.close()


def test_like_prefix_bound_excludes_neighbouring_prefix(tmp_path):
    """上界取字符串后继，不能把 ``am%`` 之外的高位前缀也扫进来。"""
    db = _seed(tmp_path)
    try:
        plan = _plan(db, "SELECT id FROM t WHERE name LIKE 'al%'")
        assert "IndexRangeScan" in plan, plan
        got = _rows(db, "SELECT id FROM t WHERE name LIKE 'al%' ORDER BY id")
        assert got == [(0,), (1,)], got
        # am% 不应命中 alice/alina
        am = _rows(db, "SELECT id FROM t WHERE name LIKE 'am%' ORDER BY id")
        assert am == [(6,)], am
    finally:
        db.close()


def test_like_exact_prefix_without_wildcard_falls_back(tmp_path):
    db = _seed(tmp_path)
    try:
        plan = _plan(db, "SELECT id FROM t WHERE name LIKE 'alice'")
        assert "IndexRangeScan" not in plan, plan
        assert _rows(db, "SELECT id FROM t WHERE name LIKE 'alice' ORDER BY id") == [(0,)]
    finally:
        db.close()


@pytest.mark.parametrize(
    "predicate",
    [
        "name NOT LIKE 'ali%'",
        "name LIKE '%lice'",
        "name LIKE 'a_i%'",
        "name LIKE '%'",
        "name LIKE ''",
    ],
)
def test_like_shapes_that_must_fall_back(tmp_path, predicate):
    db = _seed(tmp_path)
    try:
        plan = _plan(db, f"SELECT id FROM t WHERE {predicate}")
        assert "IndexRangeScan" not in plan, (predicate, plan)
    finally:
        db.close()


def test_like_with_escape_falls_back(tmp_path):
    db = Database(tmp_path / "like_escape")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        db.execute_one("INSERT INTO t VALUES (1, '100%off'), (2, '100xoff')")
        db.execute_one("CREATE INDEX ix_name ON t (name)")
        plan = _plan(db, "SELECT id FROM t WHERE name LIKE '100!%%' ESCAPE '!'")
        assert "IndexRangeScan" not in plan, plan
        assert _rows(db, "SELECT id FROM t WHERE name LIKE '100!%%' ESCAPE '!'") == [(1,)]
    finally:
        db.close()


def test_like_on_non_string_column_falls_back(tmp_path):
    db = Database(tmp_path / "like_numeric")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        db.execute_one("INSERT INTO t VALUES (1, 100), (2, 200)")
        db.execute_one("CREATE INDEX ix_v ON t (v)")
        plan = _plan(db, "SELECT id FROM t WHERE v LIKE '1%'")
        assert "IndexRangeScan" not in plan, plan
        assert _rows(db, "SELECT id FROM t WHERE v LIKE '1%' ORDER BY id") == [(1,)]
    finally:
        db.close()


def test_like_without_index_falls_back(tmp_path):
    db = Database(tmp_path / "like_noindex")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        db.execute_one("INSERT INTO t VALUES (1, 'alice'), (2, 'bob')")
        plan = _plan(db, "SELECT id FROM t WHERE name LIKE 'ali%'")
        assert "IndexRangeScan" not in plan, plan
        assert _rows(db, "SELECT id FROM t WHERE name LIKE 'ali%'") == [(1,)]
    finally:
        db.close()


def test_like_stale_index_entry_is_rechecked(tmp_path):
    db = _seed(tmp_path)
    try:
        db.execute_one("UPDATE t SET name = 'zzz' WHERE id = 0")
        got = _rows(db, "SELECT id FROM t WHERE name LIKE 'ali%' ORDER BY id")
        assert got == [(1,)], got
    finally:
        db.close()


def test_like_after_index_drop_falls_back_to_seqscan(tmp_path):
    db = _seed(tmp_path)
    try:
        db.execute_one("DROP INDEX ix_name")
        plan = _plan(db, "SELECT id FROM t WHERE name LIKE 'ali%'")
        assert "IndexRangeScan" not in plan, plan
        assert _rows(db, "SELECT id FROM t WHERE name LIKE 'ali%' ORDER BY id") == [(0,), (1,)]
    finally:
        db.close()


def test_like_prefix_broad_match_yields_to_seqscan(tmp_path):
    """命中面接近全表时，索引让位给顺序扫描。"""
    db = Database(tmp_path / "like_broad")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        for i in range(2000):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 'a{i}')")
        db.execute_one("CREATE INDEX ix_name ON t (name)")
        db.execute_one("ANALYZE t")
        plan = _plan(db, "SELECT id FROM t WHERE name LIKE 'a%'")
        assert "IndexRangeScan" not in plan, plan
        assert "选顺序扫描" in plan or "SeqScan" in plan, plan
    finally:
        db.close()


def test_like_prefix_unicode_successor_carry(tmp_path):
    """末位码点进位：前缀 ``z\\uffff`` 的上界应进位到 ``{`` 一带。"""
    db = Database(tmp_path / "like_unicode")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
        u = chr(0xFFFF)
        db.execute_one(f"INSERT INTO t VALUES (1, 'z{u}x'), (2, 'z{u}y'), (3, 'zzz')")
        db.execute_one("CREATE INDEX ix_name ON t (name)")
        plan = _plan(db, f"SELECT id FROM t WHERE name LIKE 'z{u}%'")
        assert "IndexRangeScan" in plan, plan
        got = _rows(db, f"SELECT id FROM t WHERE name LIKE 'z{u}%' ORDER BY id")
        assert got == [(1,), (2,)], got
    finally:
        db.close()
