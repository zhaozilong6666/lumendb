"""ILIKE 大小写不敏感模式匹配（对齐 Stratum SQL 子集）。"""

from __future__ import annotations

from lumendb.engine.database import Database


def _seed(tmp_path):
    db = Database(tmp_path / "ilike")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)")
    for i, name in enumerate(
        ["alice", "ALICE", "Alina", "bob", "Bobby", "carol", "a%b", None]
    ):
        val = "NULL" if name is None else repr(name)
        db.execute_one(f"INSERT INTO t VALUES ({i}, {val})")
    db.execute_one("CREATE INDEX ix_name ON t (name)")
    return db


def _rows(db, sql):
    return list(db.execute_one(sql).rows)


def test_ilike_case_insensitive_and_like_case_sensitive(tmp_path):
    db = _seed(tmp_path)
    try:
        assert _rows(db, "SELECT id FROM t WHERE name ILIKE 'ali%' ORDER BY id") == [
            (0,),
            (1,),
            (2,),
        ]
        assert _rows(db, "SELECT id FROM t WHERE name LIKE 'ali%' ORDER BY id") == [(0,)]
        assert _rows(db, "SELECT id FROM t WHERE name NOT ILIKE 'ali%' ORDER BY id") == [
            (3,),
            (4,),
            (5,),
            (6,),
        ]
        assert _rows(db, "SELECT id FROM t WHERE name ILIKE '%BOB%' ORDER BY id") == [
            (3,),
            (4,),
        ]
    finally:
        db.close()


def test_ilike_escape_and_null(tmp_path):
    db = _seed(tmp_path)
    try:
        assert _rows(db, "SELECT id FROM t WHERE name ILIKE 'a!%%' ESCAPE '!'") == [(6,)]
        assert _rows(db, "SELECT id FROM t WHERE name ILIKE NULL") == []
        assert _rows(db, "SELECT id FROM t WHERE name NOT ILIKE NULL") == []
    finally:
        db.close()


def test_ilike_does_not_take_case_sensitive_index_prefix(tmp_path):
    """大小写不敏感语义不能走大小写敏感的 B+ 树前缀范围扫描。"""
    db = _seed(tmp_path)
    try:
        plan = "\n".join(
            row[0] for row in db.execute_one("EXPLAIN SELECT id FROM t WHERE name ILIKE 'ali%'").rows
        )
        assert "LIKE 前缀谓词命中索引" not in plan, plan
        assert _rows(db, "SELECT id FROM t WHERE name ILIKE 'ali%' ORDER BY id") == [
            (0,),
            (1,),
            (2,),
        ]
    finally:
        db.close()


def test_ilike_ast_render_roundtrip():
    from lumendb.sql.parser import parse_sql

    assert parse_sql("SELECT * FROM t WHERE name ILIKE 'a%'")[0].select.where.render() == "name ILIKE 'a%'"
    assert (
        parse_sql("SELECT * FROM t WHERE name NOT ILIKE 'a%'")[0].select.where.render()
        == "name NOT ILIKE 'a%'"
    )
