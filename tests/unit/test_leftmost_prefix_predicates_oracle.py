"""复合索引最左前缀谓词 oracle（IN / 范围 / LIKE 前缀 + 列别名）。

仅有 ``(k, v)`` 复合索引时，单列 ``k IN (...)``、``k > ...``、``k LIKE 'p%'``
仍可走 B+ 树最左前缀定位；先关索引取基线结果，建索引后逐行比对并核验计划。
"""

from __future__ import annotations

from pathlib import Path

from lumendb.engine.database import Database


def _db(tmp_path: Path) -> Database:
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE t (id INT, k INT, v INT, name VARCHAR(32))")
    db.execute_one(
        "INSERT INTO t VALUES "
        + ", ".join(
            f"({i}, {i % 50}, {i}, 'user{i % 100:03d}')" for i in range(2000)
        )
    )
    return db


def _baseline(db: Database, sql: str):
    """建索引前执行一次，取顺序扫描结果作逐行对照基线。"""
    return db.execute_one(sql).rows


def test_in_list_uses_composite_leftmost_prefix(tmp_path):
    db = _db(tmp_path)
    try:
        sql = "SELECT * FROM t WHERE k IN (7, 9, 11)"
        expected = _baseline(db, sql)
        db.execute_one("CREATE INDEX ix_t_k_v ON t (k, v)")
        db.execute_one("ANALYZE t")
        assert sorted(db.execute_one(sql).rows) == sorted(expected)
        plan = "\n".join(r[0] for r in db.execute_one("EXPLAIN " + sql).rows)
        assert "ix_t_k_v" in plan
    finally:
        db.close()


def test_range_uses_composite_leftmost_prefix(tmp_path):
    db = _db(tmp_path)
    try:
        sql = "SELECT * FROM t WHERE k > 30 AND k <= 33"
        expected = _baseline(db, sql)
        db.execute_one("CREATE INDEX ix_t_k_v ON t (k, v)")
        db.execute_one("ANALYZE t")
        assert sorted(db.execute_one(sql).rows) == sorted(expected)
        plan = "\n".join(r[0] for r in db.execute_one("EXPLAIN " + sql).rows)
        assert "ix_t_k_v" in plan
    finally:
        db.close()


def test_like_prefix_uses_composite_leftmost_prefix(tmp_path):
    db = _db(tmp_path)
    try:
        sql = "SELECT * FROM t WHERE name LIKE 'user01%'"
        expected = _baseline(db, sql)
        db.execute_one("CREATE INDEX ix_t_name_v ON t (name, v)")
        db.execute_one("ANALYZE t")
        # 字符串区间统计按 min/max 粗估，EXPLAIN ANALYZE 反馈提供真实选择性
        db.execute_one("EXPLAIN ANALYZE " + sql)
        assert sorted(db.execute_one(sql).rows) == sorted(expected)
        plan = "\n".join(r[0] for r in db.execute_one("EXPLAIN " + sql).rows)
        assert "ix_t_name_v" in plan
    finally:
        db.close()


def test_column_alias_resolves_base_column_for_prefix_lookup(tmp_path):
    db = _db(tmp_path)
    try:
        sql = "SELECT x.code FROM t AS x(code, xid, xv, xname) WHERE x.code = 7"
        expected = _baseline(db, "SELECT id FROM t WHERE id = 7")
        db.execute_one("CREATE INDEX ix_t_id_v ON t (id, v)")
        db.execute_one("ANALYZE t")
        assert sorted(db.execute_one(sql).rows) == sorted(expected)
        plan = "\n".join(r[0] for r in db.execute_one("EXPLAIN " + sql).rows)
        assert "ix_t_id_v" in plan
    finally:
        db.close()
