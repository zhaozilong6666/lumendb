"""ORDER BY 前导列命中索引时省掉 Sort 节点。

索引按 B+ 树叶链升序输出，所以只要排序列正好是索引前导列、
全升序、单表无聚合，就不需要再排一遍。这里既测计划形状，
也测结果集，还测那些**必须保留 Sort** 的回退场景。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


def _plan(db: Database, sql: str) -> str:
    return "\n".join(row[0] for row in db.execute_one("EXPLAIN " + sql).rows)


def _rows(db: Database, sql: str):
    return list(db.execute_one(sql).rows)


def _seed(tmp_path):
    db = Database(tmp_path / "orderby")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, name TEXT)")
    for row in [
        (0, 3, 30, "c"),
        (1, 1, 10, "a"),
        (2, 2, 20, "b"),
        (3, 1, 40, "a"),
        (4, 2, 50, "b"),
    ]:
        db.execute_one(f"INSERT INTO t VALUES ({row[0]}, {row[1]}, {row[2]}, '{row[3]}')")
    db.execute_one("CREATE INDEX ix_a ON t (a)")
    db.execute_one("CREATE INDEX ix_ab ON t (a, b)")
    db.execute_one("CREATE INDEX ix_name ON t (name)")
    return db


def test_range_orderby_drops_sort(tmp_path):
    db = _seed(tmp_path)
    try:
        plan = _plan(db, "SELECT id FROM t WHERE a >= 1 ORDER BY a")
        assert "IndexRangeScan" in plan, plan
        assert "[order=1]" in plan, plan
        assert "\nSort" not in plan and not plan.startswith("Sort"), plan
        assert _rows(db, "SELECT id FROM t WHERE a >= 1 ORDER BY a") == [
            (1,), (3,), (2,), (4,), (0,),
        ]
    finally:
        db.close()


def test_lookup_orderby_drops_sort(tmp_path):
    db = _seed(tmp_path)
    try:
        plan = _plan(db, "SELECT id FROM t WHERE a = 1 ORDER BY a")
        assert "IndexScan" in plan, plan
        assert "[order=1]" in plan, plan
        assert "Sort" not in plan, plan
        assert _rows(db, "SELECT id FROM t WHERE a = 1 ORDER BY a") == [(1,), (3,)]
    finally:
        db.close()


def test_composite_orderby_drops_sort(tmp_path):
    db = _seed(tmp_path)
    try:
        plan = _plan(db, "SELECT id FROM t WHERE a = 1 AND b >= 10 ORDER BY a, b")
        assert "IndexRangeScan" in plan, plan
        assert "[order=2]" in plan, plan
        assert "Sort" not in plan, plan
        assert _rows(db, "SELECT id FROM t WHERE a = 1 AND b >= 10 ORDER BY a, b") == [
            (1,), (3,),
        ]
    finally:
        db.close()


def test_descending_orderby_keeps_sort(tmp_path):
    db = _seed(tmp_path)
    try:
        plan = _plan(db, "SELECT id FROM t WHERE a >= 1 ORDER BY a DESC")
        assert "Sort" in plan, plan
        assert "[order=" not in plan, plan
        assert _rows(db, "SELECT id FROM t WHERE a >= 1 ORDER BY a DESC") == [
            (0,), (2,), (4,), (1,), (3,),
        ]
    finally:
        db.close()


def test_non_prefix_orderby_keeps_sort(tmp_path):
    db = _seed(tmp_path)
    try:
        # 排序首列是 b，而索引前导列是 a -> 不能省 Sort
        plan = _plan(db, "SELECT id FROM t WHERE a = 1 ORDER BY b")
        assert "Sort" in plan, plan
        assert "[order=" not in plan, plan
        assert _rows(db, "SELECT id FROM t WHERE a = 1 ORDER BY b") == [(1,), (3,)]
    finally:
        db.close()


def test_orderby_expression_keeps_sort(tmp_path):
    db = _seed(tmp_path)
    try:
        plan = _plan(db, "SELECT id FROM t WHERE a >= 1 ORDER BY a + b")
        assert "Sort" in plan, plan
        assert "[order=" not in plan, plan
    finally:
        db.close()


def test_orderby_without_where_keeps_sort(tmp_path):
    db = _seed(tmp_path)
    try:
        # 没有 WHERE 时是 SeqScan，不携带索引键序 -> 保留 Sort
        plan = _plan(db, "SELECT id FROM t ORDER BY a")
        assert "Sort" in plan, plan
        assert "[order=" not in plan, plan
    finally:
        db.close()


def test_like_prefix_orderby_drops_sort(tmp_path):
    db = _seed(tmp_path)
    try:
        plan = _plan(db, "SELECT id FROM t WHERE name LIKE 'a%' ORDER BY name")
        assert "IndexRangeScan" in plan, plan
        assert "[order=1]" in plan, plan
        assert "Sort" not in plan, plan
    finally:
        db.close()
