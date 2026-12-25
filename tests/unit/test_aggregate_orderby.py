"""GROUP BY 聚合的 ORDER BY 消除排序：分组键已由索引有序时省掉 Sort。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


def _plan(db: Database, sql: str) -> str:
    return "\n".join(row[0] for row in db.execute_one("EXPLAIN " + sql).rows)


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "agg_orderby")
    database.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)")
    for i in range(1, 11):
        database.execute_one(f"INSERT INTO t VALUES ({i}, {i % 3}, {i})")
    database.execute_one("CREATE INDEX idx_a ON t(a)")
    database.execute_one("CREATE INDEX idx_ab ON t(a, b)")
    database.execute_one("ANALYZE")
    yield database
    database.close()


def test_groupby_orderby_drops_sort(db):
    sql = "SELECT a, COUNT(*) FROM t WHERE a IN (1, 2) GROUP BY a ORDER BY a"
    plan = _plan(db, sql)
    assert "[order=1]" in plan, plan
    assert "\n  Sort" not in plan and not plan.startswith("Sort"), plan
    assert [tuple(r) for r in db.execute_one(sql).rows] == [(1, 4), (2, 3)]


def test_groupby_in_lookup_drops_sort(db):
    # WHERE a IN (...) 走多次点查，键按升序产出，组序同样有序。
    sql = "SELECT a, COUNT(*) FROM t WHERE a IN (1, 2) GROUP BY a ORDER BY a"
    plan = _plan(db, sql)
    assert "[order=1]" in plan, plan
    assert not plan.startswith("Sort"), plan
    assert [tuple(r) for r in db.execute_one(sql).rows] == [(1, 4), (2, 3)]


def test_groupby_sort_column_not_projected(db):
    # 排序列不在 SELECT 投影里（只投影 COUNT），仍靠 GROUP BY 键识别。
    sql = "SELECT COUNT(*) FROM t WHERE a IN (1, 2) GROUP BY a ORDER BY a"
    plan = _plan(db, sql)
    assert "[order=1]" in plan, plan
    assert not plan.startswith("Sort"), plan
    assert [tuple(r) for r in db.execute_one(sql).rows] == [(4,), (3,)]


def test_having_keeps_elimination(db):
    # HAVING 在 Aggregate 与 Project 之间插了 Filter，仍保序可消除。
    sql = "SELECT a, COUNT(*) FROM t WHERE a IN (1, 2) GROUP BY a HAVING COUNT(*) > 2 ORDER BY a"
    plan = _plan(db, sql)
    assert "[order=1]" in plan, plan
    assert not plan.startswith("Sort"), plan
    assert [tuple(r) for r in db.execute_one(sql).rows] == [(1, 4), (2, 3)]


def test_no_where_keeps_sort(db):
    # 无 WHERE 走全表扫描，索引键序未参与，保留 Sort。
    sql = "SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY a"
    plan = _plan(db, sql)
    assert "Sort" in plan, plan
    assert [tuple(r) for r in db.execute_one(sql).rows] == [(0, 3), (1, 4), (2, 3)]


def test_groupby_desc_keeps_sort(db):
    # 范围扫描降序要动 B+ 树反向遍历，保留 Sort。
    sql = "SELECT a, COUNT(*) FROM t WHERE a > 0 GROUP BY a ORDER BY a DESC"
    plan = _plan(db, sql)
    assert "Sort" in plan, plan
    assert [tuple(r) for r in db.execute_one(sql).rows] == [(2, 3), (1, 4)]


def test_orderby_aggregate_keeps_sort(db):
    # ORDER BY 聚合函数结果，与索引键序无关，保留 Sort。
    sql = "SELECT a, COUNT(*) FROM t WHERE a > 0 GROUP BY a ORDER BY COUNT(*)"
    plan = _plan(db, sql)
    assert "Sort" in plan, plan


def test_groupby_expr_keeps_sort(db):
    # GROUP BY 表达式不是简单列引用，无法与索引前导列对应，保留 Sort。
    sql = "SELECT a % 2 AS p, COUNT(*) FROM t WHERE a > 0 GROUP BY a % 2 ORDER BY p"
    plan = _plan(db, sql)
    assert "Sort" in plan, plan


def test_groupby_multi_key_partial_order_keeps_sort(db):
    # GROUP BY a,b 但只 ORDER BY a：分组输出含 b 维度，不消除。
    sql = "SELECT a, b, COUNT(*) FROM t WHERE a > 0 GROUP BY a, b ORDER BY a"
    plan = _plan(db, sql)
    assert "Sort" in plan, plan


def test_groupby_multi_key_full_order_drops_sort(db):
    # 复合索引 (a,b) 覆盖 GROUP BY a,b 与 ORDER BY a,b，消除 Sort。
    sql = "SELECT a, b, COUNT(*) FROM t WHERE a = 1 AND b > 0 GROUP BY a, b ORDER BY a, b"
    plan = _plan(db, sql)
    assert "[order=2]" in plan, plan
    assert not plan.startswith("Sort"), plan
    rows = [tuple(r) for r in db.execute_one(sql).rows]
    assert rows == [(1, 1, 1), (1, 4, 1), (1, 7, 1), (1, 10, 1)]
