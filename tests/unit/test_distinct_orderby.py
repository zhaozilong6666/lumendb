"""DISTINCT 查询的 ORDER BY 消除排序：流式去重保序，索引有序时省掉 Sort。

Distinct 算子按输入顺序 yield 每个去重键的首行，删掉后续重复行不会改变
剩余行的相对顺序。因此只要底层索引已经按 ORDER BY 键有序，DISTINCT 的
输出也必然有序，顶层 Sort 可以安全省掉。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


def _plan(db: Database, sql: str) -> str:
    return "\n".join(row[0] for row in db.execute_one("EXPLAIN " + sql).rows)


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "distinct_orderby")
    database.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)")
    for i in range(1, 11):
        database.execute_one(f"INSERT INTO t VALUES ({i}, {i % 3}, {i})")
    database.execute_one("CREATE INDEX idx_a ON t(a)")
    yield database
    database.close()


def test_range_scan_distinct_drops_sort(db):
    sql = "SELECT DISTINCT a FROM t WHERE a > 0 ORDER BY a"
    plan = _plan(db, sql)
    assert "IndexRangeScan t [idx_a(a)]" in plan, plan
    assert "[order=1]" in plan, plan
    assert "Sort" not in plan, plan
    assert [r[0] for r in db.execute_one(sql).rows] == [1, 2]


def test_in_lookup_distinct_drops_sort(db):
    sql = "SELECT DISTINCT a FROM t WHERE a IN (2, 1) ORDER BY a"
    plan = _plan(db, sql)
    assert "[order=1]" in plan, plan
    assert "Sort" not in plan, plan
    assert [r[0] for r in db.execute_one(sql).rows] == [1, 2]


def test_in_lookup_distinct_desc_drops_sort(db):
    sql = "SELECT DISTINCT a FROM t WHERE a IN (1, 2) ORDER BY a DESC"
    plan = _plan(db, sql)
    assert "[order=1 DESC]" in plan, plan
    assert "Sort" not in plan, plan
    assert [r[0] for r in db.execute_one(sql).rows] == [2, 1]


def test_distinct_multi_column_keeps_order(db):
    # 去重键 (a,b) 比排序键宽：流式去重保序，输出仍按 a 升序。
    sql = "SELECT DISTINCT a, b FROM t WHERE a IN (1, 2) ORDER BY a"
    plan = _plan(db, sql)
    assert "[order=1]" in plan, plan
    assert "Sort" not in plan, plan
    assert [tuple(r) for r in db.execute_one(sql).rows] == [
        (1, 1),
        (1, 4),
        (1, 7),
        (1, 10),
        (2, 2),
        (2, 5),
        (2, 8),
    ]


def test_range_desc_keeps_sort(db):
    # 范围扫描降序要 B+ 树反向遍历（动 crabbing），仍保留 Sort。
    sql = "SELECT DISTINCT a FROM t WHERE a > 0 ORDER BY a DESC"
    plan = _plan(db, sql)
    assert "[order=" not in plan, plan
    assert "Sort" in plan, plan
    assert [r[0] for r in db.execute_one(sql).rows] == [2, 1]


def test_sort_column_not_index_prefix_keeps_sort(db):
    sql = "SELECT DISTINCT a FROM t WHERE a IN (1, 2) ORDER BY b"
    plan = _plan(db, sql)
    assert "[order=" not in plan, plan
    assert "Sort" in plan, plan


def test_multiple_sort_columns_keep_sort(db):
    sql = "SELECT DISTINCT a, b FROM t WHERE a IN (1, 2) ORDER BY a, b DESC"
    plan = _plan(db, sql)
    assert "[order=" not in plan, plan
    assert "Sort" in plan, plan


def test_no_where_keeps_sort(db):
    # 无 WHERE 走 SeqScan，索引序不可用。
    sql = "SELECT DISTINCT a FROM t ORDER BY a"
    plan = _plan(db, sql)
    assert "Sort" in plan, plan
    assert [r[0] for r in db.execute_one(sql).rows] == [0, 1, 2]


def test_aggregate_distinct_drops_sort(db):
    # DISTINCT 包在聚合外：GROUP BY a 每组已唯一，DISTINCT 冗余且保序，
    # 聚合消除排序后可一路省掉 Sort。
    sql = "SELECT DISTINCT a, COUNT(*) FROM t WHERE a > 0 GROUP BY a ORDER BY a"
    plan = _plan(db, sql)
    assert "[order=1]" in plan, plan
    assert "Sort" not in plan, plan
    assert [tuple(r) for r in db.execute_one(sql).rows] == [(1, 4), (2, 3)]


def test_limit_after_distinct(db):
    sql = "SELECT DISTINCT a FROM t WHERE a > 0 ORDER BY a LIMIT 1"
    plan = _plan(db, sql)
    assert "Sort" not in plan, plan
    assert [r[0] for r in db.execute_one(sql).rows] == [1]


def test_with_ties_uses_order_key_not_distinct_key(db):
    # tie 键来自 ORDER BY 键 a（不是 DISTINCT 键 (a,b)）：fixture 里 a=1 有
    # 4 行 (b=1,4,7,10)，前 3 行的 boundary=(1,)，第 4 行 (1,10) 同 a 值应
    # 放行；若 tie 键误用 DISTINCT 键 (a,b) 则不会放行，正好区分两种语义。
    sql = (
        "SELECT DISTINCT a, b FROM t WHERE a IN (1, 2) "
        "ORDER BY a FETCH FIRST 3 ROWS WITH TIES"
    )
    plan = _plan(db, sql)
    assert "with ties" in plan, plan
    assert "Sort" not in plan, plan
    assert [tuple(r) for r in db.execute_one(sql).rows] == [
        (1, 1),
        (1, 4),
        (1, 7),
        (1, 10),
    ]
