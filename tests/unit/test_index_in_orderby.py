"""IN 列表索引查找的 ORDER BY 消除排序：命中、回退与顺序正确性。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


def _plan(db: Database, sql: str) -> str:
    return "\n".join(row[0] for row in db.execute_one("EXPLAIN " + sql).rows)


def _last_commit(db: Database) -> int:
    return db.txns.commit_log()[-1][1]


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "in_orderby")
    database.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)")
    for i in range(1, 11):
        database.execute_one(f"INSERT INTO t VALUES ({i}, {i % 3}, {i})")
    database.execute_one("CREATE INDEX idx_a ON t(a)")
    yield database
    database.close()


def test_in_orderby_drops_sort(db):
    sql = "SELECT a FROM t WHERE a IN (1, 2) ORDER BY a"
    plan = _plan(db, sql)
    assert "IndexScan t [idx_a(a) IN 1 | 2] [order=1]" in plan, plan
    assert "\n  Sort" not in plan and not plan.startswith("Sort"), plan
    assert [row[0] for row in db.execute_one(sql).rows] == [1, 1, 1, 1, 2, 2, 2]


def test_keys_sorted_in_plan_and_output(db):
    # 书写顺序是 2 | 1，命中消除排序后计划展示与产出都按升序。
    sql = "SELECT a FROM t WHERE a IN (2, 1) ORDER BY a"
    plan = _plan(db, sql)
    assert "IndexScan t [idx_a(a) IN 1 | 2] [order=1]" in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [1, 1, 1, 1, 2, 2, 2]


def test_projection_other_than_sort_column(db):
    # 排序列不在投影里时编译隐藏列；消除后仍按索引键序产出。
    sql = "SELECT id FROM t WHERE a IN (1, 2) ORDER BY a"
    plan = _plan(db, sql)
    assert "[order=1]" in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [1, 4, 7, 10, 2, 5, 8]


def test_or_equalities_orderby_drops_sort(db):
    sql = "SELECT a FROM t WHERE a = 2 OR a = 1 ORDER BY a"
    plan = _plan(db, sql)
    assert "IN 1 | 2] [order=1]" in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [1, 1, 1, 1, 2, 2, 2]


def test_desc_orderby_drops_sort(db):
    # IN 是内存点查，降序只是一次 sorted(reverse=True)，不必碰 B+ 树反向链。
    sql = "SELECT a FROM t WHERE a IN (1, 2) ORDER BY a DESC"
    plan = _plan(db, sql)
    assert "IN 2 | 1] [order=1 DESC]" in plan, plan
    assert "Sort" not in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [2, 2, 2, 1, 1, 1, 1]


def test_desc_written_order_normalized(db):
    # 书写顺序与排序方向无关：命中消除后统一按降序展示与产出。
    sql = "SELECT a FROM t WHERE a IN (2, 1) ORDER BY a DESC"
    plan = _plan(db, sql)
    assert "IN 2 | 1] [order=1 DESC]" in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [2, 2, 2, 1, 1, 1, 1]


def test_desc_projection_other_than_sort_column(db):
    # 排序列不在投影里时编译隐藏列；降序消除后仍按索引键反向产出。
    sql = "SELECT id FROM t WHERE a IN (1, 2) ORDER BY a DESC"
    plan = _plan(db, sql)
    assert "[order=1 DESC]" in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [2, 5, 8, 1, 4, 7, 10]


def test_or_equalities_desc_drops_sort(db):
    sql = "SELECT a FROM t WHERE a = 1 OR a = 2 ORDER BY a DESC"
    plan = _plan(db, sql)
    assert "IN 2 | 1] [order=1 DESC]" in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [2, 2, 2, 1, 1, 1, 1]


def test_mixed_direction_keeps_sort(db):
    # 全同向才可消除：a 升、id 降混合时保留 Sort。
    sql = "SELECT a FROM t WHERE a IN (1, 2) ORDER BY a, id DESC"
    plan = _plan(db, sql)
    assert "[order=" not in plan, plan
    assert "Sort" in plan, plan


def test_single_value_lookup_desc_keeps_sort(db):
    # 单值点查依赖 B+ 树前向链，降序反向遍历需动 crabbing 协议，暂保留 Sort。
    sql = "SELECT a FROM t WHERE a = 1 ORDER BY a DESC"
    plan = _plan(db, sql)
    assert "[order=" not in plan, plan
    assert "Sort" in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [1, 1, 1, 1]


def test_duplicate_keys_still_deduped(db):
    plan = _plan(db, "SELECT a FROM t WHERE a IN (2, 1, 2) ORDER BY a")
    assert "IN 1 | 2]" in plan, plan
    assert "（2 次点查）" in plan, plan


def test_distinct_drops_sort(db):
    # DISTINCT 的流式去重保序，索引序在去重后仍成立，不必再排序。
    sql = "SELECT DISTINCT a FROM t WHERE a IN (1, 2) ORDER BY a"
    plan = _plan(db, sql)
    assert "IN 1 | 2] [order=1]" in plan, plan
    assert "Sort" not in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [1, 2]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT a FROM t WHERE a IN (1, 2) ORDER BY a, id",
        "SELECT a FROM t WHERE a IN (1, 2) ORDER BY b",
    ],
)
def test_unsupported_shapes_keep_sort(db, sql):
    plan = _plan(db, sql)
    assert "[order=" not in plan, plan
    assert "Sort" in plan, plan


def test_no_orderby_keeps_source_order(db):
    # 无 ORDER BY 时不排序，维持书写顺序（既有契约）。
    sql = "SELECT a FROM t WHERE a IN (2, 1)"
    plan = _plan(db, sql)
    assert "IN 2 | 1]" in plan, plan
    assert "[order=" not in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [2, 2, 2, 1, 1, 1, 1]


def test_with_ties_still_outputs_tied_rows(db):
    # 顶层 LIMIT ... WITH TIES 的 tie 键来自排序键，消除 Sort 后仍正确。
    sql = "SELECT a FROM t WHERE a IN (1, 2) ORDER BY a FETCH FIRST 1 ROW WITH TIES"
    plan = _plan(db, sql)
    assert "[order=1]" in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [1, 1, 1, 1]


def test_as_of_snapshot(db):
    # 快照里同时存在 a=1 与 a=9，才能验到多键的升序输出。
    db.execute_one("INSERT INTO t VALUES (11, 9, 11)")
    insert_lsn = _last_commit(db)
    db.execute_one("UPDATE t SET a = 8 WHERE id = 11")  # 快照之后改动
    sql = f"SELECT a FROM t AS OF SYSTEM TIME LSN {insert_lsn} WHERE a IN (9, 1) ORDER BY a"
    plan = _plan(db, sql)
    assert "[order=1]" in plan, plan
    assert "AS OF LSN" in plan, plan
    assert "IN 1 | 9]" in plan, plan  # 展示也按升序
    rows = db.execute_one(sql).rows
    assert [row[0] for row in rows] == [1, 1, 1, 1, 9]


def test_dropped_index_falls_back_to_sorted_scan(db):
    # 计划生成后索引被删：退化成全表扫描 + Sort，顺序仍正确。
    sql = "SELECT a FROM t WHERE a IN (1, 2) ORDER BY a"
    db.execute_one("DROP INDEX idx_a")
    plan = _plan(db, sql)
    assert "IndexScan" not in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [1, 1, 1, 1, 2, 2, 2]
