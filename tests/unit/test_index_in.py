"""同列 IN 列表 / OR 等值链的一次索引查找：命中、去重与退回规则。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


def _plan(db: Database, sql: str) -> str:
    return "\n".join(row[0] for row in db.execute_one("EXPLAIN " + sql).rows)


def _last_commit(db: Database) -> int:
    return db.txns.commit_log()[-1][1]


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "in_list")
    database.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)")
    for i in range(1, 11):
        database.execute_one(f"INSERT INTO t VALUES ({i}, {i % 3}, {i})")
    database.execute_one("CREATE INDEX idx_a ON t(a)")
    yield database
    database.close()


def test_in_list_uses_index_and_returns_union(db):
    sql = "SELECT id FROM t WHERE a IN (1, 2) ORDER BY id"
    plan = _plan(db, sql)
    assert "IndexScan t [idx_a(a) IN 1 | 2]" in plan, plan
    assert "代价 index≈" in plan, plan
    assert "（2 次点查）" in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [1, 2, 4, 5, 7, 8, 10]


def test_or_equalities_use_index(db):
    sql = "SELECT id FROM t WHERE a = 1 OR a = 2 ORDER BY id"
    plan = _plan(db, sql)
    assert "IndexScan t [idx_a(a) IN 1 | 2]" in plan, plan
    assert [row[0] for row in db.execute_one(sql).rows] == [1, 2, 4, 5, 7, 8, 10]


def test_nested_or_keeps_source_order(db):
    plan = _plan(db, "SELECT id FROM t WHERE (a = 1 OR a = 2) OR a = 0")
    assert "IndexScan t [idx_a(a) IN 1 | 2 | 0]" in plan, plan


def test_duplicate_keys_are_deduped(db):
    plan = _plan(db, "SELECT id FROM t WHERE a IN (1, 1, 2)")
    assert "IN 1 | 2]" in plan, plan
    assert "（2 次点查）" in plan, plan
    assert [row[0] for row in db.execute_one(
        "SELECT id FROM t WHERE a IN (1, 1, 2) ORDER BY id"
    ).rows] == [1, 2, 4, 5, 7, 8, 10]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id FROM t WHERE a IN (NULL, 1)",
        "SELECT id FROM t WHERE a NOT IN (1, 2)",
        "SELECT id FROM t WHERE a = 1 OR a = 2 OR id = 3",
        "SELECT id FROM t WHERE a = 1 OR b = 2",
        "SELECT id FROM t WHERE a IN (1, 2) AND b > 3",
    ],
)
def test_unsupported_shapes_fall_back_to_filter(db, sql):
    assert "IndexScan" not in _plan(db, sql), _plan(db, sql)


def test_null_and_not_in_still_return_correct_rows(db):
    assert [row[0] for row in db.execute_one(
        "SELECT id FROM t WHERE a IN (NULL, 1) ORDER BY id"
    ).rows] == [1, 4, 7, 10]
    assert [row[0] for row in db.execute_one(
        "SELECT id FROM t WHERE a NOT IN (1, 2) ORDER BY id"
    ).rows] == [3, 6, 9]


def test_as_of_snapshot(db):
    db.execute_one("INSERT INTO t VALUES (11, 1, 11)")
    insert_lsn = _last_commit(db)
    db.execute_one("UPDATE t SET a = 9 WHERE id = 1")
    plan = _plan(
        db, f"SELECT id FROM t AS OF SYSTEM TIME LSN {insert_lsn} WHERE a IN (1, 9)"
    )
    assert "IndexScan t [idx_a(a) IN 1 | 9]" in plan, plan
    assert "AS OF LSN" in plan, plan
    rows = db.execute_one(
        f"SELECT id FROM t AS OF SYSTEM TIME LSN {insert_lsn} "
        "WHERE a IN (1, 9) ORDER BY id"
    ).rows
    assert [row[0] for row in rows] == [1, 4, 7, 10, 11]


def test_stale_index_entry_is_rechecked(db):
    # 旧索引项 (a=1 → rid=1) 仍在，但堆里 id=1 已是 a=9：必须按新键命中。
    db.execute_one("UPDATE t SET a = 9 WHERE id = 1")
    rows = db.execute_one("SELECT id FROM t WHERE a IN (1, 9) ORDER BY id").rows
    assert [row[0] for row in rows] == [1, 4, 7, 10]
    # 旧键不该再返回这一行。
    assert [row[0] for row in db.execute_one(
        "SELECT id FROM t WHERE a IN (1) ORDER BY id"
    ).rows] == [4, 7, 10]


def test_dropped_index_falls_back_to_full_scan(db):
    plan = _plan(db, "SELECT id FROM t WHERE a IN (1, 2)")
    assert "IndexScan" in plan, plan
    db.execute_one("DROP INDEX idx_a")
    plan = _plan(db, "SELECT id FROM t WHERE a IN (1, 2)")
    assert "IndexScan" not in plan, plan
    assert [row[0] for row in db.execute_one(
        "SELECT id FROM t WHERE a IN (1, 2) ORDER BY id"
    ).rows] == [1, 2, 4, 5, 7, 8, 10]


def test_large_in_list_loses_cost_comparison(db):
    values = ", ".join(str(i) for i in range(1, 21))
    plan = _plan(db, f"SELECT id FROM t WHERE a IN ({values})")
    assert "IndexScan" not in plan, plan
