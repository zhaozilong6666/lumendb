"""CTE 物化：同一条语句内多次引用同一个 CTE，子计划只算一遍。

PostgreSQL 的 CTE 传统语义是物化一次（PG12 起才在安全时内联），本项目的
取舍跟它对齐：CTE 都是纯读，没有 random()/now()，物化不改变结果，只省重复计算。
"""

import pytest

from lumendb.engine.database import Database


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "db")
    yield database
    database.close()


def _setup(db):
    db.execute_one("CREATE TABLE t (a INT)")
    db.execute_one("INSERT INTO t VALUES (1), (2), (3)")


def _explain_lines(db, sql):
    return [row[0] for row in db.execute_one(sql).rows]


def test_cte_referenced_twice_executes_child_once(db):
    """两次引用同一个 CTE，底层 SeqScan 的 loops 应为 1。"""
    _setup(db)
    lines = _explain_lines(
        db,
        "EXPLAIN ANALYZE WITH c AS (SELECT a FROM t WHERE a > 1) "
        "SELECT x.a, y.a FROM c x, c y",
    )
    scans = [ln for ln in lines if "SeqScan t" in ln]
    assert len(scans) == 2  # 计划树里 CteScan 各挂一份 child
    assert all("loops=1" in ln for ln in scans), scans


def test_materialized_cte_result_unchanged(db):
    """物化不能改变结果：两次引用得到和未物化一致的行。"""
    _setup(db)
    rows = db.execute_one(
        "WITH c AS (SELECT a FROM t WHERE a > 1) "
        "SELECT x.a, y.a FROM c x, c y ORDER BY x.a, y.a"
    ).rows
    assert rows == [(2, 2), (2, 3), (3, 2), (3, 3)]


@pytest.mark.parametrize("hint", ["MATERIALIZED", "NOT MATERIALIZED"])
def test_cte_materialization_hint_accepted(db, hint):
    """DuckDB/PG 的 CTE 物化提示词不改变结果（差分对齐）。"""
    _setup(db)
    rows = db.execute_one(
        f"WITH c AS {hint} (SELECT a FROM t WHERE a > 1) "
        "SELECT a FROM c ORDER BY a"
    ).rows
    assert rows == [(2,), (3,)]


def test_cte_stray_not_rejected(db):
    """NOT 后面不是 MATERIALIZED 时不能吞掉关键字。"""
    with pytest.raises(Exception):
        db.execute_one("WITH c AS NOT (SELECT 1) SELECT * FROM c")


def test_cte_referenced_three_times(db):
    """三次引用也只算一遍。"""
    _setup(db)
    lines = _explain_lines(
        db,
        "EXPLAIN ANALYZE WITH c AS (SELECT a FROM t WHERE a > 1) "
        "SELECT x.a FROM c x, c y, c z",
    )
    scans = [ln for ln in lines if "SeqScan t" in ln]
    assert scans and all("loops=1" in ln for ln in scans), scans


def test_single_reference_still_correct(db):
    """只引用一次的 CTE 结果正常。"""
    _setup(db)
    assert db.execute_one(
        "WITH c AS (SELECT a FROM t WHERE a > 1) SELECT a FROM c ORDER BY a"
    ).rows == [(2,), (3,)]


def test_materialization_does_not_leak_across_statements(db):
    """同一名字的 CTE 在两条语句里内容不同，第二条不能命中第一条的物化缓存。"""
    _setup(db)
    first = db.execute_one(
        "WITH c AS (SELECT a FROM t WHERE a > 1) SELECT a FROM c ORDER BY a"
    ).rows
    db.execute_one("DELETE FROM t WHERE a = 2")
    second = db.execute_one(
        "WITH c AS (SELECT a FROM t WHERE a > 1) SELECT a FROM c ORDER BY a"
    ).rows
    assert first == [(2,), (3,)]
    assert second == [(3,)]


def test_recursive_cte_unaffected(db):
    """递归 CTE 走 _recursive_rows，不走物化缓存，行为不变。"""
    rows = db.execute_one(
        "WITH RECURSIVE c(n) AS ("
        "  SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 5"
        ") SELECT n FROM c ORDER BY n"
    ).rows
    assert rows == [(1,), (2,), (3,), (4,), (5,)]


def test_recursive_cte_referenced_twice_terminates(db):
    """递归定义里对自身的引用（每轮读不同工作表）不能被物化钉住。

    这个用例曾直接把递归逼到 10000 轮上限：递归体 FROM c 的占位节点若被
    按 id(child) 缓存，每轮都回放第一轮的工作表，递归再也不推进。
    """
    rows = db.execute_one(
        "WITH RECURSIVE c(n) AS ("
        "  SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 5"
        ") SELECT x.n FROM c x, c y ORDER BY x.n"
    ).rows
    # 两次引用各产出 5 行，交叉成 25 行，每行 n 各出现 5 次。
    assert len(rows) == 25
    assert rows == sorted(rows)
    assert [r[0] for r in rows].count(3) == 5


def test_cte_with_aggregation_materialized(db):
    """聚合 CTE 引用两次，聚合只算一遍（loops=1）。"""
    _setup(db)
    lines = _explain_lines(
        db,
        "EXPLAIN ANALYZE WITH s AS (SELECT COUNT(*) AS n FROM t) "
        "SELECT x.n, y.n FROM s x, s y",
    )
    agg = [ln for ln in lines if "Aggregate" in ln]
    assert agg and all("loops=1" in ln for ln in agg), agg


def test_nested_cte_shares_materialization(db):
    """后继 CTE 引用前驱、顶层又引用前驱：三者共享同一份物化。"""
    _setup(db)
    lines = _explain_lines(
        db,
        "EXPLAIN ANALYZE "
        "WITH a AS (SELECT a FROM t WHERE a > 1), "
        "b AS (SELECT a FROM a WHERE a < 3) "
        "SELECT x.a, y.a FROM a x, b y",
    )
    scans = [ln for ln in lines if "SeqScan t" in ln]
    # 计划树里 a 出现两次（顶层 + b 内部），两处 child 是同一对象、共享物化；
    # EXPLAIN 会各打印一份 describe，但物理扫描只有一次（两处都 loops=1）。
    assert len(scans) == 2
    assert all("loops=1" in ln for ln in scans), scans
    assert db.execute_one(
        "WITH a AS (SELECT a FROM t WHERE a > 1), "
        "b AS (SELECT a FROM a WHERE a < 3) "
        "SELECT x.a, y.a FROM a x, b y ORDER BY x.a"
    ).rows == [(2, 2), (3, 2)]
