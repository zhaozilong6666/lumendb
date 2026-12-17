"""同列多个 AND 范围条件合并成单个索引区间。

此前 ``a > 20 AND a < 30`` 整条 WHERE 不是"单一范围条件"，索引路径识别不了，
退回全表扫描 + Filter。这里把同一列上的 ``> >= < <= BETWEEN`` 约束取交集
（max 下界 / min 上界）合并成一个 B+ 树区间，仍由上层 Filter 复核完整谓词。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


def _plan(db: Database, sql: str) -> str:
    return "\n".join(row[0] for row in db.execute_one("EXPLAIN " + sql).rows)


def _rows(db: Database, sql: str) -> list[tuple]:
    return [tuple(r) for r in db.execute_one(sql).rows]


@pytest.fixture()
def db(tmp_path):
    database = Database(tmp_path / "range_merge")
    try:
        database.execute_one(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)"
        )
        for i in range(1, 101):
            database.execute_one(f"INSERT INTO t VALUES ({i}, {i}, {i % 7})")
        database.execute_one("CREATE INDEX ix_a ON t (a)")
        database.execute_one("ANALYZE t")
        yield database
    finally:
        database.close()


# ---- 正例：合并后走索引区间 ----

def test_two_exclusive_bounds_merge(db):
    sql = "SELECT id FROM t WHERE a > 20 AND a < 30"
    plan = _plan(db, sql)
    assert "IndexRangeScan t [ix_a(a)]" in plan, plan
    assert "(20, 30)" in plan, plan
    assert _rows(db, sql) == [(i,) for i in range(21, 30)]


def test_two_inclusive_bounds_merge(db):
    sql = "SELECT id FROM t WHERE a >= 20 AND a <= 30"
    plan = _plan(db, sql)
    assert "[20, 30]" in plan, plan
    assert _rows(db, sql) == [(i,) for i in range(20, 31)]


def test_mixed_inclusivity_takes_tightest(db):
    # max 下界来自 >=25（含），min 上界来自 <=35（含）；>20 与 <40 被收紧丢弃。
    sql = "SELECT id FROM t WHERE a > 20 AND a >= 25 AND a < 40 AND a <= 35"
    plan = _plan(db, sql)
    assert "IndexRangeScan t [ix_a(a)] [25, 35]" in plan, plan
    assert _rows(db, sql) == [(i,) for i in range(25, 36)]


def test_between_merges_with_comparison(db):
    # BETWEEN 20 AND 30 给 [20,30]，再与 >=25 取交集 → [25,30]。
    sql = "SELECT id FROM t WHERE a BETWEEN 20 AND 30 AND a >= 25"
    plan = _plan(db, sql)
    assert "[25, 30]" in plan, plan
    assert _rows(db, sql) == [(i,) for i in range(25, 31)]


def test_literal_on_left(db):
    sql = "SELECT id FROM t WHERE 20 < a AND a < 30"
    plan = _plan(db, sql)
    assert "(20, 30)" in plan, plan
    assert _rows(db, sql) == [(i,) for i in range(21, 30)]


def test_merged_range_eliminates_sort(db):
    # 合并后的索引区间按键序输出，ORDER BY a 仍可省掉 Sort。
    sql = "SELECT a FROM t WHERE a > 20 AND a < 30 ORDER BY a"
    plan = _plan(db, sql)
    assert "[order=1]" in plan, plan
    assert "Sort" not in plan, plan
    assert _rows(db, sql) == [(i,) for i in range(21, 30)]


# ---- 反例：不该合并，退回原有路径，结果仍正确 ----

def test_mixed_columns_not_merged(db):
    sql = "SELECT id FROM t WHERE a > 20 AND b = 3"
    plan = _plan(db, sql)
    assert "IndexRangeScan t [ix_a(a)]" not in plan, plan
    assert "WHERE 谓词过滤" in plan, plan
    assert _rows(db, sql)


def test_extra_predicate_not_merged(db):
    sql = "SELECT id FROM t WHERE a > 20 AND a < 30 AND b = 3"
    plan = _plan(db, sql)
    assert "IndexRangeScan t [ix_a(a)]" not in plan, plan
    assert _rows(db, sql)


def test_null_bound_not_merged(db):
    sql = "SELECT id FROM t WHERE a > 20 AND a < NULL"
    plan = _plan(db, sql)
    assert "IndexRangeScan t [ix_a(a)]" not in plan, plan
    assert _rows(db, sql) == []


def test_or_not_merged(db):
    sql = "SELECT id FROM t WHERE a > 20 OR a < 10"
    plan = _plan(db, sql)
    assert "IndexRangeScan t [ix_a(a)]" not in plan, plan
    assert len(_rows(db, sql)) == 89  # 80 (a>20) + 9 (a<10)，无交集


def test_not_between_not_merged(db):
    sql = "SELECT id FROM t WHERE a NOT BETWEEN 20 AND 30"
    plan = _plan(db, sql)
    assert "IndexRangeScan t [ix_a(a)]" not in plan, plan
    assert len(_rows(db, sql)) == 89  # 100 - 11 (20..30 含端点)


# ---- 正确性护栏：矛盾区间与随机差分 ----

def test_contradictory_bounds_return_empty(db):
    assert _rows(db, "SELECT id FROM t WHERE a > 30 AND a < 20") == []
    assert _rows(db, "SELECT id FROM t WHERE a >= 25 AND a <= 25 AND a > 25") == []


def test_merged_range_matches_full_scan(db):
    """有索引的合并区间与强制全表扫描的结果必须逐行一致。"""
    rng = __import__("random").Random(20261217)
    # 关掉索引无法直接做到，改为对同一列用等价的 OR/逐行 Python 过滤对照。
    all_rows = _rows(db, "SELECT id, a FROM t")
    for _ in range(40):
        lo = rng.randint(1, 100)
        hi = rng.randint(1, 100)
        for lop, hop in ((">", "<"), (">=", "<="), (">", "<="), (">=", "<")):
            sql = f"SELECT id FROM t WHERE a {lop} {lo} AND a {hop} {hi}"
            got = _rows(db, sql)
            expected = [
                (rid,)
                for rid, a in all_rows
                if (a > lo if lop == ">" else a >= lo)
                and (a < hi if hop == "<" else a <= hi)
            ]
            assert got == expected, (sql, got[:3], expected[:3])
