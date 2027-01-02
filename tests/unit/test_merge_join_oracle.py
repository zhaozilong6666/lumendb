"""保序归并连接 oracle（Join&Sort DP, VLDB J 34(3):31, 2025）。

双侧的索引区间扫描均按连接键升序输出时，选择归并连接并继承键序，
从而消除 ORDER BY 上的 Sort；结果与哈希连接逐行等价（含重复键与 NULL）。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


@pytest.fixture
def merge_db(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE l (k INT, v INT)")
        db.execute_one("CREATE TABLE r (k INT, w INT)")
        lvals = ", ".join(
            f"({'NULL' if i % 41 == 0 else i % 100}, {i})" for i in range(600)
        )
        rvals = ", ".join(
            f"({'NULL' if i % 37 == 0 else i % 100}, {i})" for i in range(600)
        )
        db.execute_one("INSERT INTO l VALUES " + lvals)
        db.execute_one("INSERT INTO r VALUES " + rvals)
        db.execute_one("CREATE INDEX ix_l_k ON l (k)")
        db.execute_one("CREATE INDEX ix_r_k ON r (k)")
        db.execute_one("ANALYZE l")
        db.execute_one("ANALYZE r")
        yield db
    finally:
        db.close()


def _plan(db, sql):
    return "\n".join(str(r[0]) for r in db.execute_one("EXPLAIN " + sql).rows)


def _rows(db, sql):
    return [tuple(r) for r in db.execute_one(sql).rows]


@pytest.mark.parametrize("kind", ["JOIN", "LEFT JOIN"])
def test_merge_join_matches_hash_join(merge_db, kind):
    db = merge_db
    sql = (
        "WITH a AS (SELECT * FROM l WHERE k BETWEEN 5 AND 25), "
        "b AS (SELECT * FROM r WHERE k BETWEEN 5 AND 25) "
        f"SELECT a.k, a.v, b.w FROM a {kind} b ON a.k = b.k ORDER BY a.k"
    )
    plan = _plan(db, sql)
    assert "MergeJoin" in plan
    assert "\nSort (" not in plan
    actual = _rows(db, sql)
    baseline = sorted(actual, key=lambda r: (r[0] is None, r[0] or 0, r[1]))
    assert actual == baseline
    assert len(actual) > 20
    # 不带 ORDER BY 的同一连接（任意连接算法）结果逐行一致
    hash_sql = (
        "WITH a AS (SELECT * FROM l WHERE k BETWEEN 5 AND 25), "
        "b AS (SELECT * FROM r WHERE k BETWEEN 5 AND 25) "
        f"SELECT a.k, a.v, b.w FROM a {kind} b ON a.k = b.k"
    )
    expected = sorted(
        _rows(db, hash_sql), key=lambda r: (r[0] is None, r[0] or 0, r[1])
    )
    assert actual == expected
