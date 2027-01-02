"""Grace 分区落盘哈希连接 oracle（Metis / Saving Private Hash Join）。

超大 build 侧不再整表驻留内存：双侧按同一键哈希分区落盘，逐分区载入 build
桶匹配。对 INNER / LEFT / 反向 build / 复合键 / NULL 键，结果必须与内存哈希连接一致。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


@pytest.fixture
def joined_db(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE l (id INT, k INT, v TEXT)")
        db.execute_one("CREATE TABLE r (id INT, k INT, v TEXT)")
        lvals = ", ".join(
            f"({i}, {'NULL' if i % 17 == 0 else i % 29}, 'v{i % 7}')"
            for i in range(120)
        )
        rvals = ", ".join(
            f"({i}, {'NULL' if i % 13 == 0 else i % 23}, 'v{i % 7}')"
            for i in range(110)
        )
        db.execute_one("INSERT INTO l VALUES " + lvals)
        db.execute_one("INSERT INTO r VALUES " + rvals)
        yield db
    finally:
        db.close()


def _sorted_rows(db, sql):
    return sorted(tuple(str(c) for c in row) for row in db.execute_one(sql).rows)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT l.id, r.id FROM l JOIN r ON l.k = r.k",
        "SELECT l.id, r.id FROM l LEFT JOIN r ON l.k = r.k",
        "SELECT l.id, r.id FROM l JOIN r ON l.k = r.k AND l.v = r.v",
        "SELECT l.id, r.id FROM l LEFT JOIN r ON l.k = r.k AND l.v = r.v",
    ],
)
def test_spilled_join_matches_in_memory(joined_db, sql):
    db = joined_db
    db.executor._hash_spill_threshold = 100000
    expected = _sorted_rows(db, sql)
    assert db.executor._hash_spill_events == 0

    db.executor._hash_spill_threshold = 3
    actual = _sorted_rows(db, sql)
    assert actual == expected
    assert db.executor._hash_spill_events > 0


def test_explain_analyze_reports_spill(joined_db):
    db = joined_db
    db.executor._hash_spill_threshold = 3
    plan = "\n".join(
        str(r[0])
        for r in db.execute_one(
            "EXPLAIN ANALYZE SELECT l.id, r.id FROM l JOIN r ON l.k = r.k"
        ).rows
    )
    assert "Grace hash join" in plan
    assert db.executor._hash_spill_events == 1
