"""增量排序 oracle（Join&Sort DP / PostgreSQL Incremental Sort）。

索引已保证 ORDER BY 的升序前缀时，只对相同前缀的分组内部排序，避免全表重排；
方向与 NULL 序不匹配时退回普通 Sort，结果始终与全排序一致。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


@pytest.fixture
def sorted_db(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (a INT, b INT, c INT)")
        vals = ", ".join(
            f"({i % 100}, {i % 7}, {(i * 37) % 19})" for i in range(3000)
        )
        db.execute_one("INSERT INTO t VALUES " + vals)
        db.execute_one("ANALYZE t")
        yield db
    finally:
        db.close()


def _plan(db, sql):
    return "\n".join(str(r[0]) for r in db.execute_one("EXPLAIN " + sql).rows)


def _rows(db, sql):
    return [tuple(r) for r in db.execute_one(sql).rows]


def test_incremental_sort_matches_full_sort(sorted_db):
    db = sorted_db
    sql = "SELECT a, b, c FROM t WHERE a = 3 ORDER BY a, b, c"
    baseline = sorted(_rows(db, sql), key=lambda r: (r[0], r[1], r[2]))

    db.execute_one("CREATE INDEX ix_t_a_b ON t (a, b)")
    plan = _plan(db, sql)
    assert "IncrementalSort (presorted=2, 3 keys)" in plan
    assert "\nSort (" not in plan
    assert _rows(db, sql) == baseline

    db.execute_one("DROP INDEX ix_t_a_b")
    db.execute_one("CREATE INDEX ix_t_a ON t (a)")
    assert "IncrementalSort (presorted=1, 3 keys)" in _plan(db, sql)
    assert _rows(db, sql) == baseline


def test_direction_mismatch_uses_full_sort(sorted_db):
    db = sorted_db
    db.execute_one("CREATE INDEX ix_t_a_b ON t (a, b)")
    sql = "SELECT a, b, c FROM t WHERE a = 3 ORDER BY a DESC, b, c"
    assert "IncrementalSort" not in _plan(db, sql)
    baseline = sorted(_rows(db, sql), key=lambda r: (-r[0], r[1], r[2]))
    assert _rows(db, sql) == baseline
