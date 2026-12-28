"""UPSERT 同语句冲突键基数 oracle：对齐 PostgreSQL 的 ON CONFLICT DO UPDATE 约束。

PostgreSQL 禁止同一条 INSERT 的多个候选行重复命中同一个冲突目标
（``ON CONFLICT DO UPDATE command cannot affect row a second time``），
无论目标是表里原有行还是本语句刚插入的行。DuckDB 对此静默取第一条候选，
因此该分歧单列为回归断言；共同子集（冲突键互异）仍与 DuckDB 逐步差分。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database
from lumendb.errors import ConstraintViolationError

from test_duckdb_differential_oracle import _lit, _lum, _duck, _rows_for

TABLE = "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)"
SELECT = "SELECT id, a, b, s FROM t ORDER BY id"


def _setup(rng, indexed):
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumendb")
    duck = duckdb.connect(str(root / "duckdb"))
    lum.execute_one(TABLE)
    duck.execute(TABLE)
    for row in _rows_for(rng, 12, True):
        lit = ", ".join(_lit(v) for v in row)
        lum.execute_one(f"INSERT INTO t VALUES ({lit})")
        duck.execute(f"INSERT INTO t VALUES ({lit})")
    if indexed:
        lum.execute_one("CREATE INDEX ix_t_a ON t (a)")
        lum.execute_one("ANALYZE t")
    return lum, duck


def _snapshot(lum, duck):
    return _lum(lum, SELECT), _duck(duck, SELECT)


@pytest.mark.parametrize("indexed", [False, True], ids=["unindexed", "indexed"])
@pytest.mark.parametrize(
    "kind",
    [
        "values_existing",
        "select_existing",
        "values_new",
        "where_skip",
        "do_nothing",
    ],
)
def test_duplicate_conflict_target(indexed, kind):
    """重复命中同一冲突键必须拒绝且保持语句级原子性；跳过类语义与 DuckDB 对齐。"""
    rng = random.Random(47000 + indexed * 10 + len(kind))
    lum, duck = _setup(rng, indexed)
    try:
        before = _snapshot(lum, duck)
        if kind == "values_existing":
            sql = (
                "INSERT INTO t VALUES (2, 99, 99, 'dup'), (2, 7, 7, 'dup2') "
                "ON CONFLICT (id) DO UPDATE SET b = excluded.b RETURNING id, b"
            )
        elif kind == "select_existing":
            sql = (
                "INSERT INTO t SELECT 2, 99, 99, 'dup' UNION ALL SELECT 2, 7, 7, 'dup2' "
                "ON CONFLICT (id) DO UPDATE SET b = excluded.b RETURNING id, b"
            )
        elif kind == "values_new":
            sql = (
                "INSERT INTO t VALUES (900, 1, 1, 'a'), (900, 2, 2, 'b') "
                "ON CONFLICT (id) DO UPDATE SET b = excluded.b RETURNING id, b"
            )
        elif kind == "where_skip":
            sql = (
                "INSERT INTO t VALUES (2, 99, 99, 'dup'), (2, 7, 7, 'dup2') "
                "ON CONFLICT (id) DO UPDATE SET b = excluded.b WHERE t.a > 100 RETURNING id, b"
            )
        else:
            sql = (
                "INSERT INTO t VALUES (2, 99, 99, 'dup'), (2, 7, 7, 'dup2') "
                "ON CONFLICT (id) DO NOTHING RETURNING id, b"
            )
        if kind in {"values_existing", "select_existing", "values_new"}:
            with pytest.raises(ConstraintViolationError, match="重复影响同一行"):
                lum.execute_one(sql)
            assert _snapshot(lum, duck) == before
        else:
            assert _lum(lum, sql) == _duck(duck, sql)
            assert _snapshot(lum, duck) == before
    finally:
        lum.close()
        duck.close()


def _upsert_for(rng, seed, step):
    """生成同语句内冲突键互异的 UPSERT，落在 LumenDB 与 DuckDB 的共同子集内。"""
    existing = [row[0] for row in _rows_for(rng, 12, True)]
    pool = list(dict.fromkeys(existing + [900 + seed * 20 + step + i for i in range(3)]))
    keys = rng.sample(pool, k=rng.choice([1, 2, 3]))
    action = rng.choice(["update", "update_where", "nothing"])
    returning = " RETURNING id, a, b, s" if rng.random() < 0.5 else ""
    rows = []
    for key in keys:
        vals = (
            key,
            rng.choice([None, -2, 0, 3]),
            rng.choice([None, -1, 2, 5]),
            rng.choice([None, "abc1", "xyz"]),
        )
        rows.append("(" + ", ".join(_lit(v) for v in vals) + ")")
    conflict = "ON CONFLICT (id) " + (
        "DO NOTHING" if action == "nothing" else
        "DO UPDATE SET a = excluded.a, b = COALESCE(t.b, 0) + excluded.b, "
        "s = CONCAT(t.s, excluded.s)"
    )
    if action == "update_where":
        conflict += " WHERE t.a IS NOT NULL"
    return f"INSERT INTO t VALUES {', '.join(rows)} {conflict}{returning}"


@pytest.mark.parametrize("txn", [False, True], ids=["autocommit", "txn"])
@pytest.mark.parametrize("seed", list(range(30)))
def test_upsert_matches_duckdb(seed, txn):
    """随机 UPSERT 序列（含 RETURNING、索引路径与事务回滚）逐步与 DuckDB 比对。"""
    rng = random.Random(seed + 97000)
    lum, duck = _setup(rng, indexed=(seed % 2 == 0))
    try:
        if txn:
            lum.execute_one("BEGIN")
            duck.execute("BEGIN")
        for step in range(8):
            if txn and step == 4:
                lum.execute_one("ROLLBACK")
                duck.execute("ROLLBACK")
                lum.execute_one("BEGIN")
                duck.execute("BEGIN")
            sql = _upsert_for(rng, seed, step)
            lr, dr = _lum(lum, sql), _duck(duck, sql)
            assert lr[0] == dr[0] == "ok", (sql, lr, dr)
            if "RETURNING" in sql:
                assert sorted(lr[1], key=repr) == sorted(dr[1], key=repr), sql
            assert _snapshot(lum, duck)[0] == _snapshot(lum, duck)[1], sql
        if txn:
            lum.execute_one("COMMIT")
            duck.execute("COMMIT")
            assert _snapshot(lum, duck)[0] == _snapshot(lum, duck)[1]
    finally:
        lum.close()
        duck.close()
