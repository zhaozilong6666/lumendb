"""LumenDB vs DuckDB 跨 DBMS DML/事务差分 oracle（独立 C++ 参照实现）。"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database
from lumendb.errors import LumenError

from test_duckdb_differential_oracle import _lit, _lum, _duck, _rows_for

PREDS = [
    "a > 3", "a IS NULL", "b IS NOT NULL", "s LIKE 'a%'", "a IS DISTINCT FROM b",
    "a % 2 = 0 OR b IS NULL", "NOT (a > 2)", "LENGTH(s) > 2", "a IN (1, 3, 5)",
]
SETS = [
    "a = a + b", "a = CASE WHEN b IS NULL THEN -1 ELSE b END", "b = COALESCE(b, a)",
    "s = CONCAT(s, CAST(a AS TEXT))", "a = a * 2 - 3", "b = ABS(a - b)",
    "s = NULL", "a = 0",
]
SELECT = "SELECT id, a, b, s FROM t ORDER BY id"


def _setup(rng, indexed):
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumendb")
    duck = duckdb.connect(str(root / "duckdb"))
    ddl = "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)"
    lum.execute_one(ddl)
    duck.execute(ddl)
    for row in _rows_for(rng, 12, True):
        lit = ", ".join(_lit(v) for v in row)
        lum.execute_one(f"INSERT INTO t VALUES ({lit})")
        duck.execute(f"INSERT INTO t VALUES ({lit})")
    if indexed:
        lum.execute_one("CREATE INDEX ix_t_a ON t (a)")
        lum.execute_one("ANALYZE t")
    return lum, duck


def _exec_dml(lum, duck, dml):
    try:
        lum.execute_one(dml)
        le = None
    except LumenError as exc:
        le = (type(exc).__name__, str(exc))
    except Exception as exc:
        le = ("CRASH", type(exc).__name__, str(exc))
    try:
        duck.execute(dml)
        de = None
    except Exception as exc:
        de = (type(exc).__name__, str(exc))
    assert bool(le) == bool(de), (dml, le, de)
    return le


def _dml_for(rng, seed, step):
    r = rng.random()
    if r < 0.45:
        return f"UPDATE t SET {rng.choice(SETS)} WHERE {rng.choice(PREDS)}"
    if r < 0.8:
        return f"DELETE FROM t WHERE {rng.choice(PREDS)}"
    nid = 2000 + seed * 20 + step
    vals = (nid, rng.choice([None, -2, 0, 1, 3]), rng.choice([None, -1, 2, 4]), rng.choice([None, "abc1", "XYZ"]))
    return "INSERT INTO t VALUES (" + ", ".join(_lit(v) for v in vals) + ")"


@pytest.mark.parametrize("txn", [False, True], ids=["autocommit", "txn"])
@pytest.mark.parametrize("seed", list(range(40)))
def test_dml_matches_duckdb(seed, txn):
    """随机 DML 序列（含索引路径与事务回滚）逐步与 DuckDB 比对全表行集。"""
    rng = random.Random(seed + 90000)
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
            dml = _dml_for(rng, seed, step)
            err = _exec_dml(lum, duck, dml)
            if err is not None:
                continue
            assert _lum(lum, SELECT) == _duck(duck, SELECT), (seed, step, dml)
        if txn:
            lum.execute_one("COMMIT")
            duck.execute("COMMIT")
        assert _lum(lum, SELECT) == _duck(duck, SELECT), seed
    finally:
        lum.close()
        duck.close()


def test_negative_control_detects_dml_divergence():
    rng = random.Random(7)
    lum, duck = _setup(rng, indexed=False)
    try:
        lum.execute_one("UPDATE t SET a = 99 WHERE id = 1")
        assert _lum(lum, SELECT) != _duck(duck, SELECT)
    finally:
        lum.close()
        duck.close()
