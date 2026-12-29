"""外键约束差分 oracle：与 DuckDB 共同子集逐句对齐，并对 PG 语义动作写死期望。"""
from __future__ import annotations

import duckdb
import pytest

from lumendb.engine.database import Database

# (name, statements, expected per statement; "OK"/"FK_ERR"/"DDL_ERR"/"ERR" 或 SELECT 行列表)
SHARED = [
    ("plain_insert_ok", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
        "INSERT INTO p VALUES (1), (2)",
        "INSERT INTO c VALUES (10, 1), (11, NULL)",
        "SELECT * FROM c ORDER BY id",
    ], ["OK", "OK", "OK", "OK", [(10, 1), (11, None)]]),
    ("plain_insert_bad", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
        "INSERT INTO p VALUES (1)",
        "INSERT INTO c VALUES (10, 99)",
    ], ["OK", "OK", "OK", "FK_ERR"]),
    ("plain_update_bad", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
        "INSERT INTO p VALUES (1)",
        "INSERT INTO c VALUES (10, 1)",
        "UPDATE c SET pid = 99 WHERE id = 10",
    ], ["OK", "OK", "OK", "OK", "FK_ERR"]),
    ("plain_update_child_ok", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
        "INSERT INTO p VALUES (1), (2)",
        "INSERT INTO c VALUES (10, 1)",
        "UPDATE c SET pid = 2 WHERE id = 10",
        "SELECT * FROM c ORDER BY id",
    ], ["OK", "OK", "OK", "OK", "OK", [(10, 2)]]),
    ("plain_delete_parent_bad", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
        "INSERT INTO p VALUES (1)",
        "INSERT INTO c VALUES (10, 1)",
        "DELETE FROM p WHERE id = 1",
    ], ["OK", "OK", "OK", "OK", "FK_ERR"]),
    ("plain_delete_parent_ok", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
        "INSERT INTO p VALUES (1), (2)",
        "INSERT INTO c VALUES (10, 1)",
        "DELETE FROM p WHERE id = 2",
        "SELECT * FROM p ORDER BY id",
    ], ["OK", "OK", "OK", "OK", "OK", [(1,)]]),
    ("delete_with_child_first", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
        "INSERT INTO p VALUES (1)",
        "INSERT INTO c VALUES (10, 1)",
        "DELETE FROM c WHERE id = 10",
        "DELETE FROM p WHERE id = 1",
        "SELECT * FROM p ORDER BY id",
    ], ["OK"] * 6 + [[]]),
    ("composite_partial_bad", [
        "CREATE TABLE p (a INT, b INT, PRIMARY KEY (a, b))",
        "CREATE TABLE c (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES p (a, b))",
        "INSERT INTO p VALUES (1, 10)",
        "INSERT INTO c VALUES (1, 1, 99)",
    ], ["OK", "OK", "OK", "FK_ERR"]),
    ("multi_row_insert_rollback", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
        "INSERT INTO p VALUES (1)",
        "INSERT INTO c VALUES (10, 1), (11, 99)",
        "SELECT * FROM c ORDER BY id",
    ], ["OK", "OK", "OK", "FK_ERR", []]),
    ("null_not_validated", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
        "INSERT INTO c VALUES (10, NULL)",
        "SELECT * FROM c ORDER BY id",
    ], ["OK", "OK", "OK", [(10, None)]]),
]

# DuckDB 不支持 ON DELETE/UPDATE 动作与 MATCH FULL/DEFERRABLE，按 PostgreSQL 语义写死期望
PG_SPEC = [
    ("cascade_delete_update", [
        "CREATE TABLE p (id INT, k INT, PRIMARY KEY (id, k))",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT, pk INT, FOREIGN KEY (pid, pk) REFERENCES p (id, k) ON DELETE CASCADE ON UPDATE CASCADE)",
        "INSERT INTO p VALUES (1, 10), (2, 20)",
        "INSERT INTO c VALUES (100, 1, 10), (101, 2, 20)",
        "UPDATE p SET id = 3, k = 30 WHERE id = 1",
        "SELECT * FROM c ORDER BY id",
        "DELETE FROM p WHERE id = 3",
        "SELECT * FROM c ORDER BY id",
    ], ["OK"] * 5 + [[(100, 3, 30), (101, 2, 20)], "OK", [(101, 2, 20)]]),
    ("set_null_columns", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT DEFAULT 99, FOREIGN KEY (pid) REFERENCES p (id) ON DELETE SET NULL (pid) ON UPDATE SET NULL (pid))",
        "INSERT INTO p VALUES (1), (2)",
        "INSERT INTO c VALUES (10, 1), (11, 2)",
        "UPDATE p SET id = 20 WHERE id = 2",
        "SELECT * FROM c ORDER BY id",
        "DELETE FROM p WHERE id = 1",
        "SELECT * FROM c ORDER BY id",
    ], ["OK"] * 5 + [[(10, 1), (11, None)], "OK", [(10, None), (11, None)]]),
    ("set_default", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT DEFAULT 1, FOREIGN KEY (pid) REFERENCES p (id) ON DELETE SET DEFAULT ON UPDATE SET DEFAULT)",
        "INSERT INTO p VALUES (1), (2)",
        "INSERT INTO c VALUES (10, 2)",
        "UPDATE p SET id = 20 WHERE id = 2",
        "SELECT * FROM c ORDER BY id",
    ], ["OK"] * 5 + [[(10, 1)]]),
    ("chain_cascade", [
        "CREATE TABLE t1 (id INT PRIMARY KEY)",
        "CREATE TABLE t2 (id INT PRIMARY KEY, p INT REFERENCES t1 (id) ON DELETE CASCADE ON UPDATE CASCADE)",
        "CREATE TABLE t3 (id INT PRIMARY KEY, p INT REFERENCES t2 (id) ON DELETE CASCADE ON UPDATE CASCADE)",
        "INSERT INTO t1 VALUES (1), (2)",
        "INSERT INTO t2 VALUES (10, 1), (20, 2)",
        "INSERT INTO t3 VALUES (100, 10), (200, 20)",
        "UPDATE t1 SET id = 3 WHERE id = 1",
        "SELECT * FROM t3 ORDER BY id",
        "DELETE FROM t1 WHERE id = 3",
        "SELECT * FROM t3 ORDER BY id",
    ], ["OK"] * 7 + [[(100, 10), (200, 20)], "OK", [(200, 20)]]),
    ("match_full", [
        "CREATE TABLE p (a INT, b INT, PRIMARY KEY (a, b))",
        "CREATE TABLE c (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES p (a, b) MATCH FULL)",
        "INSERT INTO p VALUES (1, 10)",
        "INSERT INTO c VALUES (1, NULL, NULL), (2, 1, NULL)",
    ], ["OK", "OK", "OK", "FK_ERR"]),
    ("composite_match_simple", [
        "CREATE TABLE p (a INT, b INT, PRIMARY KEY (a, b))",
        "CREATE TABLE c (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES p (a, b) MATCH SIMPLE)",
        "INSERT INTO p VALUES (1, 10)",
        "INSERT INTO c VALUES (1, NULL, 10), (2, 1, NULL), (3, NULL, NULL), (4, 1, 10)",
        "SELECT id, a, b FROM c ORDER BY id",
    ], ["OK", "OK", "OK", "OK", [(1, None, 10), (2, 1, None), (3, None, None), (4, 1, 10)]]),
    ("set_null_subset_composite", [
        "CREATE TABLE p (a INT, b INT, PRIMARY KEY (a, b))",
        "CREATE TABLE c (id INT PRIMARY KEY, x INT, y INT, FOREIGN KEY (x, y) REFERENCES p (a, b) ON DELETE SET NULL (x) ON UPDATE SET NULL (y))",
        "INSERT INTO p VALUES (1, 10), (2, 20)",
        "INSERT INTO c VALUES (100, 1, 10), (101, 2, 20)",
        "UPDATE p SET b = 21 WHERE a = 2",
        "SELECT * FROM c ORDER BY id",
        "DELETE FROM p WHERE a = 1",
        "SELECT * FROM c ORDER BY id",
    ], ["OK"] * 5 + [[(100, 1, 10), (101, 2, None)], "OK", [(100, None, 10), (101, 2, None)]]),
    ("cascade_match_full", [
        "CREATE TABLE p (a INT, b INT, PRIMARY KEY (a, b))",
        "CREATE TABLE c (id INT PRIMARY KEY, x INT, y INT, FOREIGN KEY (x, y) REFERENCES p (a, b) MATCH FULL ON DELETE CASCADE ON UPDATE CASCADE)",
        "INSERT INTO p VALUES (1, 10), (2, 20)",
        "INSERT INTO c VALUES (100, 1, 10), (101, NULL, NULL), (102, 2, 20)",
        "UPDATE p SET a = 3, b = 30 WHERE a = 1",
        "SELECT * FROM c ORDER BY id",
        "DELETE FROM p WHERE a = 3",
        "SELECT * FROM c ORDER BY id",
    ], ["OK"] * 5 + [[(100, 3, 30), (101, None, None), (102, 2, 20)], "OK", [(101, None, None), (102, 2, 20)]]),
    ("deferred_insert", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED)",
        "BEGIN",
        "INSERT INTO c VALUES (10, 1)",
        "INSERT INTO p VALUES (1)",
        "COMMIT",
        "SELECT * FROM c ORDER BY id",
    ], ["OK"] * 6 + [[(10, 1)]]),
    ("deferred_violation", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED)",
        "BEGIN",
        "INSERT INTO c VALUES (10, 99)",
        "COMMIT",
    ], ["OK", "OK", "OK", "OK", "FK_ERR"]),
    ("not_deferrable_fails_commit", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id) DEFERRABLE INITIALLY IMMEDIATE)",
        "BEGIN",
        "SET CONSTRAINTS c_pid_fkey DEFERRED",
        "INSERT INTO c VALUES (10, 99)",
        "COMMIT",
    ], ["OK", "OK", "OK", "OK", "OK", "FK_ERR"]),
    ("set_null_default_all_cols", [
        "CREATE TABLE p (a INT, b INT, PRIMARY KEY (a, b))",
        "CREATE TABLE c (id INT PRIMARY KEY, x INT, y INT, FOREIGN KEY (x, y) REFERENCES p (a, b) ON DELETE SET NULL)",
        "INSERT INTO p VALUES (1, 10)",
        "INSERT INTO c VALUES (100, 1, 10)",
        "DELETE FROM p",
        "SELECT * FROM c",
    ], ["OK"] * 5 + [[(100, None, None)]]),
    ("set_null_invalid_column", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT, other INT, FOREIGN KEY (pid) REFERENCES p (id) ON DELETE SET NULL (other))",
    ], ["OK", "DDL_ERR"]),
    ("set_default_null", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT DEFAULT NULL, FOREIGN KEY (pid) REFERENCES p (id) ON DELETE SET DEFAULT ON UPDATE SET DEFAULT)",
        "INSERT INTO p VALUES (1), (2)",
        "INSERT INTO c VALUES (10, 2)",
        "UPDATE p SET id = 20 WHERE id = 2",
        "SELECT * FROM c",
    ], ["OK"] * 5 + [[(10, None)]]),
    ("defer_all_immediate", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED)",
        "BEGIN",
        "INSERT INTO c VALUES (10, 99)",
        "SET CONSTRAINTS ALL IMMEDIATE",
    ], ["OK", "OK", "OK", "OK", "FK_ERR"]),
    ("explicit_rollback_bad_insert", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
        "INSERT INTO p VALUES (1)",
        "BEGIN",
        "INSERT INTO c VALUES (10, 99)",
        "ROLLBACK",
        "SELECT * FROM c",
    ], ["OK", "OK", "OK", "OK", "FK_ERR", "OK", []]),
    ("cascade_delete_child_has_grandchild", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id) ON DELETE SET NULL)",
        "CREATE TABLE g (id INT PRIMARY KEY, cid INT REFERENCES c (id) ON DELETE CASCADE)",
        "INSERT INTO p VALUES (1)",
        "INSERT INTO c VALUES (10, 1)",
        "INSERT INTO g VALUES (100, 10)",
        "DELETE FROM p",
        "SELECT * FROM c",
        "SELECT * FROM g",
    ], ["OK"] * 7 + [[(10, None)], [(100, 10)]]),
    ("not_exist_referenced_cols", [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (nope))",
    ], ["OK", "DDL_ERR"]),
    ("non_unique_referenced_cols", [
        "CREATE TABLE p (id INT, k INT)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT, pk INT, FOREIGN KEY (pid, pk) REFERENCES p (id, k))",
    ], ["OK", "DDL_ERR"]),
    ("quoted_identifiers", [
        'CREATE TABLE "P" ("ID" INT PRIMARY KEY)',
        'CREATE TABLE "C" ("ID" INT PRIMARY KEY, "P_ID" INT REFERENCES "P" ("ID") ON DELETE CASCADE)',
        'INSERT INTO "P" VALUES (1)',
        'INSERT INTO "C" VALUES (10, 1)',
        'DELETE FROM "P"',
        'SELECT * FROM "C"',
    ], ["OK"] * 5 + [[]]),
]


def _classify(exc: Exception) -> str:
    s = str(exc).replace("\n", " ").lower()
    if any(k in s for k in ("foreign key", "violates", "constraint", "referenc", "外键约束")):
        return "FK_ERR"
    if any(k in s for k in ("列", "column", "唯一", "unique", "语法", "syntax", "not found", "不存在")):
        return "DDL_ERR"
    return "ERR"


def _execute(db: Database | duckdb.DuckDBPyConnection, stmt: str, is_duck: bool):
    try:
        rows = db.execute(stmt).fetchall() if is_duck else db.execute_one(stmt).rows
        return ("OK", None if not stmt.lstrip().upper().startswith("SELECT") else rows)
    except Exception as exc:
        return (_classify(exc), None)


def _expected(exp):
    if isinstance(exp, (tuple, list)):
        return ("OK", exp)
    return (exp, None)


@pytest.mark.parametrize(("name", "stmts", "expected"), SHARED, ids=[c[0] for c in SHARED])
def test_fk_shared_with_duckdb(tmp_path, name, stmts, expected):
    lum = Database(tmp_path / f"{name}_lum")
    duck = duckdb.connect(str(tmp_path / f"{name}_duck"))
    try:
        for i, stmt in enumerate(stmts):
            assert _execute(lum, stmt, False) == _expected(expected[i])
            assert _execute(duck, stmt, True) == _expected(expected[i])
    finally:
        duck.close()


@pytest.mark.parametrize(("name", "stmts", "expected"), PG_SPEC, ids=[c[0] for c in PG_SPEC])
def test_fk_pg_semantics(tmp_path, name, stmts, expected):
    db = Database(tmp_path / name)
    for i, stmt in enumerate(stmts):
        assert _execute(db, stmt, False) == _expected(expected[i])
