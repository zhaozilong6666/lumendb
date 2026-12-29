"""Stratum 标量函数族（数学 / 字符串 / NULL 处理）的 SQL 层验证。

参照 ``src/stratum/sql.clj`` 的 ``translate-function`` 与
``doc/sql-interface.md`` 的 Supported SQL Subset。
"""

from __future__ import annotations

import math
import random

import pytest

from lumendb.engine.database import Database
from lumendb.errors import TypeMismatchError


def _db(tmp_path):
    db = Database(tmp_path)
    db.execute("CREATE TABLE t (id INT, x INT, y FLOAT, s TEXT)")
    db.execute("INSERT INTO t VALUES (1, 9, 2.5, '  Hello, World!  ')")
    db.execute("INSERT INTO t VALUES (2, -4, -1.5, 'abc')")
    db.execute("INSERT INTO t VALUES (3, NULL, NULL, NULL)")
    return db


def _scalar(db, expr):
    rows = db.execute_one(f"SELECT {expr} FROM t WHERE id = 1").rows
    return rows[0][0]


@pytest.mark.parametrize("expr,expected", [
    ("SQRT(x)", 3.0),
    ("LN(EXP(1))", 1.0),
    ("LOG(100)", 2.0),
    ("LOG(2, 8)", 3.0),
    ("LOG10(1000)", 3.0),
    ("EXP(0)", 1.0),
    ("FLOOR(y)", 2.0),
    ("CEIL(y)", 3.0),
    ("CEILING(y)", 3.0),
    ("SIGN(x)", 1),
    ("ROUND(y)", 3.0),
    ("ROUND(2.345, 2)", 2.35),
    ("ROUND(-2.5)", -3.0),
    ("TRUNC(2.567)", 2.0),
    ("TRUNC(-2.567, 1)", -2.5),
    ("MOD(x, 4)", 1),
    ("MOD(-9, 4)", -1),
    ("POWER(2, 10)", 1024.0),
])
def test_math_functions(tmp_path, expr, expected):
    db = _db(tmp_path)
    got = _scalar(db, expr)
    assert got == pytest.approx(expected) if isinstance(expected, float) else got == expected


def test_math_null_propagation(tmp_path):
    db = _db(tmp_path)
    for fn in ("SQRT(x)", "LN(x)", "LOG(x)", "EXP(y)", "FLOOR(y)", "SIGN(x)", "ROUND(y, 1)",
               "TRUNC(y, 1)",
               "MOD(x, 2)", "POWER(x, 2)", "ABS(x)"):
        rows = db.execute_one(f"SELECT {fn} FROM t WHERE id = 3").rows
        assert rows[0][0] is None, fn


@pytest.mark.parametrize("expr,expected", [
    ("SUBSTR(s, 1, 5)", "  Hel"),
    ("SUBSTR(s, 3, 5)", "Hello"),
    ("SUBSTR(s, -8, 5)", "World"),
    ("SUBSTRING(s, 3)", "Hello, World!  "),
    ("REPLACE(s, 'World', 'SQL')", "  Hello, SQL!  "),
    ("TRIM(s)", "Hello, World!"),
    ("CONCAT(UPPER(TRIM(s)), ' ', x)", "HELLO, WORLD! 9"),
    ("NULLIF(x, 9)", None),
    ("NULLIF(x, 8)", 9),
    ("GREATEST(x, 12, y)", 12),
    ("LEAST(x, 12, y)", 2.5),
])
def test_string_and_null_functions(tmp_path, expr, expected):
    db = _db(tmp_path)
    got = _scalar(db, expr)
    assert got == expected


def test_nullif_and_extremum_with_null(tmp_path):
    db = _db(tmp_path)
    assert db.execute_one("SELECT NULLIF(x, 8) FROM t WHERE id = 3").rows[0][0] is None
    assert db.execute_one("SELECT GREATEST(x, 1) FROM t WHERE id = 3").rows[0][0] == 1
    assert db.execute_one("SELECT LEAST(x, 1) FROM t WHERE id = 3").rows[0][0] == 1
    assert db.execute_one("SELECT GREATEST(x, 1) FROM t WHERE id = 2").rows[0][0] == 1
    # CONCAT 忽略 NULL 参数；与之相对，|| 遵循标准 NULL 传播。
    assert db.execute_one("SELECT CONCAT(s, 'x') FROM t WHERE id = 3").rows[0][0] == "x"
    assert db.execute_one("SELECT s || 'x' FROM t WHERE id = 3").rows[0][0] is None
    # 对齐 DuckDB / PostgreSQL：start=0 按 1-based 起点 0 计算，负 length 收缩终点。
    assert db.execute_one("SELECT SUBSTR(s, 0) FROM t WHERE id = 1").rows[0][0] == "  Hello, World!  "
    assert db.execute_one("SELECT SUBSTR(s, 1, -1) FROM t WHERE id = 1").rows[0][0] == ""


@pytest.mark.parametrize("expr", [
    "SQRT(-1)", "LOG(0)", "LOG(-1)", "LOG10(0)", "EXP(1000)",
    "MOD(x, 0)", "POWER(-2, 0.5)",
    "SUBSTR(s, 1.5)", "SUBSTR(x, 1)",
    "REPLACE(s, 'a', 1)", "TRIM(x)", "CONCAT(s)",
    "NULLIF(x)", "GREATEST(x)", "LEAST(x)", "GREATEST(x, TRUE)",
    "ROUND(y, 1.5)", "TRUNC(y, 1.5)", "LOG(1, 10)", "LOG(-1, 10)", "ABS(s)",
])
def test_error_paths(tmp_path, expr):
    db = _db(tmp_path)
    with pytest.raises(TypeMismatchError):
        db.execute_one(f"SELECT {expr} FROM t")


def test_random_differential_against_python(tmp_path):
    """随机数值与字符串上的朴素参照差分。"""
    rng = random.Random(20261223)
    db = Database(tmp_path)
    db.execute("CREATE TABLE d (id INT, x INT, y FLOAT, s TEXT)")
    cases = []
    for i in range(40):
        x = rng.randint(-20, 20)
        y = rng.uniform(-10, 10)
        s = "".join(rng.choice("abcde ") for _ in range(rng.randint(0, 10)))
        cases.append((i, x, y, s))
        db.execute(f"INSERT INTO d VALUES ({i}, {x}, {y}, '{s}')")

    for i, x, y, s in cases:
        rows = db.execute_one(
            "SELECT SQRT(ABS(x)), FLOOR(y), CEIL(y), SIGN(x), MOD(ABS(x), 7), "
            "ROUND(y, 2), SUBSTR(s, 2, 3), TRIM(s), "
            "GREATEST(x, y), LEAST(x, y), NULLIF(x, 0) FROM d WHERE id = $1",
            (i,),
        ).rows
        got = rows[0]
        expected = (
            math.sqrt(abs(x)), math.floor(y), math.ceil(y),
            (x > 0) - (x < 0), abs(x) % 7,
            float(math.floor(y * 100 + 0.5) / 100) if y >= 0 else float(-math.floor(-y * 100 + 0.5) / 100),
            s[1:4], s.strip(),
            max(x, y), min(x, y), None if x == 0 else x,
        )
        for idx, (g, e) in enumerate(zip(got, expected)):
            assert g == pytest.approx(e) if isinstance(e, float) and idx != 10 else g == e, (i, idx, g, e)
