"""数值/条件函数差分 oracle：对齐 DuckDB。

覆盖 GREATEST / LEAST 对 NULL 字面量、TEXT、混合数值类型与多参数的处理，
LOG(x) 常用对数与 LOG(base, x) 指定底对数、LN 自然对数，TRUNC 向零截断及
ROUND / MOD / SIGN / ABS / SQRT / POWER / FLOOR / CEIL 的边界语义。

三处修复点：
* GREATEST / LEAST 此前只允许数值参数，拒绝 NULL 字面量与字符串；
* LOG 此前只支持单参数且按自然对数计算，实际单参数为常用对数，另需双参数形式；
* LN 与 TRUNC 此前未实现。
"""
from __future__ import annotations

import math
import random
import tempfile
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = "CREATE TABLE t (id INT PRIMARY KEY, i INT, d DOUBLE, s VARCHAR(64));"

QUERIES = [
    "SELECT id, GREATEST(i, 5), LEAST(i, 5) FROM t ORDER BY id",
    "SELECT id, GREATEST(i, d), LEAST(i, d) FROM t ORDER BY id",
    "SELECT id, GREATEST(i, d, NULL), LEAST(i, d, NULL) FROM t ORDER BY id",
    "SELECT id, GREATEST(s, 'm'), LEAST(s, 'm') FROM t ORDER BY id",
    "SELECT id, GREATEST(s, NULL, 'a'), LEAST(s, NULL, 'a') FROM t ORDER BY id",
    "SELECT id, GREATEST(NULL, NULL), LEAST(NULL, NULL) FROM t ORDER BY id",
    "SELECT id, ABS(i), ABS(d), SIGN(i), SIGN(d) FROM t ORDER BY id",
    "SELECT id, ROUND(d), ROUND(d, 1), ROUND(i, -1) FROM t ORDER BY id",
    "SELECT id, TRUNC(d), TRUNC(d, 1), TRUNC(d, -1) FROM t ORDER BY id",
    "SELECT id, FLOOR(d), CEIL(d), MOD(i, 3), MOD(d, 2.0) FROM t ORDER BY id",
    "SELECT id, POWER(ABS(i), 2), SQRT(ABS(i)) FROM t ORDER BY id",
    "SELECT id, LN(ABS(i) + 1), LOG(ABS(i) + 1), LOG(2, ABS(i) + 1) FROM t ORDER BY id",
    "SELECT LN(EXP(1)), LOG(100), LOG10(100), LOG(10, 100), TRUNC(125.67, -1) FROM t WHERE id = 1",
]

VALS_I = [None, -9, -3, -1, 0, 1, 2, 5, 7, 12]
VALS_D = [None, -12.75, -2.5, -0.5, 0.0, 0.5, 1.005, 2.5, 3.14, 125.67]
VALS_S = [None, "", "a", "m", "z", "ab"]


def _lit(value):
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value + "'"
    return str(value)


def _same_rows(left, right):
    if len(left) != len(right):
        return False
    for lr, rr in zip(left, right):
        if len(lr) != len(rr):
            return False
        for a, b in zip(lr, rr):
            if a is None or b is None:
                if a is not None or b is not None:
                    return False
            elif isinstance(a, (float, Decimal)) or isinstance(b, (float, Decimal)):
                try:
                    if not math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-9):
                        return False
                except (ValueError, TypeError):
                    return False
            elif a != b:
                return False
    return True


@pytest.mark.parametrize("seed", range(3))
def test_math_functions_match_duckdb(seed):
    """数值/条件函数在含 NULL/负数/小数/字符串的数据上完全一致。"""
    rng = random.Random(77100 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        for i in range(1, 15):
            lit = ", ".join(
                _lit(v)
                for v in (i, rng.choice(VALS_I), rng.choice(VALS_D), rng.choice(VALS_S))
            )
            lum.execute_one(f"INSERT INTO t VALUES ({lit})")
            duck.execute(f"INSERT INTO t VALUES ({lit})")
        for query in QUERIES:
            assert _same_rows(lum.execute_one(query).rows, duck.execute(query).fetchall()), query
    finally:
        duck.close()
        lum.close()
