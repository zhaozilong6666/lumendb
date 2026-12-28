"""字符串函数 / LIKE 3VL 差分 oracle：对齐 DuckDB。

覆盖 SUBSTR / SUBSTRING [FROM .. FOR ..] 的零起点、负起点、负长度与越界
边界，REPLACE 空模式串，TRIM / UPPER / LOWER / LENGTH / CONCAT / ||，
LIKE / ILIKE / ESCAPE 与 NULL 传播、Unicode 及空串。

三处修复点：
* SUBSTR(s, 0, n) 此前特判返回空串，实际应按 1-based 起点 0 计算；
* SUBSTR 负 length 此前抛错，实际等价于把终点向前收缩；
* SQL 标准 SUBSTRING(s FROM start [FOR length]) 语法此前不支持。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = "CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(64), p VARCHAR(64), k INT);"

QUERIES = [
    "SELECT id, LENGTH(s), UPPER(s), LOWER(s), TRIM(s) FROM t ORDER BY id",
    "SELECT id, SUBSTR(s, 1), SUBSTR(s, 2), SUBSTR(s, 3, 2) FROM t ORDER BY id",
    "SELECT id, SUBSTR(s, 0), SUBSTR(s, 0, 2), SUBSTR(s, 0, 3), SUBSTR(s, 0, 10) FROM t ORDER BY id",
    "SELECT id, SUBSTR(s, -1), SUBSTR(s, -2), SUBSTR(s, -2, 1), SUBSTR(s, -10) FROM t ORDER BY id",
    "SELECT id, SUBSTR(s, 10), SUBSTR(s, 10, 5), SUBSTR(s, 1, 0), SUBSTR(s, 1, 100) FROM t ORDER BY id",
    "SELECT id, SUBSTR(s, 0, -1), SUBSTR(s, 1, -1), SUBSTR(s, 2, -1), SUBSTR(s, -1, -1), SUBSTR(s, -7, 3) FROM t ORDER BY id",
    "SELECT id, SUBSTRING(s FROM 2 FOR 3), SUBSTRING(s FROM 0 FOR 2), SUBSTRING(s FROM -2 FOR 2) FROM t ORDER BY id",
    "SELECT id, SUBSTRING(s FROM 2), SUBSTRING(s FROM 1 FOR 0) FROM t ORDER BY id",
    "SELECT id, REPLACE(s, 'a', 'Z'), REPLACE(s, '', 'X'), REPLACE(s, 'a', '') FROM t ORDER BY id",
    "SELECT id, REPLACE(s, p, 'Z'), REPLACE(UPPER(s), 'A', 'b') FROM t ORDER BY id",
    "SELECT id, s || p, CONCAT(s, p), CONCAT(s, p, k), CONCAT(s, NULL, p) FROM t ORDER BY id",
    "SELECT id, s || NULL, LENGTH(s || p), UPPER(LOWER(s)) FROM t ORDER BY id",
    "SELECT id, s LIKE 'a%', s LIKE '%a%', s ILIKE 'A%', s LIKE 'a_' FROM t ORDER BY id",
    "SELECT id, s LIKE p, s NOT LIKE p FROM t ORDER BY id",
    r"SELECT id, s LIKE '%\%%' ESCAPE '\', s LIKE '%\_%' ESCAPE '\' FROM t ORDER BY id",
    "SELECT id, COALESCE(NULLIF(s, ''), 'EMPTY'), NULLIF(TRIM(s), '') FROM t ORDER BY id",
    "SELECT s, COUNT(*), COUNT(s), COUNT(DISTINCT s) FROM t GROUP BY s ORDER BY s NULLS LAST",
    "SELECT MIN(s), MAX(s), COUNT(DISTINCT s) FROM t",
    "SELECT id FROM t WHERE s LIKE '%a%' OR s ILIKE '%B%' ORDER BY id",
    "SELECT id, LENGTH(s) + k, COUNT(*) OVER (PARTITION BY s ORDER BY id) FROM t ORDER BY id",
]

VALS = [
    None, "", "a", "A", "abc", "aBc", "  a  ", "a b", "aba", "您好", "αβγ", "1.5", "a%b", "a_b", "%", "_", "x\\y",
]


def _lit(value):
    return "NULL" if value is None else ("'" + value + "'" if isinstance(value, str) else str(value))


@pytest.mark.parametrize("seed", range(3))
def test_string_functions_match_duckdb(seed):
    """字符串函数在含 NULL/空串/Unicode/通配符的数据上完全一致。"""
    rng = random.Random(92000 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        for i in range(14):
            vals = (i, rng.choice(VALS), rng.choice(["a", "%", "_", "", "b"]), rng.choice([None, 0, 1, 2]))
            lit = ", ".join(_lit(v) for v in vals)
            lum.execute_one(f"INSERT INTO t VALUES ({lit})")
            duck.execute(f"INSERT INTO t VALUES ({lit})")
        for query in QUERIES:
            assert lum.execute_one(query).rows == duck.execute(query).fetchall(), query
    finally:
        duck.close()
