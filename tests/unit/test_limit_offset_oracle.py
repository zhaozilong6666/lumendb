"""LIMIT / OFFSET / FETCH 差分 oracle：对齐 DuckDB。

覆盖 LIMIT 与 OFFSET 任意顺序、SQL 标准 FETCH FIRST/NEXT ... ROWS ONLY、
LIMIT ALL / NULL、常量表达式与标量子查询作为行数、DISTINCT 与 ORDER BY
别名/NULLS 的交互，以及复合查询尾部与嵌套 LIMIT。

四处修复点：
* LIMIT 与 OFFSET 此前只能按固定顺序出现，OFFSET n LIMIT m / FETCH ... OFFSET n 报错；
* LIMIT ALL / LIMIT NULL / OFFSET NULL 此前不支持或按 0 行处理；
* LIMIT / OFFSET 只接受整数字面量或参数，表达式与标量子查询此前报错；
* LIMIT / OFFSET 的浮点/数字字符串此前直接拒绝，现按 DuckDB 四舍五入（half-up）后取整；
* WITH TIES 另行用 SQL 标准期望值验证（DuckDB 不支持该语法）。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = "CREATE TABLE t (id INT PRIMARY KEY, a INT, s VARCHAR(64));"

QUERIES = [
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 5",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 0",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 100",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 5 OFFSET 2",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST OFFSET 2 LIMIT 5",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST OFFSET 3",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST OFFSET 0 ROWS",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST OFFSET 2 ROWS FETCH NEXT 3 ROWS ONLY",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST OFFSET 2 ROW FETCH FIRST 3 ROW ONLY",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST FETCH FIRST 3 ROWS ONLY",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST FETCH FIRST 3 ROWS ONLY OFFSET 2",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT ALL",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT NULL",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST OFFSET NULL",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 1 + 2",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT (2 + 1)",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 5 - 2 OFFSET 1 + 1",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT (SELECT COUNT(*) FROM t) - 2",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT GREATEST(1, 3)",
    "SELECT id, a FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 4 OFFSET 2",
    "SELECT DISTINCT a FROM t ORDER BY a NULLS LAST LIMIT 3",
    "SELECT a AS k FROM t ORDER BY k NULLS LAST, id NULLS LAST LIMIT 3",
    "SELECT a FROM t UNION ALL SELECT a FROM t ORDER BY a NULLS LAST LIMIT 4",
    "SELECT a FROM (SELECT a FROM t ORDER BY a NULLS LAST LIMIT 2) x UNION ALL SELECT a FROM (SELECT a FROM t ORDER BY a NULLS LAST LIMIT 2) y",
    "SELECT id, a FROM (SELECT id, a FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 6) x ORDER BY a NULLS LAST, id NULLS LAST LIMIT 3",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 3 OFFSET 100",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 2.5",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 1.4 OFFSET 1.5",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT '3' OFFSET '1'",
    "SELECT id, a, s FROM t ORDER BY a NULLS LAST, id NULLS LAST LIMIT 2.0E0",
]

BAD_QUERIES = [
    "SELECT id FROM t ORDER BY id LIMIT -1",
    "SELECT id FROM t ORDER BY id OFFSET -1",
]


@pytest.mark.parametrize("seed", range(3))
def test_limit_offset_match_duckdb(seed):
    """LIMIT/OFFSET/FETCH 与表达式形态在含 NULL 数据上完全一致。"""
    rng = random.Random(97000 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        for i in range(1, 11):
            a = rng.choice([None, 1, 1, 2, 3, 5, 8])
            s = rng.choice([None, "", "a", "b", "c"])
            av = "NULL" if a is None else str(a)
            sv = "NULL" if s is None else "'" + s + "'"
            lum.execute_one(f"INSERT INTO t VALUES ({i}, {av}, {sv})")
            duck.execute(f"INSERT INTO t VALUES ({i}, {av}, {sv})")
        for query in QUERIES:
            assert lum.execute_one(query).rows == duck.execute(query).fetchall(), query
        for query in BAD_QUERIES:
            with pytest.raises(Exception):
                lum.execute_one(query)
            with pytest.raises(Exception):
                duck.execute(query)
    finally:
        duck.close()


def test_fetch_with_ties():
    """SQL 标准 FETCH ... WITH TIES 返回并列键的全部行。"""
    root = Path(tempfile.mkdtemp())
    db = Database(root / "lumdb")
    try:
        db.execute_one(DDL)
        for i, a in enumerate([1, 2, 2, 2, 3], 1):
            db.execute_one(f"INSERT INTO t VALUES ({i}, {a}, NULL)")
        rows = db.execute_one(
            "SELECT id FROM t ORDER BY a NULLS LAST FETCH FIRST 2 ROWS WITH TIES"
        ).rows
        assert rows == [(1,), (2,), (3,), (4,)]
    finally:
        db.close()
