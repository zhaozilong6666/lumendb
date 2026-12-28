"""集合运算 / 子查询 / DISTINCT 聚合 / CASE 3VL 差分 oracle：对齐 DuckDB。

覆盖：UNION [ALL] / INTERSECT [ALL] / EXCEPT [ALL] 及优先级、集合运算作为
IN / EXISTS / 标量子查询的主体、DISTINCT 聚合、COUNT(ALL x)、CASE 类型提升、
COALESCE / NULLIF、CTE、分页与 ORDER BY 边界。

两处方言差异由查询生成层显式处理，避免把合法差异误判为 bug：
* LumenDB 沿 PostgreSQL 的严格集合运算类型（INT 与 VARCHAR 不隐式互转），
  DuckDB 会隐式把数字转成字符串；混合类型集合查询用显式 CAST 对齐。
* 零作除数的浮点除法：LumenDB 报 TypeMismatchError，DuckDB 返回 inf/NULL；
  测试数据不含除零。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = "CREATE TABLE t (id INT PRIMARY KEY, a INT, b DOUBLE, s VARCHAR(64)); CREATE TABLE u (id INT PRIMARY KEY, a INT, b DOUBLE, s VARCHAR(64))"

QUERIES = [
    # 集合运算与优先级
    "SELECT a FROM t UNION SELECT a FROM u ORDER BY 1 NULLS LAST",
    "SELECT a FROM t UNION ALL SELECT a FROM u ORDER BY 1 NULLS LAST",
    "SELECT a FROM t INTERSECT SELECT a FROM u ORDER BY 1 NULLS LAST",
    "SELECT a FROM t INTERSECT ALL SELECT a FROM u ORDER BY 1 NULLS LAST",
    "SELECT a FROM t EXCEPT SELECT a FROM u ORDER BY 1 NULLS LAST",
    "SELECT a FROM t EXCEPT ALL SELECT a FROM u ORDER BY 1 NULLS LAST",
    "SELECT a FROM t UNION ALL SELECT a FROM u INTERSECT SELECT a FROM t ORDER BY 1 NULLS LAST",
    "SELECT a FROM t EXCEPT SELECT a FROM u INTERSECT SELECT a FROM t ORDER BY 1 NULLS LAST",
    "SELECT a FROM t UNION SELECT a FROM u UNION ALL SELECT a FROM t ORDER BY 1 NULLS LAST",
    "SELECT a FROM t UNION SELECT b FROM t ORDER BY 1 NULLS LAST",
    "SELECT CAST(a AS DOUBLE) FROM t INTERSECT SELECT b FROM u ORDER BY 1 NULLS LAST",
    "SELECT id FROM (SELECT id, a FROM t UNION ALL SELECT id + 100, a FROM u) q ORDER BY id",
    "SELECT a, COUNT(*) FROM (SELECT a FROM t UNION ALL SELECT a FROM u) q GROUP BY a ORDER BY 1 NULLS LAST",
    # 集合运算作为子查询主体（parser 修复点）
    "SELECT id FROM t WHERE a IN (SELECT a FROM t UNION SELECT a FROM u) ORDER BY id",
    "SELECT id FROM t WHERE a NOT IN (SELECT a FROM u EXCEPT SELECT a FROM t) ORDER BY id",
    "SELECT id FROM t WHERE a IN (SELECT a FROM t INTERSECT SELECT a FROM u) ORDER BY id",
    "SELECT id FROM t WHERE EXISTS (SELECT a FROM u UNION SELECT a FROM t) ORDER BY id",
    "SELECT id FROM t WHERE NOT EXISTS (SELECT a FROM u INTERSECT SELECT a FROM t) ORDER BY id",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a UNION ALL SELECT 1 FROM t WHERE t.a = 1) ORDER BY id",
    "SELECT id FROM t WHERE a IN (SELECT a FROM u WHERE a IS NOT NULL UNION ALL SELECT a FROM t WHERE a IS NOT NULL) ORDER BY id",
    "SELECT id FROM t WHERE a IN (SELECT a FROM t UNION SELECT a FROM u ORDER BY a NULLS LAST LIMIT 2) ORDER BY id",
    "SELECT id, (SELECT COUNT(*) FROM u UNION ALL SELECT COUNT(*) FROM t LIMIT 1) FROM t ORDER BY id",
    # DISTINCT 聚合与 COUNT(ALL)（parser 修复点）
    "SELECT COUNT(DISTINCT a), SUM(DISTINCT a), AVG(DISTINCT a), MIN(DISTINCT a), MAX(DISTINCT a) FROM t",
    "SELECT COUNT(DISTINCT b), SUM(DISTINCT b), AVG(DISTINCT b) FROM t",
    "SELECT COUNT(DISTINCT s), MIN(DISTINCT s), MAX(DISTINCT s) FROM t",
    "SELECT COUNT(ALL a), COUNT(a), COUNT(*), COUNT(DISTINCT a) FROM t",
    "SELECT COUNT(ALL a), COUNT(ALL s), COUNT(ALL b) FROM t WHERE a IS NULL",
    "SELECT a, COUNT(DISTINCT b), SUM(DISTINCT b) FROM t GROUP BY a ORDER BY a NULLS LAST",
    "SELECT COUNT(DISTINCT COALESCE(a, b)) FROM t",
    "SELECT COUNT(DISTINCT CASE WHEN a IS NULL THEN NULL ELSE a END) FROM t",
    "SELECT SUM(DISTINCT CASE WHEN a > 0 THEN a ELSE NULL END) FROM t",
    "SELECT COUNT(*), COUNT(DISTINCT a) FROM t HAVING COUNT(DISTINCT a) > 1",
    # CASE 类型提升与 NULL 函数
    "SELECT id, CASE WHEN a IS NULL THEN 1 ELSE 2.5 END FROM t ORDER BY id",
    "SELECT id, CASE WHEN a IS NULL THEN 1.5 ELSE 2 END FROM t ORDER BY id",
    "SELECT id, CASE WHEN a IS NULL THEN NULL ELSE 1 END FROM t ORDER BY id",
    "SELECT id, CASE a WHEN 1 THEN 1 WHEN 2 THEN 2.5 ELSE 0 END FROM t ORDER BY id",
    "SELECT id, COALESCE(a, b), COALESCE(b, a) FROM t ORDER BY id",
    "SELECT id, NULLIF(a, 1), NULLIF(b, 1.0) FROM t ORDER BY id",
    "SELECT SUM(CASE WHEN a > 0 THEN b ELSE 0 END) FROM t",
    "SELECT AVG(CASE WHEN a IS NULL THEN b ELSE a END) FROM t",
    "SELECT COUNT(*) FROM t WHERE a = NULL",
    "SELECT COUNT(*) FROM t WHERE a IS NOT NULL AND b IS NOT NULL",
    # CTE / 分页 / 排序边界
    "WITH c AS (SELECT a FROM t UNION ALL SELECT a FROM u) SELECT a, COUNT(*) FROM c GROUP BY a ORDER BY 1 NULLS LAST",
    "WITH c AS (SELECT id, a FROM t WHERE a IS NOT NULL), d AS (SELECT id, a FROM u WHERE a IS NOT NULL) SELECT a FROM c UNION ALL SELECT a FROM d ORDER BY 1 NULLS LAST",
    "SELECT id, a FROM t ORDER BY a NULLS LAST, id LIMIT 3 OFFSET 2",
    "SELECT DISTINCT a FROM t ORDER BY 1 NULLS LAST LIMIT 2 OFFSET 1",
    "SELECT id FROM t ORDER BY id LIMIT 0 OFFSET 1",
    "SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY 1 NULLS LAST LIMIT 3 OFFSET 1",
    "SELECT a FROM t UNION SELECT a FROM u ORDER BY 1 NULLS LAST LIMIT 3 OFFSET 1",
    "SELECT id FROM t WHERE a IN (SELECT a FROM u ORDER BY a NULLS LAST LIMIT 2) ORDER BY id",
    "SELECT a, SUM(b) FROM t GROUP BY a HAVING SUM(b) > 0 AND COUNT(*) >= 2 ORDER BY a NULLS LAST",
    "SELECT a FROM t GROUP BY a HAVING COUNT(DISTINCT s) > 1 ORDER BY a NULLS LAST",
]


def _lit(value):
    return "NULL" if value is None else ("'" + value + "'" if isinstance(value, str) else str(value))


def _rows(rows):
    return [
        tuple(None if isinstance(v, float) and v != v else (round(v, 9) if isinstance(v, float) else v) for v in row)
        for row in rows
    ]


@pytest.mark.parametrize("seed", range(3))
def test_setops_case_match_duckdb(seed):
    """集合运算、子查询、DISTINCT 聚合与 CASE 在含 NULL/并列的数据上完全一致。"""
    rng = random.Random(91000 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        for table in ("t", "u"):
            for i in range(10):
                vals = (
                    i,
                    rng.choice([None, 0, 1, 1, 2, 3]),
                    rng.choice([None, 0.0, 1.0, 1.5, 2.0, -1.0]),
                    rng.choice([None, "", "a", "b", "1", "1.5"]),
                )
                lit = ", ".join(_lit(v) for v in vals)
                lum.execute_one(f"INSERT INTO {table} VALUES ({lit})")
                duck.execute(f"INSERT INTO {table} VALUES ({lit})")
        for query in QUERIES:
            assert _rows(lum.execute_one(query).rows) == _rows(duck.execute(query).fetchall()), query
    finally:
        lum.close()
        duck.close()
