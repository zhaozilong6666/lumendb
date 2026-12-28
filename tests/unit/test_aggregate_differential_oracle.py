"""聚合 / FILTER / DISTINCT / GROUP BY 差分 oracle：对齐 DuckDB 公共子集。

覆盖 COUNT/SUM/AVG/MIN/MAX 的 ALL/DISTINCT/FILTER 组合、空输入聚合、
GROUP BY 列序号与表达式、HAVING 聚合与 SELECT 输出别名、按聚合排序。

两处修复（此前触发 ColumnNotFoundError）：
* ``GROUP BY n`` 列序号解析为第 n 个 SELECT 输出项（SQL 标准），越界报错；
* ``HAVING`` 引用 SELECT 输出别名时沿原 AST 对象复用聚合槽位，不重复登记。
"""
from __future__ import annotations

import math
import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError

DDL = "CREATE TABLE t (g INTEGER, k INTEGER, v INTEGER, s TEXT);"

QUERIES = [
    "SELECT COUNT(*), COUNT(v), COUNT(DISTINCT v), SUM(v), AVG(v), MIN(v), MAX(v) FROM t",
    "SELECT COUNT(ALL v), SUM(ALL v), AVG(ALL v) FROM t",
    "SELECT COUNT(*), SUM(v), AVG(v), MIN(v), MAX(v) FROM t WHERE g = 999",
    "SELECT g, COUNT(*), COUNT(v), COUNT(DISTINCT v), SUM(v), AVG(v), MIN(v), MAX(v) FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, k, COUNT(*), SUM(v) FROM t GROUP BY g, k ORDER BY g NULLS LAST, k NULLS LAST",
    "SELECT g, COUNT(*) FILTER (WHERE v > 0), SUM(v) FILTER (WHERE v > 0) FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT COUNT(*) FILTER (WHERE v IS NULL), SUM(v) FILTER (WHERE v IS NULL), AVG(v) FILTER (WHERE g = 2) FROM t",
    "SELECT COUNT(DISTINCT v) FILTER (WHERE g = 1), SUM(DISTINCT v) FILTER (WHERE g IS NULL) FROM t",
    "SELECT SUM(DISTINCT v), AVG(DISTINCT v), MIN(DISTINCT v), MAX(DISTINCT v) FROM t",
    "SELECT g, COUNT(*) FROM t GROUP BY 1 ORDER BY 1 NULLS LAST",
    "SELECT g, COUNT(*) FROM t GROUP BY g HAVING COUNT(*) > 2 ORDER BY g",
    "SELECT g, SUM(v) FROM t GROUP BY g HAVING SUM(v) > 0 ORDER BY g NULLS LAST",
    "SELECT g, COUNT(*) FROM t GROUP BY g HAVING COUNT(*) > 100",
    "SELECT COUNT(*) FROM t GROUP BY g HAVING COUNT(*) > 100",
    "SELECT g, COUNT(DISTINCT s), MIN(s), MAX(s) FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g + 1 AS gg, COUNT(*) FROM t GROUP BY g + 1 ORDER BY gg",
    "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY COUNT(*) DESC, g NULLS LAST",
    "SELECT COUNT(*) FROM t WHERE v = 5",
    "SELECT COUNT(*) FILTER (WHERE NULL), SUM(v) FILTER (WHERE g = 1 AND v > 0) FROM t",
    "SELECT g, COUNT(*) FILTER (WHERE v > 0), COUNT(*) FILTER (WHERE v <= 0 OR v IS NULL) FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT COUNT(*) FROM t WHERE g IN (1, 2)",
    "SELECT COALESCE(SUM(v), 0), COALESCE(AVG(v), 0) FROM t WHERE g = 999",
    "SELECT COUNT(DISTINCT g), COUNT(DISTINCT k), COUNT(DISTINCT s) FROM t",
    "SELECT COUNT(DISTINCT v), COUNT(DISTINCT v + 1) FROM t",
    "SELECT g, SUM(v) FROM t GROUP BY g ORDER BY SUM(v) NULLS LAST, g NULLS LAST",
    "SELECT k, COUNT(*) FROM t GROUP BY k ORDER BY k NULLS LAST",
    "SELECT g, COUNT(*) AS c FROM t GROUP BY g HAVING c > 1 ORDER BY g NULLS LAST",
    "SELECT COUNT(*) AS c, SUM(v) AS s FROM t",
    "SELECT g + 1 AS gg, COUNT(*) FROM t GROUP BY 1 ORDER BY 1",
    "SELECT g, COUNT(*) AS c FROM t GROUP BY g HAVING c > 1 AND g IS NOT NULL ORDER BY g NULLS LAST",
    "SELECT g, SUM(v) AS s FROM t GROUP BY g HAVING s > 3 ORDER BY g NULLS LAST",
    "SELECT g, COUNT(*) AS c FROM t GROUP BY 1 HAVING c > 1 ORDER BY 1 NULLS LAST",
    "SELECT COUNT(*) AS c FROM t GROUP BY g HAVING c > 1 ORDER BY 1",
]


def _lit(v):
    if v is None:
        return "NULL"
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    return str(v)


def _setup(seed):
    rng = random.Random(96000 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    lum.execute_one(DDL)
    duck.execute(DDL)
    pool = [
        (1, 10, 5, "a"),
        (1, 10, 5, "a"),
        (1, 20, None, "b"),
        (1, None, -3, None),
        (2, 30, 0, "c"),
        (2, 30, 7, "c"),
        (2, 40, None, ""),
        (None, None, None, None),
        (None, 50, 2, "a"),
        (None, 50, 2, "a"),
    ]
    for _ in range(3):
        pool.append(
            (
                rng.choice([None, 1, 2, 3]),
                rng.choice([None, 10, 20, 30, 40]),
                rng.choice([None, -5, 0, 3, 7, 11]),
                rng.choice([None, "", "a", "b", "c", "d"]),
            )
        )
    for row in pool:
        lit = ", ".join(_lit(v) for v in row)
        lum.execute_one(f"INSERT INTO t VALUES ({lit})")
        duck.execute(f"INSERT INTO t VALUES ({lit})")
    return lum, duck


def _norm(v):
    if isinstance(v, float):
        return "NaN" if math.isnan(v) else round(v, 6)
    return v


def _run(engine, sql):
    try:
        if hasattr(engine, "execute_one"):
            return [tuple(_norm(x) for x in r) for r in engine.execute_one(sql).rows]
        return [tuple(_norm(x) for x in r) for r in engine.execute(sql).fetchall()]
    except Exception as e:
        return f"ERR:{type(e).__name__}:{e}"


@pytest.mark.parametrize("seed", range(3))
def test_aggregate_shapes_match_duckdb(seed):
    """全部聚合/FILTER/DISTINCT/GROUP BY/HAVING 形状与 DuckDB 逐行一致。"""
    lum, duck = _setup(seed)
    for sql in QUERIES:
        assert _run(lum, sql) == _run(duck, sql), sql


@pytest.mark.parametrize("seed", range(2))
def test_group_by_ordinal_and_having_alias(seed):
    """GROUP BY 列序号与 HAVING SELECT 别名按 SQL 标准/DuckDB 解析。"""
    lum, duck = _setup(seed)
    for sql in [
        "SELECT g, COUNT(*) FROM t GROUP BY 1 ORDER BY 1 NULLS LAST",
        "SELECT g, COUNT(*) AS c FROM t GROUP BY g HAVING c > 1 ORDER BY g NULLS LAST",
        "SELECT SUM(v) AS s FROM t GROUP BY g HAVING s > 3 ORDER BY g NULLS LAST",
        "SELECT g, COUNT(*) AS c FROM t GROUP BY 1 HAVING c > 1 ORDER BY 1 NULLS LAST",
    ]:
        assert _run(lum, sql) == _run(duck, sql), sql


def test_group_by_ordinal_out_of_range():
    lum, _ = _setup(0)
    with pytest.raises(NotSupportedError, match="GROUP BY 列序号 3 超出输出列范围"):
        lum.execute_one("SELECT g, COUNT(*) AS c FROM t GROUP BY 3")


def test_negative_control_detects_divergence():
    """负向对照：人为篡改一条聚合结果必须被差分断言检出。"""
    lum, duck = _setup(0)
    sql = "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY g NULLS LAST"
    tampered = "SELECT g, COUNT(*) + 1 FROM t GROUP BY g ORDER BY g NULLS LAST"
    assert _run(lum, sql) == _run(duck, sql)
    assert _run(lum, tampered) != _run(duck, sql)
