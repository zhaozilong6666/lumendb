"""窗口函数差分 oracle：排名分布、NTH_VALUE 与多列 RANGE 帧对齐 DuckDB。

覆盖范围：ROW_NUMBER/RANK/DENSE_RANK/NTILE/PERCENT_RANK/CUME_DIST、
LAG/LEAD/FIRST_VALUE/LAST_VALUE/NTH_VALUE、ROWS/RANGE 显式帧、分区与命名窗口。

两个方言差异在查询生成层显式对齐，避免把合法差异误判成 bug：
* LumenDB 沿 PostgreSQL 默认 ASC NULLS LAST / DESC NULLS FIRST；
  DuckDB 默认两向都是 NULLS LAST。所以 DESC 查询显式补 ``NULLS FIRST``。
* 带数值偏移的 RANGE 帧和 ROWS 帧需要确定性 tie-break，LumenDB 侧统一
  追加 ``, id``；DuckDB 禁止多列 ORDER BY 配 RANGE 数值偏移，这类查询
  保持单列 ORDER BY。
"""
from __future__ import annotations

import random
import re
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError, TypeMismatchError

DDL = "CREATE TABLE t (id INT PRIMARY KEY, grp INT, k INT, v INT)"

QUERIES = [
    "SELECT id, ROW_NUMBER() OVER (ORDER BY k) FROM t ORDER BY id",
    "SELECT id, RANK() OVER (ORDER BY k) FROM t ORDER BY id",
    "SELECT id, DENSE_RANK() OVER (ORDER BY k) FROM t ORDER BY id",
    "SELECT id, PERCENT_RANK() OVER (ORDER BY k) FROM t ORDER BY id",
    "SELECT id, CUME_DIST() OVER (ORDER BY k) FROM t ORDER BY id",
    "SELECT id, NTILE(3) OVER (ORDER BY k) FROM t ORDER BY id",
    "SELECT id, SUM(v) OVER (ORDER BY k) FROM t ORDER BY id",
    "SELECT id, SUM(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id",
    "SELECT id, SUM(v) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id",
    "SELECT id, SUM(v) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t ORDER BY id",
    "SELECT id, COUNT(*) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t ORDER BY id",
    "SELECT id, AVG(v) OVER (ORDER BY k RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) FROM t ORDER BY id",
    "SELECT id, MIN(v) OVER (ORDER BY k DESC RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t ORDER BY id",
    "SELECT id, MAX(v) OVER (ORDER BY k DESC ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t ORDER BY id",
    "SELECT id, SUM(v) OVER (PARTITION BY grp ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t ORDER BY id",
    "SELECT id, SUM(v) OVER (PARTITION BY grp ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id",
    "SELECT id, LAG(v) OVER (ORDER BY k) FROM t ORDER BY id",
    "SELECT id, LAG(v, 2, -1) OVER (PARTITION BY grp ORDER BY k DESC) FROM t ORDER BY id",
    "SELECT id, LEAD(v, 1, -1) OVER (ORDER BY k NULLS LAST) FROM t ORDER BY id",
    "SELECT id, FIRST_VALUE(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t ORDER BY id",
    "SELECT id, LAST_VALUE(v) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t ORDER BY id",
    "SELECT id, NTH_VALUE(v, 2) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t ORDER BY id",
    "SELECT id, NTH_VALUE(v, 2) OVER (ORDER BY k) FROM t ORDER BY id",
    "SELECT id, NTH_VALUE(v, 3) OVER (ORDER BY k DESC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t ORDER BY id",
    "SELECT id, SUM(v) OVER (ORDER BY k NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id",
    "SELECT id, SUM(v) OVER (ORDER BY k DESC NULLS LAST RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t ORDER BY id",
    "SELECT id, grp, k, SUM(v) OVER w1, COUNT(*) OVER w1 FROM t WINDOW w1 AS (PARTITION BY grp ORDER BY k RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY id",
    "SELECT id, ROW_NUMBER() OVER (ORDER BY k) + RANK() OVER (ORDER BY k DESC) FROM t ORDER BY id",
    "SELECT id, PERCENT_RANK() OVER (PARTITION BY grp ORDER BY k) FROM t ORDER BY id",
    "SELECT id, CUME_DIST() OVER (PARTITION BY grp ORDER BY k DESC NULLS FIRST) FROM t ORDER BY id",
    "SELECT id, PERCENT_RANK() OVER () FROM t ORDER BY id",
    "SELECT id, CUME_DIST() OVER () FROM t ORDER BY id",
]


def _lit(value):
    return "NULL" if value is None else str(value)


def _normalize(query: str) -> str:
    q = re.sub(r"ORDER BY k DESC(?! NULLS)", "ORDER BY k DESC NULLS FIRST", query)
    if " RANGE " in q:
        return q
    return re.sub(
        r"(ORDER BY k(?: DESC)?(?: NULLS (?:FIRST|LAST))?)(?!, id)", r"\1, id", q
    )


def _rows(rows):
    return [tuple(round(v, 9) if isinstance(v, float) else v for v in row) for row in rows]


@pytest.mark.parametrize("seed", range(5))
def test_window_functions_match_duckdb(seed):
    """所有支持的窗口形状在含并列与 NULL 的数据上与 DuckDB 完全一致。"""
    rng = random.Random(90000 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        for i in range(12):
            vals = (
                i,
                rng.choice([None, 1, 2]),
                rng.choice([None, -1, 0, 1, 1, 2, 2, 3]),
                rng.choice([None, 1, 2, 5, 10]),
            )
            lit = ", ".join(_lit(v) for v in vals)
            lum.execute_one(f"INSERT INTO t VALUES ({lit})")
            duck.execute(f"INSERT INTO t VALUES ({lit})")
        for query in QUERIES:
            q = _normalize(query)
            assert _rows(lum.execute_one(q).rows) == _rows(duck.execute(q).fetchall()), q
    finally:
        lum.close()
        duck.close()


def test_desc_nulls_default_follows_postgresql():
    """默认 DESC 的 NULL 排在前面（PostgreSQL 语义，与 DuckDB 相反）。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    try:
        lum.execute_one(DDL)
        for vals in [(0, 1, None, 1), (1, 1, 1, 2), (2, 1, 2, 3)]:
            lum.execute_one(f"INSERT INTO t VALUES ({', '.join(_lit(v) for v in vals)})")
        rows = list(lum.execute_one("SELECT id, ROW_NUMBER() OVER (ORDER BY k DESC) FROM t ORDER BY id").rows)
        assert rows == [(0, 1), (1, 3), (2, 2)]
    finally:
        lum.close()


@pytest.mark.parametrize(
    ("query", "error"),
    [
        ("SELECT PERCENT_RANK(v) OVER (ORDER BY k) FROM t", TypeMismatchError),
        ("SELECT NTH_VALUE(v, 0) OVER (ORDER BY k) FROM t", TypeMismatchError),
        ("SELECT NTH_VALUE(v) OVER (ORDER BY k) FROM t", TypeMismatchError),
        (
            "SELECT SUM(v) OVER (ORDER BY k, id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
            NotSupportedError,
        ),
        (
            "SELECT SUM(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t WHERE ROW_NUMBER() OVER () > 0",
            NotSupportedError,
        ),
    ],
)
def test_window_argument_validation(query, error):
    """非法窗口参数必须给出明确错误而不是静默错结果。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    try:
        lum.execute_one(DDL)
        with pytest.raises(error):
            lum.execute_one(query)
    finally:
        lum.close()
