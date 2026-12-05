"""``_contains_as_of`` 的扫描语义与开销。

这条检查在**每条语句**上都要走一遍（``_run_locked`` 里用来挡“显式事务内
AS OF”和“写语句带 AS OF”），所以既不能漏，也不能慢：以前用
``dataclasses.fields`` 逐字段 ``getattr``，且一条语句里被调了两次。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import _contains_as_of
from lumendb.sql.parser import parse_sql


def _first(sql: str):
    return parse_sql(sql)[0]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM t",
        "SELECT * FROM t WHERE a = 1",
        "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO t VALUES (1, 'x')",
        "UPDATE t SET a = 1 WHERE b = 2",
        "DELETE FROM t WHERE a = 1",
        "SHOW STORAGE",
        "SHOW CATALOG VERSIONS",
    ],
)
def test_no_as_of_is_not_reported(sql):
    assert _contains_as_of(_first(sql)) is False


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM t AS OF SYSTEM TIME LSN 100",
        "SELECT * FROM (SELECT * FROM t AS OF SYSTEM TIME LSN 100) x",
        "WITH c AS (SELECT * FROM t AS OF SYSTEM TIME LSN 100) SELECT * FROM c",
        "SELECT * FROM t WHERE id IN (SELECT id FROM u AS OF SYSTEM TIME LSN 100)",
        "SELECT * FROM t AS OF SYSTEM TIME LSN 100 UNION SELECT * FROM u",
        "EXPLAIN SELECT * FROM t AS OF SYSTEM TIME LSN 100",
        "INSERT INTO t SELECT * FROM u AS OF SYSTEM TIME LSN 100",
    ],
)
def test_nested_as_of_is_found(sql):
    assert _contains_as_of(_first(sql)) is True


def test_scan_is_cheap_enough_for_every_statement():
    """一次扫描应在几十微秒内：这条路径每条语句都要走。"""
    import timeit

    stmt = _first("SELECT a, b, c FROM t JOIN u ON t.id = u.id WHERE a = 1")
    per = timeit.timeit(lambda: _contains_as_of(stmt), number=2000) / 2000
    assert per < 1e-4, f"扫描耗时 {per * 1e6:.1f}µs，超出预算"
