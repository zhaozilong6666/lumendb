"""MODE / ARG_MAX / ARG_MIN / APPROX_COUNT_DISTINCT 差分对齐测试。

对齐 DuckDB 的边界语义：MODE 忽略 NULL（平手顺序由哈希表决定，属于实现
定义行为，因此严格差分用例使用唯一众数）；ARG_MAX/ARG_MIN 忽略键为 NULL
的行、平手保留先出现者；APPROX_COUNT_DISTINCT 用精确去重计数实现（误差
0，严格强于近似要求）。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import TypeMismatchError


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "db")
    database.execute_one("CREATE TABLE t (g INT, a INT, b DOUBLE, s VARCHAR(32))")
    database.execute_one(
        "INSERT INTO t VALUES "
        "(1, 2, 10, 'x'), (1, 2, 30, 'y'), (1, 1, 30, 'z'), "
        "(2, 2, NULL, 'a'), (2, 5, 30, 'b'), (2, NULL, 30, 'a'), "
        "(3, NULL, NULL, NULL)"
    )
    yield database
    database.close()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT MODE(a), MODE(b), MODE(s) FROM t",
        "SELECT ARG_MAX(a, b), ARG_MIN(a, b) FROM t",
        "SELECT ARG_MAX(s, b), ARG_MIN(s, b) FROM t",
        "SELECT APPROX_COUNT_DISTINCT(a), APPROX_COUNT_DISTINCT(s) FROM t",
        "SELECT g, MODE(a), ARG_MAX(s, b), APPROX_COUNT_DISTINCT(a) "
        "FROM t GROUP BY g ORDER BY g",
        "SELECT MODE(a) FILTER (WHERE g = 1), ARG_MAX(a, b) FILTER (WHERE g = 2) FROM t",
        "SELECT MODE(s) FROM (SELECT 'b' AS s UNION ALL SELECT 'a' "
        "UNION ALL SELECT 'a' UNION ALL SELECT 'a') AS q",
        "SELECT MODE(x) FROM (VALUES (2), (1), (1), (1)) AS v(x)",
        "SELECT ARG_MAX(a, b) FROM (VALUES (1, 10), (2, 10)) AS v(a, b)",
    ],
)
def test_differential_against_duckdb(db, sql):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    try:
        setup = [
            "CREATE TABLE t (g INT, a INT, b DOUBLE, s VARCHAR(32))",
            "INSERT INTO t VALUES "
            "(1, 2, 10, 'x'), (1, 2, 30, 'y'), (1, 1, 30, 'z'), "
            "(2, 2, NULL, 'a'), (2, 5, 30, 'b'), (2, NULL, 30, 'a'), "
            "(3, NULL, NULL, NULL)",
        ]
        for s in setup:
            con.execute(s)
        expected = con.execute(sql).fetchall()
    finally:
        con.close()
    assert db.execute_one(sql).rows == expected, sql


def test_mode_ties_are_valid_modes(db):
    """平手时允许任一众数，但必须属于最高频集合且忽略 NULL。"""
    db.execute_one("CREATE TABLE tie (x INT)")
    db.execute_one("INSERT INTO tie VALUES (2), (1), (1), (2), (NULL), (NULL)")
    assert db.execute_one("SELECT MODE(x) FROM tie").rows in ([(1,)], [(2,)])
    assert db.execute_one("SELECT MODE(x) FROM tie WHERE x IS NULL").rows == [(None,)]


def test_error_paths(db):
    """参数个数与类型错误路径。"""
    with pytest.raises(TypeMismatchError):
        db.execute_one("SELECT ARG_MAX(a) FROM t")
    with pytest.raises(TypeMismatchError):
        db.execute_one("SELECT ARG_MAX(a, s) FROM t")
    with pytest.raises(TypeMismatchError):
        db.execute_one("SELECT MODE(a, b) FROM t")
    with pytest.raises(TypeMismatchError):
        db.execute_one("SELECT APPROX_COUNT_DISTINCT(a, b) FROM t")
