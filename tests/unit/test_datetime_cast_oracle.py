"""日期时间函数 / CAST 差分 oracle：对齐 DuckDB 公共子集并固化方言差异。

覆盖 DATE_TRUNC 常用粒度、EXTRACT 核心字段、DATE_ADD 全部 13 个粒度、
DATE_DIFF 固定/日历粒度，以及显式 CAST 的兼容类型转换与 3VL。

两套修复点（此前泄漏裸 Python 异常）：
* ``BETWEEN`` 两端与比较值类型不兼容时改为 TypeMismatchError；
* ``DATE_ADD`` 等时间运算越界（如 year 0）改为 TypeMismatchError。

有意方言差异（与 DuckDB 不一致，由本 oracle 显式断言锁定）：
* DATE_TRUNC(century/millennium) 按 Stratum 01 年起算（2001-01-01）；
* EXTRACT(millisecond/microsecond/nanosecond) 返回秒内余数，epoch 返回整数秒；
* DATE_DIFF 固定单位返回浮点，日历单位按完整月/年计数（不按跨月边界），
  且参数顺序为 ``(unit, a, b)`` 计算 ``a - b``（与 DuckDB 相反）；
* CAST 更严格（不做 FLOAT→INT、BOOLEAN→INT、TEXT→BOOLEAN、小数串→INT）。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database
from lumendb.errors import TypeMismatchError

DDL = "CREATE TABLE t (id INT PRIMARY KEY, ts VARCHAR(64), i INT, f DOUBLE, s VARCHAR(16), b BOOLEAN);"

TRUNC_UNITS = [
    "microsecond", "millisecond", "second", "minute", "hour", "day",
    "week", "month", "quarter", "year",
]
EXTRACT_FIELDS = [
    "year", "month", "day", "hour", "minute", "second",
    "dow", "isodow", "week", "quarter", "decade", "century", "millennium",
]
ADD_UNITS = [
    "microsecond", "millisecond", "second", "minute", "hour", "day",
    "week", "month", "quarter", "year", "decade", "century", "millennium",
]
TIMES = [
    "2010-01-01 00:00:00", "2011-02-28 12:34:56", "2012-02-29 23:59:59",
    "2014-03-15 06:07:08", "2016-12-31 23:00:00", "2019-07-04 08:09:10",
    "2020-01-01 00:00:00.123456", "2022-11-30 15:16:17", "2024-05-20 10:11:12",
    "2026-09-09 09:09:09",
]


def _lit(v):
    if v is None:
        return "NULL"
    if isinstance(v, str):
        return "'" + v + "'"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    return str(v)


def _setup(seed, *, cast_rows=False):
    rng = random.Random(94000 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    lum.execute_one(DDL)
    duck.execute(DDL)
    rows = []
    if cast_rows:
        pool = [
            (1, None, 0, 0.0, "0", False),
            (2, None, 42, 1.5, "42", True),
            (3, None, -7, -2.25, "-7", False),
            (4, None, None, None, None, None),
            (5, None, 100, 3.0, "3", True),
            (6, None, 1, 9.75, " 8 ", False),
            (7, None, 0, 0.5, "not_a_number", True),
            (8, None, 12, 4.25, "12", True),
        ]
    else:
        pool = [(i, rng.choice(TIMES)) for i in range(10)]
    for vals in pool:
        if cast_rows:
            row = vals
        else:
            row = (vals[0], vals[1], None, None, None, None)
        lit = ", ".join(_lit(v) for v in row)
        lum.execute_one(f"INSERT INTO t VALUES ({lit})")
        duck.execute(f"INSERT INTO t VALUES ({lit})")
        rows.append(row)
    return lum, duck, rows


@pytest.mark.parametrize("seed", range(2))
def test_datetime_core_matches_duckdb(seed):
    """DATE_TRUNC / EXTRACT / DATE_ADD 在公共子集上与 DuckDB 逐行一致。"""
    lum, duck, _ = _setup(seed)
    try:
        for unit in TRUNC_UNITS:
            lq = f"SELECT id, DATE_TRUNC('{unit}', ts) FROM t ORDER BY id"
            dq = (
                f"SELECT id, epoch_us(date_trunc('{unit}', CAST(ts AS TIMESTAMP))) "
                "FROM t ORDER BY id"
            )
            assert lum.execute_one(lq).rows == duck.execute(dq).fetchall(), lq
        for field in EXTRACT_FIELDS:
            lq = f"SELECT id, EXTRACT({field} FROM ts) FROM t ORDER BY id"
            dq = (
                f"SELECT id, date_part('{field}', CAST(ts AS TIMESTAMP)) "
                "FROM t ORDER BY id"
            )
            assert lum.execute_one(lq).rows == duck.execute(dq).fetchall(), lq
        for unit in ADD_UNITS:
            for n in (-2, -1, 1, 2):
                lq = f"SELECT id, DATE_ADD('{unit}', {n}, ts) FROM t ORDER BY id"
                dq = (
                    "SELECT id, epoch_us(CAST(ts AS TIMESTAMP) + "
                    f"INTERVAL ({n}) {unit}) FROM t ORDER BY id"
                )
                assert lum.execute_one(lq).rows == duck.execute(dq).fetchall(), lq
    finally:
        duck.close()


@pytest.mark.parametrize("seed", range(2))
def test_cast_compatible_subset_matches_duckdb(seed):
    """显式 CAST 的兼容子集（含 NULL 与非法字符串）与 DuckDB 一致。"""
    lum, duck, _ = _setup(seed, cast_rows=True)
    try:
        queries = [
            "SELECT id, CAST(i AS TEXT), CAST(f AS TEXT), CAST(b AS TEXT) FROM t ORDER BY id",
            "SELECT id, CASE WHEN s = 'not_a_number' THEN NULL ELSE CAST(s AS INT) END, "
            "CASE WHEN s = 'not_a_number' THEN NULL ELSE CAST(s AS DOUBLE) END FROM t ORDER BY id",
            "SELECT id, CASE WHEN i IN (0, 1) THEN CAST(i AS BOOLEAN) ELSE NULL END, "
            "CAST(i AS DOUBLE) FROM t ORDER BY id",
            "SELECT id, CAST(i AS VARCHAR(16)), "
            "COALESCE(CASE WHEN s = 'not_a_number' THEN NULL ELSE CAST(s AS INT) END, -1) FROM t ORDER BY id",
        ]
        for q in queries:
            assert lum.execute_one(q).rows == duck.execute(q).fetchall(), q
        # 非法转换串两边都报 SQL 错误，且 LumenDB 不泄漏裸 ValueError
        with pytest.raises(TypeMismatchError):
            lum.execute_one("SELECT CAST('not_a_number' AS INT)")
        with pytest.raises(duckdb.Error):
            duck.execute("SELECT CAST('not_a_number' AS INT)").fetchall()
    finally:
        duck.close()


def test_documented_dialect_differences():
    """有意方言差异由断言锁定，防止后续改动无意漂移。"""
    lum, duck, _ = _setup(0)
    try:
        # century / millennium 按 01 年起算
        q = "SELECT DATE_TRUNC('century', '2005-06-07 08:09:10'), DATE_TRUNC('millennium', '2005-06-07')"
        assert lum.execute_one(q).rows == [(978307200000000, 978307200000000)]
        # EXTRACT 秒内余数与 epoch 整数秒
        q = "SELECT EXTRACT(millisecond FROM '2020-01-01 00:00:00.123456'), EXTRACT(epoch FROM '1970-01-01 00:00:01.5')"
        assert lum.execute_one(q).rows == [(123, 1)]
        # DATE_DIFF 固定单位返回浮点、日历单位按完整月数，且参数顺序为 a - b
        q = "SELECT DATE_DIFF('day', '2020-01-02 12:00:00', '2020-01-01'), DATE_DIFF('month', '2020-02-01', '2020-01-31')"
        assert lum.execute_one(q).rows == [(1.5, 0)]
        # DuckDB 对应语义不同（仅供参考，不要求相等）
        assert duck.execute(
            "SELECT date_diff('month', DATE '2020-01-31', DATE '2020-02-01')"
        ).fetchall() == [(1,)]
        # CAST 严格性：FLOAT→INT、TEXT→BOOLEAN 需绕行
        with pytest.raises(TypeMismatchError):
            lum.execute_one("SELECT CAST(1.5 AS INT)")
        with pytest.raises(TypeMismatchError):
            lum.execute_one("SELECT CAST(TRUE AS INT)")
        with pytest.raises(TypeMismatchError):
            lum.execute_one("SELECT CAST('3.5' AS INT)")
        with pytest.raises(TypeMismatchError):
            lum.execute_one("SELECT CAST('true' AS BOOLEAN)")
        with pytest.raises(TypeMismatchError):
            lum.execute_one("SELECT CAST(42 AS BOOLEAN)")
        assert duck.execute("SELECT CAST(TRUE AS INT)").fetchall() == [(1,)]
        assert duck.execute("SELECT CAST('3.5' AS INT)").fetchall() == [(4,)]
    finally:
        duck.close()


def test_mixed_type_and_overflow_errors_are_sql_errors():
    """混合类型 BETWEEN 与时间越界都报 TypeMismatchError，不泄漏裸 Python 异常。"""
    lum, _, _ = _setup(0, cast_rows=True)
    bad_queries = [
        "SELECT id FROM t WHERE i BETWEEN 0 AND s",
        "SELECT DATE_ADD('millennium', -2, '1970-01-01 00:00:00')",
        "SELECT DATE_ADD('year', 10000, '2020-01-01 00:00:00')",
        "SELECT DATE_TRUNC('day', 'not-a-date')",
    ]
    for q in bad_queries:
        with pytest.raises(TypeMismatchError):
            lum.execute_one(q)
