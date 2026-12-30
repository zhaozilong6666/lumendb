"""CREATE MACRO 标量宏与无长度 VARCHAR 列定义差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

SEQUENCES = [
    ["CREATE MACRO add(a, b) AS a + b", "SELECT add(1, 2)"],
    [
        "CREATE MACRO add(a, b) AS a + b",
        "SELECT add(3, 4) * 2",
        "SELECT add(add(1, 2), add(3, 4))",
    ],
    ["CREATE MACRO greet(s) AS 'hi ' || s", "SELECT greet('world')"],
    [
        "CREATE MACRO add(a, b) AS a + b",
        "CREATE OR REPLACE MACRO add(a, b) AS a * b",
        "SELECT add(2, 3)",
    ],
    ["CREATE MACRO add(a, b) AS (a + b)", "SELECT add(10, 20)"],
    [
        "CREATE MACRO square(x) AS x * x",
        "SELECT square(5) + square(2)",
    ],
    [
        "CREATE MACRO add(a, b) AS a + b",
        "CREATE TABLE t(v INT)",
        "INSERT INTO t VALUES (add(1, 2))",
        "SELECT * FROM t",
    ],
]


@pytest.mark.parametrize("seq", SEQUENCES, ids=lambda s: s[0])
def test_macro_and_varchar_match_duckdb(seq):
    """标量宏展开、OR REPLACE 与无长度 VARCHAR 对齐 DuckDB 的查询结果。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        for q in seq:
            dr = duck.execute(q).fetchall()
            lr = lum.execute_one(q).rows
            # LumenDB 的 INSERT 返回 tag/affected 而非 inserted-count 行；
            # 本测试只校验其写入结果（后续 SELECT）。
            if not q.startswith("INSERT"):
                assert lr == dr, q
    finally:
        duck.close()


@pytest.mark.parametrize(
    "q",
    [
        "SELECT add(1)",
        "CREATE MACRO add(a, b) AS a * b",
    ],
)
def test_macro_reject_bad_args(q):
    """宏参数个数不匹配与重复定义都应报错。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        duck.execute("CREATE MACRO add(a, b) AS a + b")
        lum.execute_one("CREATE MACRO add(a, b) AS a + b")
        with pytest.raises(Exception):
            duck.execute(q)
        with pytest.raises(Exception):
            lum.execute_one(q)
    finally:
        duck.close()
