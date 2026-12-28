"""SELECT DISTINCT ON (expr, ...) 差分 oracle：对齐 DuckDB。

覆盖单键/多键、ASC/DESC、NULLS FIRST/LAST、表达式键、WHERE 过滤、
ORDER BY 别名与隐藏列、LIMIT/OFFSET、无 ORDER BY 以及 DISTINCT ON 与
普通 DISTINCT 的语义差异。ORDER BY 决定每个键组保留哪一行，DISTINCT ON
在排序之后流式去重，最后才剥除隐藏的 ON/ORDER BY 键列。
无 ORDER BY 的 DISTINCT ON 在 DuckDB 中代表行不确定，不纳入差分集合。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb

from lumendb.engine.database import Database

DDL = "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s VARCHAR(64));"

QUERIES = [
    "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a NULLS LAST, b NULLS LAST",
    "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a NULLS LAST, b DESC NULLS LAST",
    "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a DESC NULLS LAST, b NULLS LAST",
    "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a NULLS FIRST, id NULLS LAST",
    "SELECT DISTINCT ON (a, b) a, b, s FROM t ORDER BY a NULLS LAST, b NULLS LAST, id NULLS LAST",
    "SELECT DISTINCT ON (a, b) a, b, s FROM t ORDER BY a NULLS LAST, b DESC NULLS LAST, id NULLS LAST",
    "SELECT DISTINCT ON (a + b) a, b FROM t ORDER BY a + b NULLS LAST, id NULLS LAST",
    "SELECT DISTINCT ON (s) id, s FROM t ORDER BY s NULLS LAST, b DESC NULLS LAST, id NULLS LAST",
    "SELECT DISTINCT ON (a) a, b FROM t WHERE a IS NOT NULL ORDER BY a NULLS LAST, b NULLS LAST",
    "SELECT DISTINCT ON (a) a, b FROM t WHERE b > 10 ORDER BY a NULLS LAST, b DESC NULLS LAST",
    "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a NULLS LAST, b NULLS LAST LIMIT 2",
    "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a NULLS LAST, b NULLS LAST LIMIT 2 OFFSET 1",
    "SELECT DISTINCT ON (a) a AS k, b FROM t ORDER BY k NULLS LAST, b NULLS LAST",
    "SELECT DISTINCT ON (a) a, b, id FROM t ORDER BY a NULLS LAST, b NULLS LAST, id NULLS LAST",
    "SELECT DISTINCT ON (a) * FROM t ORDER BY a NULLS LAST, id NULLS LAST",
    "SELECT DISTINCT ON (a) a, b FROM t ORDER BY b NULLS LAST, a NULLS LAST",
    "SELECT DISTINCT ON (COALESCE(a, b)) a, b FROM t ORDER BY COALESCE(a, b) NULLS LAST, id NULLS LAST",
    "SELECT DISTINCT ON (1) a, b FROM t ORDER BY a NULLS LAST, b DESC NULLS LAST",
    "SELECT DISTINCT ON (2) a, b FROM t ORDER BY b DESC NULLS LAST, a NULLS LAST",
    "SELECT DISTINCT ON (1, 2) a, b, id FROM t ORDER BY a NULLS LAST, b DESC NULLS LAST, id NULLS LAST",
]


def _insert_rows(lum, duck, rows):
    for i, a, b, s in rows:
        av = "NULL" if a is None else str(a)
        sv = "NULL" if s is None else repr(s)
        lum.execute_one(f"INSERT INTO t VALUES ({i}, {av}, {b}, {sv})")
        duck.execute(f"INSERT INTO t VALUES ({i}, {av}, {b}, {sv})")


def test_distinct_on_oracle():
    """DuckDB 差分校验：确定性样本 + 3 组随机种子。"""
    datasets = [
        [
            (1, 1, 10, "x"),
            (2, 1, 11, "y"),
            (3, 2, 10, "x"),
            (4, None, 12, None),
            (5, 2, 11, "y"),
            (6, 3, 9, ""),
        ]
    ]
    for seed in (11, 29, 47):
        rng = random.Random(seed)
        datasets.append(
            [
                (
                    i,
                    rng.choice([None, 1, 1, 2, 2, 3]),
                    rng.choice([8, 9, 10, 11, 12]),
                    rng.choice([None, "", "x", "y"]),
                )
                for i in range(1, 31)
            ]
        )
    for rows in datasets:
        root = Path(tempfile.mkdtemp())
        lum = Database(root / "lumdb")
        duck = duckdb.connect(str(root / "duckdb"))
        try:
            lum.execute_one(DDL)
            duck.execute(DDL)
            _insert_rows(lum, duck, rows)
            for query in QUERIES:
                assert lum.execute_one(query).rows == duck.execute(query).fetchall(), query
        finally:
            duck.close()
            lum.close()


def test_distinct_on_differs_from_plain_distinct():
    """负向对照：DISTINCT ON 保留整行与键组首行，不等于按输出列普通去重。"""
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    try:
        lum.execute_one(DDL)
        for i, a, b, s in [(1, 1, 10, "x"), (2, 1, 11, "y"), (3, 2, 10, "x")]:
            sv = "NULL" if s is None else repr(s)
            lum.execute_one(f"INSERT INTO t VALUES ({i}, {a}, {b}, {sv})")
        distinct_on = lum.execute_one(
            "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a NULLS LAST, b DESC NULLS LAST"
        ).rows
        assert distinct_on == [(1, 11), (2, 10)]
        plan = "\n".join(
            r[0] for r in lum.execute_one(
                "EXPLAIN SELECT DISTINCT ON (a) a, b FROM t ORDER BY a NULLS LAST, b DESC NULLS LAST"
            ).rows
        )
        assert "Distinct ON" in plan
    finally:
        lum.close()
