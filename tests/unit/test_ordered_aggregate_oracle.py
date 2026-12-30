"""有序聚合差分 oracle：对齐 DuckDB 的 STRING_AGG/LIST/ARRAY_AGG 内部 ORDER BY 语义。

覆盖 DISTINCT、FILTER、NULLS FIRST/LAST、多排序键、NULL 分隔符与 GROUP BY ALL；
LIST/ARRAY_AGG 保留 NULL 元素，STRING_AGG 忽略 NULL 值，两向默认 NULLS LAST。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = "CREATE TABLE t (g INT, v INT, s TEXT)"

QUERIES = [
    "SELECT g, STRING_AGG(s, ',' ORDER BY v) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, STRING_AGG(s, ',' ORDER BY v DESC, s) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, STRING_AGG(s, ',' ORDER BY v NULLS FIRST) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, STRING_AGG(DISTINCT s, ',' ORDER BY s) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, GROUP_CONCAT(s, ',' ORDER BY v) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, LIST(v ORDER BY v) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, LIST(v ORDER BY v DESC NULLS LAST) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, LIST(DISTINCT v ORDER BY v) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, ARRAY_AGG(s ORDER BY v, s) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT STRING_AGG(s, '|' ORDER BY v) AS r FROM t",
    "SELECT g, STRING_AGG(s, NULL ORDER BY v) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, STRING_AGG(s, ',' ORDER BY v DESC NULLS FIRST) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, LIST(v ORDER BY v) FILTER (WHERE v IS NOT NULL) AS r FROM t GROUP BY g ORDER BY g NULLS LAST",
    "SELECT g, LIST(v ORDER BY v) AS r FROM t GROUP BY ALL ORDER BY g NULLS LAST",
    "SELECT g, STRING_AGG(s, ',' ORDER BY v) AS r FROM t GROUP BY g HAVING COUNT(*) > 2 ORDER BY g NULLS LAST",
]


def _norm(rows):
    return [tuple(tuple(x) if isinstance(x, list) else x for x in row) for row in rows]


@pytest.mark.parametrize("seed", range(3))
def test_ordered_aggregate_match_duckdb(seed):
    """有序聚合在 NULL、并列、DISTINCT、FILTER 与 NULL 分隔符下对齐 DuckDB。"""
    rng = random.Random(99870 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        rows = [
            (1, 20, 'b'), (1, None, 'x'), (1, 10, 'a'), (1, 20, 'c'),
            (2, None, 'p'), (2, 5, None), (2, 3, 'q'),
            (None, 7, 'z'), (None, 7, 'y'),
        ]
        if seed:
            rows += [
                (
                    rng.choice([1, 2, None]),
                    rng.choice([None, rng.randint(1, 30)]),
                    rng.choice([None, 'a', 'b', 'm', 'z']),
                )
                for _ in range(4)
            ]
        for g, v, s in rows:
            g_lit = "NULL" if g is None else str(g)
            v_lit = "NULL" if v is None else str(v)
            s_lit = "NULL" if s is None else repr(s)
            sql = f"INSERT INTO t VALUES ({g_lit}, {v_lit}, {s_lit})"
            lum.execute_one(sql)
            duck.execute(sql)

        for q in QUERIES:
            expected = _norm(duck.execute(q).fetchall())
            actual = _norm(lum.execute_one(q).rows)
            assert actual == expected, f"seed={seed} query={q}\n  duck={expected}\n  lum ={actual}"
    finally:
        duck.close()


def test_order_by_changes_string_agg_result():
    """负向对照：内部 ORDER BY 必须真实改变拼接顺序。"""
    root = Path(tempfile.mkdtemp())
    db = Database(root / "lumdb")
    db.execute_one(DDL)
    for g, v, s in [(1, 2, 'b'), (1, 1, 'a')]:
        db.execute_one(f"INSERT INTO t VALUES ({g}, {v}, '{s}')")
    asc = db.execute_one("SELECT STRING_AGG(s, ',' ORDER BY v) FROM t").rows
    desc = db.execute_one("SELECT STRING_AGG(s, ',' ORDER BY v DESC) FROM t").rows
    assert asc == [('a,b',)]
    assert desc == [('b,a',)]
