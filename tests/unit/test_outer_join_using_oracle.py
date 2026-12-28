"""OUTER JOIN / USING / NATURAL JOIN 差分 oracle：对齐 DuckDB。

覆盖 LEFT / RIGHT / FULL OUTER JOIN 的 ON 谓词、NULL 传播、过滤与聚合，
USING 单列/多列、NATURAL JOIN、QUALIFIED STAR (l.* / r.*)、未限定名与
`SELECT *` 的 COALESCE 列、以及串联 USING 的连接列合并语义。

修复点：
* parser 此前把 USING 当作表别名吞掉，且 NATURAL JOIN 被误判为缺少 ON；
* binder 此前没有 USING / NATURAL 的 COALESCE 列与星号展开规则，
  串联 USING 时右表连接列与左表 COALESCE 列产生歧义。
"""
from __future__ import annotations

import math
import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = """
CREATE TABLE l (id INT, k INT, v INT, s TEXT);
CREATE TABLE r (id INT, k INT, w INT, s TEXT);
"""

QUERIES = [
    "SELECT l.id, r.id, l.k, r.k, l.v, r.w FROM l LEFT JOIN r ON l.k = r.k ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST, 6 NULLS LAST",
    "SELECT l.id, r.id, l.k, r.k, l.v, r.w FROM l RIGHT JOIN r ON l.k = r.k ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST, 6 NULLS LAST",
    "SELECT l.id, r.id, l.k, r.k, l.v, r.w FROM l FULL OUTER JOIN r ON l.k = r.k ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST, 6 NULLS LAST",
    "SELECT l.id, r.id, l.k, r.k FROM l LEFT JOIN r ON l.k = r.k AND r.w > 0 ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST",
    "SELECT l.id, r.id, l.k, r.k FROM l LEFT JOIN r ON l.k = r.k AND l.v > 0 ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST",
    "SELECT l.id, r.id, l.k, r.k FROM l FULL OUTER JOIN r ON l.k = r.k AND l.v > 0 ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST",
    "SELECT l.id, r.id FROM l LEFT JOIN r ON l.k = r.k WHERE r.id IS NULL ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT l.id, r.id FROM l FULL OUTER JOIN r ON l.k = r.k WHERE l.id IS NULL OR r.id IS NULL ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT COUNT(*), COUNT(l.id), COUNT(r.id), COUNT(l.v), COUNT(r.w) FROM l LEFT JOIN r ON l.k = r.k",
    "SELECT COUNT(*), COUNT(l.id), COUNT(r.id), COUNT(l.v), COUNT(r.w) FROM l FULL OUTER JOIN r ON l.k = r.k",
    "SELECT COALESCE(l.k, r.k) AS kk, COUNT(*), SUM(l.v), SUM(r.w) FROM l FULL OUTER JOIN r ON l.k = r.k GROUP BY kk ORDER BY kk NULLS LAST",
    "SELECT id, l.k, r.k, l.v, r.w FROM l JOIN r USING (id) ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST",
    "SELECT id, l.k, r.k, l.v, r.w FROM l LEFT JOIN r USING (id) ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST",
    "SELECT id, l.k, r.k, l.v, r.w FROM l RIGHT JOIN r USING (id) ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST",
    "SELECT id, l.k, r.k, l.v, r.w FROM l FULL OUTER JOIN r USING (id) ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST",
    "SELECT id, k, l.v, r.w FROM l INNER JOIN r USING (id, k) ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST",
    "SELECT id, k, l.v, r.w FROM l FULL OUTER JOIN r USING (id, k) ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST",
    "SELECT * FROM l NATURAL JOIN r ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST",
    "SELECT * FROM l NATURAL LEFT JOIN r ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST",
    "SELECT * FROM l NATURAL FULL OUTER JOIN r ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST",
    "SELECT l.id, r.id, l.k, r.k FROM l NATURAL FULL OUTER JOIN r ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST",
    "SELECT l.*, r.* FROM l FULL OUTER JOIN r USING (id) ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST, 6 NULLS LAST, 7 NULLS LAST, 8 NULLS LAST",
    "SELECT id, COUNT(*), SUM(l.v), SUM(r.w) FROM l LEFT JOIN r USING (id) GROUP BY id ORDER BY 1 NULLS LAST",
    "SELECT s FROM l NATURAL JOIN r ORDER BY 1 NULLS LAST",
    "SELECT * FROM l JOIN r USING (id, k) JOIN l l2 USING (id, k) ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5 NULLS LAST, 6 NULLS LAST, 7 NULLS LAST, 8 NULLS LAST",
    "SELECT l.id, r.id, l2.id FROM l LEFT JOIN r ON l.k = r.k LEFT JOIN l l2 ON l.k = l2.k AND l2.id < l.id ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST",
    "SELECT l.id, r.id FROM l LEFT JOIN r ON l.k = r.k AND r.w IS NULL ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT l.id, r.id FROM l FULL OUTER JOIN r ON l.k = r.k AND r.w IS NULL AND l.v IS NOT NULL ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT l.id, r.id, l.v + r.w AS total FROM l FULL OUTER JOIN r ON l.k = r.k ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST",
    "SELECT l.id, r.id FROM l JOIN r ON l.k = r.k OR l.v = r.w ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT l.id, r.id FROM l LEFT JOIN r ON l.k > r.k ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT l.id, r.id FROM l FULL OUTER JOIN r ON l.k >= r.k AND l.v <= r.w ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT l.id, r.id FROM l LEFT JOIN r ON TRUE ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT l.id, r.id FROM l FULL OUTER JOIN r ON FALSE ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT count(*) FROM (SELECT l.id AS a, r.id AS b FROM l FULL OUTER JOIN r ON l.k = r.k) x",
    "SELECT a, b FROM (SELECT l.id AS a, r.id AS b FROM l FULL OUTER JOIN r ON l.k = r.k) x ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT l.s, r.s FROM l FULL OUTER JOIN r ON l.s = r.s ORDER BY 1 NULLS LAST, 2 NULLS LAST",
    "SELECT l.id, r.id FROM l FULL OUTER JOIN r ON l.k = r.k ORDER BY l.id NULLS LAST, r.id NULLS LAST LIMIT 5 OFFSET 2",
]


def _norm(v):
    if isinstance(v, float):
        return "NaN" if math.isnan(v) else round(v, 6)
    return v


def _lit(value):
    return "NULL" if value is None else (f"'{value}'" if isinstance(value, str) else str(value))


@pytest.mark.parametrize("seed", range(3))
def test_outer_join_using_matches_duckdb(seed):
    """OUTER JOIN / USING / NATURAL JOIN 在含 NULL 的数据上完全一致。"""
    rng = random.Random(77000 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        pool_l = [(1, 1, 5, "a"), (2, 1, None, "b"), (3, 2, 0, ""), (4, None, 3, "c"), (None, 2, -1, None)]
        pool_r = [(1, 1, 5, "a"), (2, 3, None, "b"), (3, 2, 0, "d"), (None, None, 2, "c"), (5, 2, -1, None)]
        for _ in range(4):
            pool_l.append((
                rng.choice([None, 1, 2, 3, 6]), rng.choice([None, 1, 2, 3]),
                rng.choice([None, -1, 0, 5]), rng.choice([None, "", "a", "c"]),
            ))
            pool_r.append((
                rng.choice([None, 1, 2, 3, 7]), rng.choice([None, 1, 2, 3]),
                rng.choice([None, -1, 0, 5]), rng.choice([None, "", "a", "b"]),
            ))
        for row in pool_l:
            lit = ", ".join(_lit(v) for v in row)
            lum.execute_one(f"INSERT INTO l VALUES ({lit})")
            duck.execute(f"INSERT INTO l VALUES ({lit})")
        for row in pool_r:
            lit = ", ".join(_lit(v) for v in row)
            lum.execute_one(f"INSERT INTO r VALUES ({lit})")
            duck.execute(f"INSERT INTO r VALUES ({lit})")
        for query in QUERIES:
            expected = [_norm(x) for x in duck.execute(query).fetchall()]
            actual = [_norm(x) for x in lum.execute_one(query).rows]
            assert actual == expected, query
    finally:
        duck.close()
