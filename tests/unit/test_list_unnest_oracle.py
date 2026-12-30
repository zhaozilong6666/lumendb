"""列表字面量/下标/列表函数/UNNEST 差分 oracle：对齐 DuckDB 语义。

下标从 1 开始、负数从尾计、0/越界/NULL 得 NULL；多个 UNNEST 按位置 zip 并补 NULL；
空列表或全 NULL 列表展开为 0 行。
"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

DDL = "CREATE TABLE t (g INT, v INT)"
BASE_DATA = [(1, 10), (1, 20), (2, None), (3, 30)]

QUERIES = [
    "SELECT [1, 2, 3]",
    "SELECT ['a', NULL, 'b']",
    "SELECT []",
    "SELECT LIST_VALUE(1, 2, 3)",
    "SELECT [1, 2, 3][2]",
    "SELECT [1, 2, 3][-1]",
    "SELECT [1, 2, 3][0]",
    "SELECT [1, 2, 3][9]",
    "SELECT [1, 2, 3][NULL]",
    "SELECT LENGTH([1, 2, 3])",
    "SELECT CARDINALITY([1, 2, 3])",
    "SELECT LENGTH('abc')",
    "SELECT LIST_CONTAINS([1, 2, 3], 2)",
    "SELECT LIST_CONTAINS([1, NULL, 3], NULL)",
    "SELECT LIST_EXTRACT([1, 2, 3], 2)",
    "SELECT [1, 2] || [3, 4]",
    "SELECT UNNEST([1, 2, 3])",
    "SELECT UNNEST([])",
    "SELECT g, UNNEST(LIST(v ORDER BY v)) FROM t GROUP BY g ORDER BY g",
    "SELECT g, UNNEST([1, 2]) FROM t ORDER BY g",
    "SELECT UNNEST([1, 2]) AS a, UNNEST([3, 4]) AS b",
    "SELECT UNNEST([1, 2, 3]) AS a, UNNEST([4, 5]) AS b",
    "SELECT g, LIST(v ORDER BY v)[1] FROM t GROUP BY g ORDER BY g NULLS LAST",
]


def _norm(rows):
    return [tuple(tuple(x) if isinstance(x, list) else x for x in row) for row in rows]


@pytest.mark.parametrize("seed", range(3))
def test_list_unnest_match_duckdb(seed):
    """列表字面量、下标、列表函数与 UNNEST 在并列/NULL 数据下对齐 DuckDB。"""
    rng = random.Random(99890 + seed)
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    try:
        lum.execute_one(DDL)
        duck.execute(DDL)
        rows = list(BASE_DATA)
        if seed:
            rows += [(rng.choice([1, 2, 3, None]), rng.choice([None, rng.randint(1, 30)])) for _ in range(3)]
        for g, v in rows:
            sql = f"INSERT INTO t VALUES ({'NULL' if g is None else g}, {'NULL' if v is None else v})"
            lum.execute_one(sql)
            duck.execute(sql)

        for q in QUERIES:
            expected = _norm(duck.execute(q).fetchall())
            actual = _norm(lum.execute_one(q).rows)
            assert actual == expected, f"seed={seed} query={q}\n  duck={expected}\n  lum ={actual}"
    finally:
        duck.close()


def test_unnest_expands_rows():
    """负向对照：UNNEST 必须把单行的列表展开成多行。"""
    root = Path(tempfile.mkdtemp())
    db = Database(root / "lumdb")
    assert db.execute_one("SELECT UNNEST([10, 20, 30])").rows == [(10,), (20,), (30,)]


DDL_T = "CREATE TABLE t(id INT, a INT, b INT)"
LATERAL_DATA = [(1, 10, 20), (2, None, 30), (3, 40, None)]

LATERAL_QUERIES = [
    "SELECT x FROM UNNEST([1, 2, 3]) AS u(x)",
    "SELECT x FROM UNNEST([]) AS u(x)",
    "SELECT id, u.x FROM t, UNNEST([a, b]) AS u(x) WHERE u.x IS NOT NULL ORDER BY id, u.x",
    "SELECT id, u.x FROM t, LATERAL (SELECT a AS x UNION ALL SELECT b AS x) u ORDER BY id, u.x",
    "SELECT t.id, u.x FROM t JOIN LATERAL (SELECT t.a + v AS x FROM UNNEST([1, 2]) v) u ON u.x > 0 ORDER BY t.id, u.x",
    "SELECT id, x FROM t, LATERAL (SELECT unnest([a, b]) AS x) u ORDER BY id, x NULLS LAST",
    "SELECT id, u.x FROM t LEFT JOIN LATERAL (SELECT a + k AS x FROM UNNEST([1, 2]) k) u ON u.x > 12 ORDER BY id, u.x NULLS LAST",
    "SELECT x FROM UNNEST(LIST_VALUE(1, 2, 3)) u(x) ORDER BY x DESC",
    "SELECT t.id, u.s FROM t CROSS JOIN LATERAL (SELECT SUM(x) AS s FROM UNNEST([t.a, t.b]) v(x)) u ORDER BY t.id",
    "SELECT t.id, u.x, w.y FROM t, LATERAL (SELECT v AS x FROM UNNEST([t.a, t.b]) v) u, LATERAL (SELECT u.x + 1 AS y FROM UNNEST([1, 2]) z) w ORDER BY t.id, u.x, w.y",
    "SELECT unnest FROM UNNEST([1, 2])",
    "SELECT t.id, u.x FROM t, LATERAL (SELECT v AS x FROM UNNEST([1, 2, 3]) v WHERE v <= t.id) u ORDER BY t.id, u.x",
    "SELECT t.id, u.x FROM t JOIN (SELECT 10 AS k) s ON t.id > 0 JOIN LATERAL (SELECT t.a + s.k AS x FROM UNNEST([1]) v) u ON u.x > 0 ORDER BY t.id",
    "SELECT t.id, u.x FROM t, LATERAL (SELECT (SELECT MAX(v) FROM UNNEST([t.a, t.b]) v) AS x FROM UNNEST([1]) z) u ORDER BY t.id",
    "SELECT u.x, t.a FROM UNNEST([10, 40]) u(x) JOIN t ON t.a = u.x ORDER BY u.x",
]

SLICE_QUERIES = [
    "SELECT [1, 2, 3][1:2]",
    "SELECT [1, 2, 3][:2]",
    "SELECT [1, 2, 3][2:]",
    "SELECT [1, 2, 3][:]",
    "SELECT [1, 2, 3][-2:-1]",
    "SELECT [1, 2, 3][0:2]",
    "SELECT [1, 2, 3][3:1]",
    "SELECT [1, 2, 3][5:9]",
    "SELECT [1, 2, 3][NULL:2]",
    "SELECT [1, 2, 3][1:NULL]",
    "SELECT 'abcdef'[2:4]",
    "SELECT [1, 2, 3][-5:2]",
    "SELECT [1, 2, 3][2:99]",
    "SELECT [1, 2, 3][-1:-1]",
    "SELECT [1, 2, 3][1:-4]",
    "SELECT [1, 2, 3][2:2]",
]

LIST_TYPE_QUERIES = [
    "SELECT [1, 2, 3][1] + [4, 5, 6][1]",
    "SELECT [1, 2, 3][1:2] || [4]",
    "SELECT LIST_EXTRACT([1, 2, 3], 2) + 5",
    "SELECT 'abc'[1] || 'd'",
    "SELECT [1, 2, 3][1] * 2",
    "SELECT [1, 2, 3][:2][2] + 1",
    "SELECT LIST_CONCAT([1, 2], [3])",
    "SELECT LIST_CONCAT([1, 2], NULL)",
    "SELECT LIST_CONCAT(NULL, [3])",
    "SELECT LIST_CONCAT(NULL, NULL)",
    "SELECT LIST_CONCAT([1], [2], [3])",
    "SELECT LIST_CONCAT([])",
    "SELECT ARRAY_LENGTH([])",
    "SELECT ARRAY_LENGTH(NULL)",
    "SELECT ARRAY_LENGTH([1, 2, 3])",
    "SELECT LIST_CONCAT([1, 2], [3])[3] + 1",
]

LIST_FUNCTION_QUERIES = [
    "SELECT ARRAY[1, 2, 3]",
    "SELECT ARRAY['a', 'b']",
    "SELECT ARRAY[]",
    "SELECT ARRAY[1, 2, 3][2]",
    "SELECT ARRAY[1, 2, 3][1:2]",
    "SELECT ARRAY[1, 2] || ARRAY[3, 4]",
    "SELECT LENGTH(ARRAY[1, 2, 3])",
    "SELECT UNNEST(ARRAY[1, 2, 3])",
    "SELECT x FROM UNNEST(ARRAY[10, 20]) AS u(x)",
    "SELECT ARRAY[ARRAY[1, 2], ARRAY[3]]",
    "SELECT ARRAY[1 + 2, 3 * 4]",
    "SELECT ARRAY[1, 2] = [1, 2]",
    "SELECT LIST_SORT([3, 1, 2])",
    "SELECT LIST_SORT([3, NULL, 1, 2])",
    "SELECT LIST_SORT([])",
    "SELECT LIST_SORT(NULL)",
    "SELECT LIST_REVERSE([1, 2, 3])",
    "SELECT LIST_REVERSE([])",
    "SELECT LIST_REVERSE(NULL)",
    "SELECT LIST_DISTINCT([1, 2, 2, 3])",
    "SELECT LIST_DISTINCT([3, NULL, 3, NULL, 1])",
    "SELECT LIST_DISTINCT([])",
    "SELECT LIST_DISTINCT(NULL)",
    "SELECT LIST_SLICE([1, 2, 3, 4], 2, 3)",
    "SELECT LIST_SLICE([1, 2, 3, 4], -2, 3)",
    "SELECT LIST_SLICE([1, 2, 3, 4], 2, 100)",
    "SELECT LIST_SLICE([1, 2, 3, 4], 0, 2)",
    "SELECT LIST_SLICE([1, 2, 3, 4], 3, 2)",
    "SELECT LIST_SLICE([1, 2, 3, 4], NULL, 2)",
    "SELECT LIST_SLICE([1, 2, 3, 4], 2, NULL)",
    "SELECT LIST_APPEND([1, 2], 3)",
    "SELECT LIST_APPEND([1, 2], NULL)",
    "SELECT LIST_APPEND(NULL, 3)",
    "SELECT LIST_PREPEND(0, [1, 2])",
    "SELECT LIST_PREPEND(NULL, [1, 2])",
    "SELECT LIST_PREPEND(0, NULL)",
    "SELECT LIST_SORT([1, 2])[2] + 1",
    "SELECT LIST_APPEND([1, 2], 3)[3] * 2",
]


def _oracle_pair():
    root = Path(tempfile.mkdtemp())
    lum = Database(root / "lumdb")
    duck = duckdb.connect(str(root / "duckdb"))
    lum.execute_one(DDL_T)
    duck.execute(DDL_T)
    for i, a, b in LATERAL_DATA:
        sql = f"INSERT INTO t VALUES ({i}, {'NULL' if a is None else a}, {'NULL' if b is None else b})"
        lum.execute_one(sql)
        duck.execute(sql)
    return lum, duck


@pytest.mark.parametrize("q", LATERAL_QUERIES)
def test_from_unnest_lateral_match_duckdb(q):
    """FROM UNNEST / LATERAL 的列别名、逐左行重算与外层引用对齐 DuckDB。"""
    lum, duck = _oracle_pair()
    try:
        assert _norm(lum.execute_one(q).rows) == _norm(duck.execute(q).fetchall()), q
    finally:
        duck.close()


def test_list_concat_rejects_non_list():
    """LIST_CONCAT 的非列表参数在 DuckDB 与 LumenDB 中都应报错。"""
    lum, duck = _oracle_pair()
    try:
        with pytest.raises(Exception):
            duck.execute("SELECT LIST_CONCAT(1, [2])")
        with pytest.raises(Exception):
            lum.execute_one("SELECT LIST_CONCAT(1, [2])")
    finally:
        duck.close()


@pytest.mark.parametrize(
    "q",
    [
        "SELECT LIST_SORT([3, 1, 2], TRUE)",
        "SELECT LIST_SLICE([1, 2, 3, 4], 2)",
    ],
)
def test_list_functions_reject_bad_arity(q):
    """DuckDB 与 LumenDB 都拒绝 LIST_SORT 的布尔第二参数和 LIST_SLICE 的两参数形式。"""
    lum, duck = _oracle_pair()
    try:
        with pytest.raises(Exception):
            duck.execute(q)
        with pytest.raises(Exception):
            lum.execute_one(q)
    finally:
        duck.close()


@pytest.mark.parametrize("q", LIST_FUNCTION_QUERIES)
def test_list_functions_match_duckdb(q):
    """LIST_SORT/REVERSE/DISTINCT/SLICE/APPEND/PREPEND 对齐 DuckDB（含 NULL/负边界）。"""
    lum, duck = _oracle_pair()
    try:
        assert _norm(lum.execute_one(q).rows) == _norm(duck.execute(q).fetchall()), q
    finally:
        duck.close()


@pytest.mark.parametrize("q", SLICE_QUERIES)
def test_list_slice_match_duckdb(q):
    """列表/字符串切片的 1-based 含两端、负边界与省略边界对齐 DuckDB。"""
    lum, duck = _oracle_pair()
    try:
        assert _norm(lum.execute_one(q).rows) == _norm(duck.execute(q).fetchall()), q
    finally:
        duck.close()


@pytest.mark.parametrize("q", LIST_TYPE_QUERIES)
def test_list_element_type_and_concat_match_duckdb(q):
    """列表元素类型传播、LIST_CONCAT/ARRAY_LENGTH 对齐 DuckDB。"""
    lum, duck = _oracle_pair()
    try:
        assert _norm(lum.execute_one(q).rows) == _norm(duck.execute(q).fetchall()), q
    finally:
        duck.close()


ORDINALITY_QUERIES = [
    "SELECT * FROM UNNEST([10, 20, 30]) WITH ORDINALITY",
    "SELECT * FROM UNNEST([10, 20, 30]) WITH ORDINALITY AS t(x, ord)",
    "SELECT * FROM UNNEST([10, 20, 30]) WITH ORDINALITY AS t",
    "SELECT * FROM UNNEST([10, 20, 30]) WITH ORDINALITY AS t(x)",
    "SELECT * FROM UNNEST([]) WITH ORDINALITY AS t(x, ord)",
    "SELECT x, ord FROM UNNEST([10, 20]) WITH ORDINALITY AS t(x, ord) WHERE ord > 1",
    "SELECT t.id, u.x, u.ord FROM t, UNNEST([t.a, t.b]) WITH ORDINALITY AS u(x, ord) ORDER BY t.id, u.ord",
    "SELECT t.id, u.x, u.ord FROM t LEFT JOIN UNNEST([t.a, t.b]) WITH ORDINALITY AS u(x, ord) ON t.id > 0 ORDER BY t.id, u.ord",
    "SELECT t.id, v.x, v.ord FROM t, LATERAL (SELECT * FROM UNNEST([t.a, t.b]) WITH ORDINALITY AS u(x, ord)) v(x, ord) ORDER BY t.id, v.ord",
]


REGEXP_QUERIES = [
    "SELECT regexp_matches('abc123', '[0-9]+')",
    "SELECT regexp_matches('abc', '^b')",
    "SELECT regexp_matches(NULL, 'a')",
    "SELECT regexp_matches('abc', NULL)",
    "SELECT regexp_full_match('abc123', '[a-z]+[0-9]+')",
    "SELECT regexp_full_match('abc123', '[0-9]+')",
    "SELECT regexp_extract('abc123', '([a-z]+)([0-9]+)', 2)",
    "SELECT regexp_extract('abc123', '([a-z]+)([0-9]+)', 0)",
    "SELECT regexp_extract('abc123', '([a-z]+)([0-9]+)', 5)",
    "SELECT regexp_extract('abc123', '[0-9]+')",
    "SELECT regexp_extract('abc', 'z', 1)",
    "SELECT regexp_extract(NULL, 'a')",
    "SELECT regexp_replace('abc123', '[0-9]+', 'X')",
    "SELECT regexp_replace('abc123', '([a-z]+)([0-9]+)', '\\2-\\1')",
    "SELECT regexp_replace('a1b2', '[0-9]', 'X', 'g')",
    "SELECT regexp_replace('a1b2', '[0-9]', 'X')",
    "SELECT regexp_replace(NULL, 'a', 'X')",
    "SELECT regexp_replace('abc', 'b', NULL)",
]


@pytest.mark.parametrize("q", ORDINALITY_QUERIES)
def test_unnest_ordinality_match_duckdb(q):
    """UNNEST ... WITH ORDINALITY 的 1-based 位置列与关联展开对齐 DuckDB。"""
    lum, duck = _oracle_pair()
    try:
        assert _norm(lum.execute_one(q).rows) == _norm(duck.execute(q).fetchall()), q
    finally:
        duck.close()


@pytest.mark.parametrize("q", REGEXP_QUERIES)
def test_regexp_functions_match_duckdb(q):
    """REGEXP_MATCHES/FULL_MATCH/EXTRACT/REPLACE 对齐 DuckDB。"""
    lum, duck = _oracle_pair()
    try:
        assert _norm(lum.execute_one(q).rows) == _norm(duck.execute(q).fetchall()), q
    finally:
        duck.close()
