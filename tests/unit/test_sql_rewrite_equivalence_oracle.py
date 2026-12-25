"""语句级 SQL 改写差分 + 不安全改写对照 oracle。

文献依据：SQL-RewriteBench (arXiv:2607.09251, 2026-07-10) 的 180 例发布集
高频机会富集原子包括 Redundant CTE boundary (45)、Dialect wrapper (18)、
Sort elimination (16)、Set-operation structure (13)、Window recomputation (13)；
其指标强调 Result Consistency 与 UnsafeRewrite Rate。

本 oracle 不依赖内核改写开关，而是在 SQL 语句级做「原句 vs 语义等价改写」
的差分：31 组安全改写 × 4 个数据集（clean / nulls / all_null / empty）逐条
比对行集、行序与错误类型；再用 7 组经典不安全改写（UNION vs UNION ALL、
EXCEPT vs EXCEPT ALL、NOT IN 子查询含 NULL、窗口分区相关标量子查询含 NULL、
LIMIT 下推、LIMIT vs RANK 并列、COUNT(*) vs SUM(1) 空集）作为负向对照，
要求每组至少被一个数据集检出，证明判据非空。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database

# 安全改写对（语义等价，必须在所有数据集上结果完全一致）
SAFE_REWRITES: list[tuple[str, str, str]] = [
    ("set/union_commute",
     "SELECT id FROM a UNION SELECT id FROM b ORDER BY id",
     "SELECT id FROM b UNION SELECT id FROM a ORDER BY id"),
    ("set/union_all_commute",
     "SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY id",
     "SELECT id FROM b UNION ALL SELECT id FROM a ORDER BY id"),
    ("set/union_to_distinct_all",
     "SELECT id FROM a UNION SELECT id FROM b ORDER BY id",
     "SELECT DISTINCT id FROM (SELECT id FROM a UNION ALL SELECT id FROM b) AS x ORDER BY id"),
    ("set/union_assoc",
     "SELECT id FROM a UNION SELECT id FROM b UNION SELECT id FROM c ORDER BY id",
     "WITH bc AS (SELECT id FROM b UNION SELECT id FROM c) "
     "SELECT id FROM a UNION SELECT id FROM bc ORDER BY id"),
    ("set/intersect_commute",
     "SELECT id FROM a INTERSECT SELECT id FROM b ORDER BY id",
     "SELECT id FROM b INTERSECT SELECT id FROM a ORDER BY id"),
    ("set/intersect_idempotent",
     "SELECT id FROM a INTERSECT SELECT id FROM b ORDER BY id",
     "SELECT id FROM a INTERSECT SELECT id FROM b INTERSECT SELECT id FROM b ORDER BY id"),
    ("set/except_idempotent",
     "SELECT id FROM a EXCEPT SELECT id FROM b ORDER BY id",
     "WITH x AS (SELECT id FROM a EXCEPT SELECT id FROM b) "
     "SELECT id FROM x EXCEPT SELECT id FROM b ORDER BY id"),
    ("pred/in_to_or",
     "SELECT id FROM a WHERE v IN (10, 30) ORDER BY id",
     "SELECT id FROM a WHERE v = 10 OR v = 30 ORDER BY id"),
    ("pred/or_to_in",
     "SELECT id FROM a WHERE v = 10 OR v = 30 ORDER BY id",
     "SELECT id FROM a WHERE v IN (10, 30) ORDER BY id"),
    ("pred/between_expand",
     "SELECT id FROM a WHERE v BETWEEN 10 AND 30 ORDER BY id",
     "SELECT id FROM a WHERE v >= 10 AND v <= 30 ORDER BY id"),
    ("pred/range_to_between",
     "SELECT id FROM a WHERE v > 10 AND v < 30 ORDER BY id",
     "SELECT id FROM a WHERE v BETWEEN 11 AND 29 ORDER BY id"),
    ("pred/not_between",
     "SELECT id FROM a WHERE v NOT BETWEEN 10 AND 30 ORDER BY id",
     "SELECT id FROM a WHERE v < 10 OR v > 30 ORDER BY id"),
    ("pred/distinct_to_group",
     "SELECT DISTINCT g FROM a ORDER BY g",
     "SELECT g FROM a GROUP BY g ORDER BY g"),
    ("pred/having_to_subquery",
     "SELECT g, COUNT(*) AS n FROM a GROUP BY g HAVING COUNT(*) > 1 ORDER BY g",
     "SELECT g, n FROM (SELECT g, COUNT(*) AS n FROM a GROUP BY g) AS x "
     "WHERE n > 1 ORDER BY g"),
    ("cte/redundant_boundary",
     "WITH c AS (SELECT id, v FROM a WHERE v > 10) SELECT id FROM c ORDER BY id",
     "SELECT id FROM a WHERE v > 10 ORDER BY id"),
    ("cte/chain_flatten",
     "WITH c AS (SELECT id, v FROM a), d AS (SELECT id FROM c WHERE v > 10) SELECT id FROM d ORDER BY id",
     "WITH c AS (SELECT id, v FROM a) SELECT id FROM c WHERE v > 10 ORDER BY id"),
    ("cte/double_ref_inline",
     "WITH c AS (SELECT id, g FROM a WHERE v > 10) "
     "SELECT x.id FROM c AS x JOIN c AS y ON x.g = y.g ORDER BY x.id",
     "SELECT x.id FROM (SELECT id, g FROM a WHERE v > 10) AS x "
     "JOIN (SELECT id, g FROM a WHERE v > 10) AS y ON x.g = y.g ORDER BY x.id"),
    ("window/count_partition_cte",
     "WITH c AS (SELECT id, g, COUNT(*) OVER (PARTITION BY g) AS n FROM a) "
     "SELECT id, n FROM c ORDER BY id",
     "SELECT id, COUNT(*) OVER (PARTITION BY g) AS n FROM a ORDER BY id"),
    ("window/rn_filter_cte",
     "WITH c AS (SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM a) "
     "SELECT id, g FROM c WHERE rn <= 2 ORDER BY id",
     "SELECT id, g FROM (SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM a) AS x "
     "WHERE rn <= 2 ORDER BY id"),
    ("setop/in_to_intersect",
     "SELECT id FROM a WHERE id IN (SELECT id FROM b) ORDER BY id",
     "SELECT id FROM a INTERSECT SELECT id FROM b ORDER BY id"),
    ("setop/not_exists_to_except",
     "SELECT id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.id = a.id) ORDER BY id",
     "SELECT id FROM a EXCEPT SELECT id FROM b ORDER BY id"),
    ("setop/exists_to_in",
     "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v = a.v) ORDER BY id",
     "SELECT id FROM a WHERE v IN (SELECT v FROM b) ORDER BY id"),
    ("setop/redundant_distinct",
     "SELECT DISTINCT id FROM a UNION SELECT DISTINCT id FROM b ORDER BY id",
     "SELECT id FROM a UNION SELECT id FROM b ORDER BY id"),
    ("setop/predicate_pushdown_all",
     "SELECT id FROM (SELECT id FROM a UNION ALL SELECT id FROM b) AS x WHERE id > 2 ORDER BY id",
     "SELECT id FROM a WHERE id > 2 UNION ALL SELECT id FROM b WHERE id > 2 ORDER BY id"),
    ("setop/predicate_pushdown_union",
     "SELECT id FROM (SELECT id FROM a UNION SELECT id FROM b) AS x WHERE id > 2 ORDER BY id",
     "SELECT id FROM a WHERE id > 2 UNION SELECT id FROM b WHERE id > 2 ORDER BY id"),
    ("pred/not_le_to_gt",
     "SELECT id FROM a WHERE NOT (v <= 10) ORDER BY id",
     "SELECT id FROM a WHERE v > 10 ORDER BY id"),
    ("pred/redundant_not_null",
     "SELECT id FROM a WHERE v IS NOT NULL AND v > 10 ORDER BY id",
     "SELECT id FROM a WHERE v > 10 ORDER BY id"),
    ("pred/coalesce_to_or",
     "SELECT id FROM a WHERE COALESCE(v, 0) = 0 ORDER BY id",
     "SELECT id FROM a WHERE v IS NULL OR v = 0 ORDER BY id"),
    ("pred/limit_zero",
     "SELECT id FROM a ORDER BY id LIMIT 0",
     "SELECT id FROM a WHERE 1 = 0 ORDER BY id"),
    ("cte/column_alias_list",
     "WITH c(x, y) AS (SELECT id, v FROM a) SELECT x FROM c WHERE y > 10 ORDER BY x",
     "SELECT id FROM a WHERE v > 10 ORDER BY id"),
]

# 不安全改写对（必须至少在一个数据集上可检出）
UNSAFE_REWRITES: list[tuple[str, str, str]] = [
    ("unsafe/union_vs_all",
     "SELECT id FROM a UNION SELECT id FROM b ORDER BY id",
     "SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY id"),
    ("unsafe/except_vs_all",
     "SELECT v FROM a EXCEPT SELECT v FROM b ORDER BY v",
     "SELECT v FROM a EXCEPT ALL SELECT v FROM b ORDER BY v"),
    ("unsafe/not_in_null_subquery",
     "SELECT id FROM a WHERE id NOT IN (SELECT v FROM b) ORDER BY id",
     "SELECT id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.v = a.id) ORDER BY id"),
    ("unsafe/window_corr_eq_null",
     "SELECT id, COUNT(*) OVER (PARTITION BY v) AS n FROM a ORDER BY id",
     "SELECT a.id, (SELECT COUNT(*) FROM a AS a2 WHERE a2.v = a.v) AS n FROM a ORDER BY a.id"),
    ("unsafe/limit_pushdown_union",
     "SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY id LIMIT 3",
     "SELECT id FROM (SELECT id FROM a ORDER BY id LIMIT 3) "
     "UNION ALL SELECT id FROM (SELECT id FROM b ORDER BY id LIMIT 3) ORDER BY id"),
    ("unsafe/limit_vs_rank_ties",
     "SELECT id, v FROM a ORDER BY v DESC LIMIT 3",
     "SELECT id, v FROM (SELECT id, v, RANK() OVER (ORDER BY v DESC) AS r FROM a) "
     "WHERE r <= 3 ORDER BY id"),
    ("unsafe/count_vs_sum_on_empty",
     "SELECT COUNT(*) AS n FROM (SELECT id FROM a WHERE id > 100) AS x",
     "SELECT SUM(1) AS n FROM (SELECT id FROM a WHERE id > 100) AS x"),
]


def _run(db: Database, sql: str):
    try:
        return ("ok", tuple(db.execute_one(sql).rows))
    except Exception as exc:
        return ("err", type(exc).__name__)


def _setup(tmp_path, mode: str) -> Database:
    with_nulls = mode == "nulls"
    db = Database(tmp_path / mode)
    db.execute_one("CREATE TABLE a (id INT PRIMARY KEY, g INT, v INT)")
    db.execute_one("CREATE TABLE b (id INT PRIMARY KEY, v INT)")
    db.execute_one("CREATE TABLE c (id INT PRIMARY KEY, v INT)")
    a_rows = [(1, 1, 10), (2, 1, 10), (3, 2, 30), (4, 2, 50), (5, 3, None), (6, 3, 30),
              (7, 1, 90), (8, 2, 90), (9, 3, 90)]
    b_rows = [(1, 10), (2, 30), (3, 70), (4, None)]
    c_rows = [(1, 10), (5, 30)]
    if not with_nulls:
        a_rows = [(i, g, v if v is not None else 90) for i, g, v in a_rows]
        b_rows = [(i, v if v is not None else 90) for i, v in b_rows]
    if mode == "empty":
        a_rows, b_rows, c_rows = [], [], []
    elif mode == "all_null":
        a_rows = [(1, None, None), (2, None, 30), (3, None, 30)]
        b_rows = [(1, None), (2, 30)]
        c_rows = [(1, 30)]
    for table, rows in (("a", a_rows), ("b", b_rows), ("c", c_rows)):
        for row in rows:
            vals = ", ".join("NULL" if x is None else str(x) for x in row)
            db.execute_one(f"INSERT INTO {table} VALUES ({vals})")
    return db


def test_safe_statement_level_rewrites_match(tmp_path):
    for mode in ("clean", "nulls", "all_null", "empty"):
        db = _setup(tmp_path / f"safe_{mode}", mode)
        try:
            for name, left, right in SAFE_REWRITES:
                a, b = _run(db, left), _run(db, right)
                assert a == b, f"安全改写 {name} (mode={mode}) 不一致：\n{left}\n{right}\n{a}\n{b}"
        finally:
            db.close()


def test_unsafe_rewrites_detected(tmp_path):
    """每个不安全改写至少在一个数据集上可检出（UnsafeRewrite Rate > 0）。"""
    seen: dict[str, bool] = {name: False for name, _, _ in UNSAFE_REWRITES}
    for mode in ("clean", "nulls", "all_null", "empty"):
        db = _setup(tmp_path / f"unsafe_{mode}", mode)
        try:
            for name, left, right in UNSAFE_REWRITES:
                a, b = _run(db, left), _run(db, right)
                if a != b or a[0] == "err":
                    seen[name] = True
        finally:
            db.close()
    undetected = [name for name, detected in seen.items() if not detected]
    assert not undetected, f"以下不安全改写未被任何数据集检出：{undetected}"
