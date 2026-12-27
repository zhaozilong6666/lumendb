"""GROUP BY 表达式重写等价差分 oracle（改写开关单变量对照）。

``Binder._rewrite_group_refs`` 把 SELECT/HAVING/ORDER BY 中与 GROUP BY 同形的
表达式换成聚合输出行的合成列 ``$g0``。禁用它时查询会报列不存在；但重写若
漏掉某个 AST 子树（例如 ``WindowSpec`` 的 PARTITION BY / ORDER BY），或者
第一遍用基表 schema 提前注册了窗口趟，就会静默产生错结果。

本 oracle 对每组 (改写查询, 派生表预计算参照查询) 逐行对照：派生表先算出
分组键并命名，参照查询只引用派生表列名，完全绕开 ``_rewrite_group_refs``。
两者结果或错误类型必须一致。负向对照确认差分探针不是恒真。
"""

from __future__ import annotations

import tempfile
import dataclasses
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.errors import LumenError
from lumendb.plan.binder import Binder, Schema, SchemaColumn
from lumendb.datatypes import DataType, TypeSpec

# 含 NULL、重复分组键、正负值与字符串的 7 行固定数据。
ROWS = [
    (1, 1, 2, "abc1"),
    (2, 3, 2, "abc1"),
    (3, 3, None, "abc2"),
    (4, 3, 3, "ABCD"),
    (5, 5, 1, "abd"),
    (6, 8, 5, None),
    (7, None, 3, "abc9"),
]

_SETUP = "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)"

# 每一项是 (说明, 走 _rewrite_group_refs 的查询, 派生表预计算的参照查询)。
# 参照查询在子查询里先算出全部分组键与聚合输入，GROUP BY 只用列名，
# 因此不依赖任何分组表达式重写。
CASES: list[tuple[str, str, str]] = [
    (
        "表达式分组 + 窗口 ORDER BY 同形表达式",
        "SELECT a % 2 AS p, ROW_NUMBER() OVER (ORDER BY a % 2), COUNT(*) "
        "FROM t GROUP BY a % 2 ORDER BY p",
        "SELECT p, ROW_NUMBER() OVER (ORDER BY p), COUNT(*) "
        "FROM (SELECT a % 2 AS p FROM t) AS g GROUP BY p ORDER BY p",
    ),
    (
        "表达式分组 + 窗口 PARTITION BY 同形表达式",
        "SELECT a % 2 AS p, b > 2 AS hi, SUM(b) "
        "FROM t GROUP BY a % 2, b > 2 ORDER BY p, hi",
        "SELECT p, hi, SUM(b) "
        "FROM (SELECT a % 2 AS p, b > 2 AS hi, b FROM t) AS g "
        "GROUP BY p, hi ORDER BY p, hi",
    ),
    (
        "表达式分组 + 窗口 ORDER BY 分组键",
        "SELECT a % 2 AS p, RANK() OVER (ORDER BY a % 2 DESC), COUNT(*) "
        "FROM t GROUP BY a % 2 ORDER BY p",
        "SELECT p, RANK() OVER (ORDER BY p DESC), COUNT(*) "
        "FROM (SELECT a % 2 AS p FROM t) AS g GROUP BY p ORDER BY p",
    ),
    (
        "HAVING 中同形聚合表达式",
        "SELECT a % 2 AS p, COUNT(*) FROM t GROUP BY a % 2 "
        "HAVING COUNT(*) > 1 ORDER BY p",
        "SELECT p, COUNT(*) FROM (SELECT a % 2 AS p FROM t) AS g "
        "GROUP BY p HAVING COUNT(*) > 1 ORDER BY p",
    ),
    (
        "ORDER BY 中同形算术表达式",
        "SELECT a % 2 AS p, SUM(b) FROM t GROUP BY a % 2 ORDER BY a % 2 DESC",
        "SELECT p, SUM(b) FROM (SELECT a % 2 AS p, b FROM t) AS g "
        "GROUP BY p ORDER BY p DESC",
    ),
    (
        "CASE 分组 + 投影中 CASE 表达式",
        "SELECT CASE WHEN a > 3 THEN 'big' ELSE 'small' END AS bucket, "
        "CASE WHEN a > 3 THEN 'big' ELSE 'small' END, COUNT(*) "
        "FROM t GROUP BY CASE WHEN a > 3 THEN 'big' ELSE 'small' END "
        "ORDER BY bucket",
        "SELECT bucket, bucket_label, COUNT(*) FROM "
        "(SELECT CASE WHEN a > 3 THEN 'big' ELSE 'small' END AS bucket, "
        "CASE WHEN a > 3 THEN 'big' ELSE 'small' END AS bucket_label FROM t) AS g "
        "GROUP BY bucket, bucket_label ORDER BY bucket",
    ),
    (
        "COALESCE 分组 + 窗口 ORDER BY 同形表达式",
        "SELECT COALESCE(a, 0) AS k, ROW_NUMBER() OVER (ORDER BY COALESCE(a, 0)), "
        "SUM(b) FROM t GROUP BY COALESCE(a, 0) ORDER BY k",
        "SELECT k, ROW_NUMBER() OVER (ORDER BY k), SUM(b) "
        "FROM (SELECT COALESCE(a, 0) AS k, b FROM t) AS g "
        "GROUP BY k ORDER BY k",
    ),
    (
        "列分组 + 投影中同形列 + 聚合参数同形列",
        "SELECT a, COUNT(*), SUM(a), MIN(a), MAX(a) FROM t GROUP BY a ORDER BY a",
        "SELECT a, COUNT(*), SUM(a), MIN(a), MAX(a) "
        "FROM (SELECT a FROM t) AS g GROUP BY a ORDER BY a",
    ),
    (
        "双列分组 + 窗口 PARTITION BY 两列",
        "SELECT a % 2 AS p, b > 2 AS hi, "
        "DENSE_RANK() OVER (PARTITION BY a % 2 ORDER BY b > 2), COUNT(*) "
        "FROM t GROUP BY a % 2, b > 2 ORDER BY p, hi",
        "SELECT p, hi, DENSE_RANK() OVER (PARTITION BY p ORDER BY hi), COUNT(*) "
        "FROM (SELECT a % 2 AS p, b > 2 AS hi FROM t) AS g "
        "GROUP BY p, hi ORDER BY p, hi",
    ),
    (
        "UPPER 分组 + 投影中同形 UPPER",
        "SELECT UPPER(s) AS u, COUNT(*) FROM t GROUP BY UPPER(s) ORDER BY u",
        "SELECT u, COUNT(*) FROM (SELECT UPPER(s) AS u FROM t) AS g "
        "GROUP BY u ORDER BY u",
    ),
    (
        "表达式分组 + 聚合窗口跨组",
        "SELECT a % 2 AS p, SUM(COUNT(*)) OVER (ORDER BY a % 2), COUNT(*) "
        "FROM t GROUP BY a % 2 ORDER BY p",
        "SELECT p, SUM(COUNT(*)) OVER (ORDER BY p), COUNT(*) "
        "FROM (SELECT a % 2 AS p FROM t) AS g GROUP BY p ORDER BY p",
    ),
    (
        "ABS 分组 + LAG 窗口按分组键",
        "SELECT ABS(a - 3) AS d, LAG(COUNT(*)) OVER (ORDER BY ABS(a - 3)), COUNT(*) "
        "FROM t GROUP BY ABS(a - 3) ORDER BY d",
        "SELECT d, LAG(COUNT(*)) OVER (ORDER BY d), COUNT(*) "
        "FROM (SELECT ABS(a - 3) AS d FROM t) AS g GROUP BY d ORDER BY d",
    ),
]


@pytest.fixture
def db():
    with tempfile.TemporaryDirectory() as tmp:
        database = Database(Path(tmp), checkpoint_wal_bytes=0)
        database.execute_one(_SETUP)
        for row in ROWS:
            values = ", ".join(
                "NULL" if v is None else (f"'{v}'" if isinstance(v, str) else str(v))
                for v in row
            )
            database.execute_one(f"INSERT INTO t VALUES ({values})")
        yield database
        database.close()


def _outcome(database: Database, sql: str):
    try:
        return ("ok", database.execute_one(sql).rows)
    except LumenError as exc:
        return ("err", type(exc).__name__)


@pytest.mark.parametrize("label,rewritten,reference", CASES, ids=[c[0] for c in CASES])
def test_group_refs_rewrite_matches_derived_reference(db, label, rewritten, reference):
    assert _outcome(db, rewritten) == _outcome(db, reference), label


def test_negative_control_wrong_window_order_detected(db):
    """负向对照：派生表参照若故意改错窗口排序，必须被差分检出。"""
    rewritten = (
        "SELECT a % 2 AS p, ROW_NUMBER() OVER (ORDER BY a % 2), COUNT(*) "
        "FROM t GROUP BY a % 2 ORDER BY p"
    )
    wrong_ref = (
        "SELECT p, ROW_NUMBER() OVER (ORDER BY p DESC), COUNT(*) "
        "FROM (SELECT a % 2 AS p FROM t) AS g GROUP BY p ORDER BY p"
    )
    assert _outcome(db, rewritten) != _outcome(db, wrong_ref)


def test_negative_control_disabled_rewrite_fails(db, monkeypatch):
    """负向对照：OVER 子树漏重写时，改写查询与参照必须分歧。"""
    original = Binder._rewrite_group_refs

    def leak_over(self, expr, *args, **kwargs):
        result = original(self, expr, *args, **kwargs)
        # 模拟漏掉 WindowSpec 递归的旧实现：投影里的 OVER 保持原样。
        if hasattr(expr, "over") and expr.over is not None and hasattr(result, "over"):
            return dataclasses.replace(result, over=expr.over)
        return result

    monkeypatch.setattr(
        Binder, "_rewrite_group_refs", leak_over
    )
    rewritten = (
        "SELECT a % 2 AS p, ROW_NUMBER() OVER (ORDER BY a % 2), COUNT(*) "
        "FROM t GROUP BY a % 2 ORDER BY p"
    )
    reference = (
        "SELECT p, ROW_NUMBER() OVER (ORDER BY p), COUNT(*) "
        "FROM (SELECT a % 2 AS p FROM t) AS g "
        "GROUP BY p ORDER BY p"
    )
    leaked = _outcome(db, rewritten)
    monkeypatch.undo()
    assert _outcome(db, reference)[0] == "ok"
    assert leaked != _outcome(db, reference)


def test_rewrite_visits_window_spec_recursively(db):
    """窗口 OVER 里的表达式也走分组键重写（不依赖 _suppress 的兜底）。"""
    from lumendb.sql.parser import parse_sql

    query = parse_sql(
        "SELECT a % 2 AS p, ROW_NUMBER() OVER (ORDER BY a % 2), COUNT(*) "
        "FROM t GROUP BY a % 2 ORDER BY p"
    )[0]
    binder = Binder(db.catalog)
    sel = query.select
    assert sel is not None
    schema = Schema(
        [
            SchemaColumn(None, name, TypeSpec(DataType.INT))
            for name in ("id", "a", "b")
        ]
        + [SchemaColumn(None, "s", TypeSpec(DataType.TEXT))]
    )
    rewritten = Binder._rewrite_group_refs(
        binder,
        sel.items[1].expr,
        schema,
        {1: "$g0"},
        {"a % 2": "$g0"},
    )
    assert "$g0" in rewritten.over.render()
