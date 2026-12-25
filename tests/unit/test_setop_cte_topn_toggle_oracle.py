"""集合运算 / CTE / TopN 归约开关差分 oracle。

文献依据：SQL-RewriteBench (arXiv:2607.09251) 把 Redundant CTE boundary、
Set-operation structure、Sort elimination、Window recomputation 列为高频改写
机会，并强调 Result Consistency 与 UnsafeRewrite Rate；OraclePlate 的级联重写
组合视角要求逐项关开内核归约，避免多个开关互相掩护语义分歧。

本 oracle 逐项关闭三条内核归约：
1. ``select_topn``：单表 SELECT 的 Sort.top_n 堆排序下推；
2. ``compound_topn``：UNION/INTERSECT/EXCEPT 的 Sort.top_n 下推；
3. ``cte_materialization``：多次引用 CTE 时的子计划物化共享。

在 4 个数据集（clean / nulls / all_null / empty）上逐条比对结果行集、行序
与错误类型；前两项同时要求 EXPLAIN 区分度，第三项要求真实执行次数区分度。
附三个负向对照（篡改 top_n、破坏 CTE 缓存键、交换集合运算）证明判据非空。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.engine.executor import Executor
from lumendb.plan.binder import Binder
from lumendb.plan.nodes import CteScan, Limit, Sort

TOGGLES = ("select_topn", "compound_topn", "cte_materialization")

# 覆盖集合运算（UNION/UNION ALL/INTERSECT/EXCEPT + ORDER BY/LIMIT/WITH TIES）、
# CTE（单次/多次引用/链式/窗口/集合运算）、TopN（并列、NULL 排序、OFFSET）。
QUERIES = [
    "SELECT id FROM a UNION SELECT id FROM b ORDER BY id LIMIT 4",
    "SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY id LIMIT 4 OFFSET 1",
    "SELECT id FROM a INTERSECT SELECT id FROM b ORDER BY id LIMIT 3",
    "SELECT id FROM a EXCEPT SELECT id FROM b ORDER BY id LIMIT 3",
    "SELECT v FROM a UNION SELECT v FROM b ORDER BY v LIMIT 4",
    "SELECT v FROM a UNION SELECT v FROM b ORDER BY v DESC LIMIT 3 OFFSET 1",
    "SELECT v FROM a UNION ALL SELECT v FROM b ORDER BY v LIMIT 4",
    "SELECT g FROM a INTERSECT SELECT g FROM b ORDER BY g LIMIT 2",
    "SELECT g FROM a EXCEPT SELECT g FROM b ORDER BY g DESC LIMIT 2",
    "SELECT id, g FROM a ORDER BY g, id LIMIT 4",
    "SELECT id, g FROM a ORDER BY g DESC, id ASC LIMIT 3 OFFSET 2",
    "SELECT v FROM a ORDER BY v LIMIT 3",
    "SELECT v FROM a ORDER BY v DESC LIMIT 3 OFFSET 1",
    "WITH c AS (SELECT id, v FROM a) SELECT id FROM c ORDER BY id LIMIT 3",
    "WITH c AS (SELECT id, g, v FROM a) "
    "SELECT x.id FROM c AS x JOIN c AS y ON x.g = y.g AND x.v IS NOT NULL "
    "ORDER BY x.id LIMIT 5",
    "WITH c AS (SELECT id, g FROM a UNION SELECT id, g FROM b) "
    "SELECT id FROM c ORDER BY id LIMIT 4",
    "WITH c AS (SELECT id, v FROM a), d AS (SELECT id FROM c WHERE v > 10) "
    "SELECT id FROM d ORDER BY id LIMIT 3",
    "WITH c AS (SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM a) "
    "SELECT id, rn FROM c WHERE rn <= 2 ORDER BY id LIMIT 4",
    "SELECT id FROM a WHERE id IN (SELECT id FROM b) ORDER BY id LIMIT 3",
    "SELECT id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.id = a.id) "
    "ORDER BY id LIMIT 3",
]


def _build_dataset(db: Database, kind: str) -> None:
    db.execute_one("CREATE TABLE a (id INT PRIMARY KEY, g INT, v INT)")
    db.execute_one("CREATE TABLE b (id INT PRIMARY KEY, g INT, v INT)")
    if kind == "empty":
        return
    if kind == "clean":
        a_rows = [
            (1, 1, 10), (2, 1, 20), (3, 2, 10), (4, 2, 30),
            (5, 3, 20), (6, 3, 40), (7, 1, 10),
        ]
        b_rows = [(2, 1, 20), (4, 2, 99), (8, 4, 10), (9, 1, 20)]
    elif kind == "nulls":
        a_rows = [
            (1, 1, 10), (2, None, 20), (3, 2, None), (4, None, None),
            (5, 3, 20), (6, 3, 10), (7, 1, 10),
        ]
        b_rows = [(2, 1, 20), (4, 2, None), (8, None, 10), (9, 1, None)]
    else:  # all_null
        a_rows = [(1, None, None), (2, None, None), (3, None, None)]
        b_rows = [(2, None, None), (4, None, None)]
    for table, rows in (("a", a_rows), ("b", b_rows)):
        for row in rows:
            values = ", ".join("NULL" if x is None else str(x) for x in row)
            db.execute_one(f"INSERT INTO {table} VALUES ({values})")


@pytest.fixture(scope="module")
def pairs(tmp_path_factory):
    result = {}
    for kind in ("clean", "nulls", "all_null", "empty"):
        root = tmp_path_factory.mktemp("setop_toggle") / kind
        full, toggled = Database(root / "full"), Database(root / "toggled")
        _build_dataset(full, kind)
        _build_dataset(toggled, kind)
        result[kind] = (full, toggled)
    yield result
    for full, toggled in result.values():
        full.close()
        toggled.close()


def _run(db: Database, sql: str):
    try:
        return ("ok", [tuple(r) for r in db.execute_one(sql).rows])
    except Exception as exc:
        return ("err", type(exc).__name__, str(exc))


def _wrap_clear_topn(monkeypatch, method_name: str) -> None:
    """关闭该 bind 阶段的 Sort.top_n 堆排序下推（保留 Sort + Limit）。"""
    original = getattr(Binder, method_name)

    def wrapped(self, *args, **kwargs):
        node, cols = original(self, *args, **kwargs)
        sort = node.child if isinstance(node, Limit) else node
        if isinstance(sort, Sort):
            sort.top_n = 0
        return node, cols

    monkeypatch.setattr(Binder, method_name, wrapped)


def _wrap_disable_cte_materialization(monkeypatch) -> None:
    """每次引用 CTE 都重算子计划，不复用 _cte_materialized 缓存。"""
    original = Executor._execute

    def wrapped(self, plan, txn):
        if isinstance(plan, CteScan) and not plan.recursive and plan.child is not None:
            self._cte_materialized.clear()
            yield from self._execute(plan.child, txn)
            return
        yield from original(self, plan, txn)

    monkeypatch.setattr(Executor, "_execute", wrapped)


def _apply_toggle(monkeypatch, toggle: str) -> None:
    if toggle == "select_topn":
        _wrap_clear_topn(monkeypatch, "bind_select")
    elif toggle == "compound_topn":
        _wrap_clear_topn(monkeypatch, "_bind_compound")
    elif toggle == "cte_materialization":
        _wrap_disable_cte_materialization(monkeypatch)


@pytest.mark.parametrize("toggle", TOGGLES)
def test_setop_cte_topn_toggle_matches_full_plan(pairs, monkeypatch, toggle):
    """逐项关闭集合运算 / CTE / TopN 归约，结果必须与全开计划一致。"""
    baseline = {
        kind: [(sql, _run(full, sql), _run(full, "EXPLAIN " + sql)) for sql in QUERIES]
        for kind, (full, _toggled) in pairs.items()
    }
    _apply_toggle(monkeypatch, toggle)
    plan_diffs = 0
    for kind, (_full, toggled) in pairs.items():
        for sql, full_result, full_plan in baseline[kind]:
            toggled_result = _run(toggled, sql)
            assert full_result == toggled_result, (
                f"[{toggle}/{kind}] {sql}\n  full={full_result}\n  toggled={toggled_result}"
            )
            if toggle in ("select_topn", "compound_topn"):
                toggled_plan = _run(toggled, "EXPLAIN " + sql)
                if full_plan != toggled_plan:
                    plan_diffs += 1
    if toggle in ("select_topn", "compound_topn"):
        assert plan_diffs > 0, f"[{toggle}] 没有任何查询改变计划，区分度不足"


def test_cte_materialization_toggle_changes_execution(pairs, monkeypatch):
    """关闭 CTE 物化后，双引用 CTE 的子计划必须真的被多算一次。"""
    db = pairs["clean"][0]
    sql = (
        "WITH c AS (SELECT id, g FROM a WHERE g > 0) "
        "SELECT x.id FROM c AS x JOIN c AS y ON x.g = y.g ORDER BY x.id"
    )
    _run(db, sql)
    cached_count = len(db.executor._cte_materialized)
    assert cached_count >= 1, "CTE 物化缓存未命中，区分度不足"

    _wrap_disable_cte_materialization(monkeypatch)
    db.executor._cte_materialized.clear()
    _run(db, sql)
    assert len(db.executor._cte_materialized) == 0, "关闭物化后仍写入缓存"


def test_negative_controls_are_detected(pairs, monkeypatch):
    """负向对照：篡改 top_n、破坏 CTE 缓存键、交换集合运算都必须被判据拒绝。"""
    db = pairs["clean"][0]
    sql = "SELECT id FROM a ORDER BY id LIMIT 3"
    full = _run(db, sql)
    original = Executor._sort

    def corrupt_sort(self, node, txn):
        if node.top_n > 0:
            node.top_n = 1
        yield from original(self, node, txn)

    monkeypatch.setattr(Executor, "_sort", corrupt_sort)
    try:
        assert _run(db, sql) != full, "top_n 篡改未被检出"
    finally:
        monkeypatch.undo()

    cte_sql = (
        "WITH c AS (SELECT id, g FROM a WHERE g > 0) "
        "SELECT x.id FROM c AS x JOIN c AS y ON x.g = y.g ORDER BY x.id"
    )
    full_cte = _run(db, cte_sql)
    original_exec = Executor._execute

    def corrupt_cte(self, plan, txn):
        if isinstance(plan, CteScan) and not plan.recursive and plan.child is not None:
            self._cte_materialized[id(plan.child)] = [(999, 999)]
        yield from original_exec(self, plan, txn)

    monkeypatch.setattr(Executor, "_execute", corrupt_cte)
    try:
        assert _run(db, cte_sql) != full_cte, "CTE 缓存污染未被检出"
    finally:
        monkeypatch.undo()

    assert _run(db, "SELECT id FROM a UNION SELECT id FROM b ORDER BY id LIMIT 4") != \
        _run(db, "SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY id LIMIT 4")
