"""改写开关全组合交互差分 oracle（2^8 = 256 组合 × DuckDB 独立参照）。

文献依据：SQL-RewriteBench (arXiv:2607.09251) 的 Result Consistency /
UnsafeRewrite Rate 与 OraclePlate 的级联重写组合视角。单开关差分只能证明
每条归约孤立正确，多个归约叠加时仍可能互相掩护语义分歧（例如顺序消除 +
TopN 下推 + 窗口趟共享 + 谓词下推 + 索引路径的组合）。本 oracle 对 8 个正交内核归约
穷举全部 256 个开/关组合，每个组合在 2 个数据集上逐条比对：
  1. 全开计划 == DuckDB 独立实现（外部参照）；
  2. 组合计划 == 全开计划（行集、行序、错误类型）。
附负向对照证明判据能抓到组合下的语义破坏。
"""
from __future__ import annotations

import itertools
import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database
from lumendb.engine.executor import Executor
from lumendb.plan.binder import Binder, _parse_window_frame
from lumendb.plan.nodes import CteScan, Limit, PlanNode, Sort, WindowPass

from test_duckdb_differential_oracle import _duck, _lit, _lum

TOGGLES = (
    "select_topn",
    "compound_topn",
    "cte_materialization",
    "window_pass_sharing",
    "pushdown_filters",
    "choose_join_order",
    "request_ordering",
    "index_paths",
)

INDEX_PATHS = (
    "_try_index_lookup",
    "_try_index_in",
    "_try_composite_lookup",
    "_try_index_range",
    "_try_composite_range",
    "_try_index_like",
)

# 共同 SQL 子集：集合运算 / CTE / 窗口 / 连接 / 聚合 / 3VL / TopN 的组合形状
QUERIES = [
    "SELECT id, v FROM a ORDER BY v ASC NULLS LAST, id LIMIT 4",
    "SELECT id, g FROM a ORDER BY g DESC NULLS FIRST, id LIMIT 3 OFFSET 2",
    "SELECT id FROM a UNION SELECT id FROM b ORDER BY id LIMIT 4",
    "SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY id DESC NULLS LAST LIMIT 5",
    "SELECT id FROM a INTERSECT SELECT id FROM b ORDER BY id LIMIT 3",
    "SELECT id FROM a EXCEPT SELECT id FROM b ORDER BY id DESC LIMIT 3",
    "WITH c AS (SELECT id, g, v FROM a) "
    "SELECT x.id FROM c AS x JOIN c AS y ON x.g = y.g "
    "ORDER BY x.id LIMIT 5",
    "WITH c AS (SELECT id, g FROM a UNION SELECT id, g FROM b) "
    "SELECT id FROM c ORDER BY id DESC LIMIT 4",
    "WITH c AS (SELECT id, g, v FROM a), d AS (SELECT id FROM c WHERE v > 10) "
    "SELECT id FROM d ORDER BY id LIMIT 3",
    "WITH c AS (SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM a) "
    "SELECT id, rn FROM c WHERE rn <= 2 ORDER BY id LIMIT 4",
    "SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn, "
    "SUM(v) OVER (PARTITION BY g ORDER BY id) AS sv FROM a ORDER BY id LIMIT 6",
    "SELECT a.id, b.v FROM a JOIN b ON a.g = b.g WHERE a.v IS NOT NULL "
    "ORDER BY a.id, b.v LIMIT 5",
    "SELECT a.id, b.v FROM a LEFT JOIN b ON a.id = b.id "
    "ORDER BY a.id NULLS LAST LIMIT 6",
    "SELECT g, COUNT(*) AS n, SUM(v) AS sv FROM a GROUP BY g ORDER BY g NULLS LAST LIMIT 4",
    "SELECT g, SUM(v) FILTER (WHERE v > 0) AS pv FROM a GROUP BY g ORDER BY g NULLS LAST",
    "SELECT id FROM a WHERE id IN (SELECT id FROM b) ORDER BY id LIMIT 4",
    "SELECT id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.id = a.id) "
    "ORDER BY id LIMIT 4",
    "SELECT id, g, v FROM a WHERE g IS DISTINCT FROM v ORDER BY id LIMIT 4",
    "SELECT id, COALESCE(v, g, 0) AS c FROM a ORDER BY c DESC NULLS LAST, id LIMIT 4",
    "WITH c AS (SELECT id, g, v FROM a UNION ALL SELECT id, g, v FROM b), "
    "w AS (SELECT id, g, v, SUM(v) OVER (PARTITION BY g ORDER BY id) AS sv FROM c) "
    "SELECT id, sv FROM w WHERE sv IS NOT NULL ORDER BY sv DESC NULLS LAST, id LIMIT 5",
    "SELECT id, g, v FROM a WHERE g = 1 ORDER BY id LIMIT 4",
    "SELECT id FROM a WHERE v > 10 ORDER BY v NULLS LAST, id LIMIT 4",
    "SELECT id FROM a WHERE id IN (1, 3, 5, 9) ORDER BY id LIMIT 4",
    "SELECT id, g FROM a WHERE g = 1 AND v IS NOT NULL ORDER BY id DESC LIMIT 3",
]

DATASETS = {
    "clean": (
        [(1, 1, 10), (2, 1, 20), (3, 2, 10), (4, 2, 30), (5, 3, 20), (6, 3, 40), (7, 1, 10)],
        [(2, 1, 20), (4, 2, 99), (8, 4, 10), (9, 1, 20)],
    ),
    "nulls": (
        [(1, 1, 10), (2, None, 20), (3, 2, None), (4, None, None), (5, 3, 20), (6, 3, 10), (7, 1, 10)],
        [(2, 1, 20), (4, 2, None), (8, None, 10), (9, 1, None)],
    ),
}


def _build(db: Database, kind: str) -> None:
    db.execute_one("CREATE TABLE a (id INT PRIMARY KEY, g INT, v INT)")
    db.execute_one("CREATE TABLE b (id INT PRIMARY KEY, g INT, v INT)")
    db.execute_one("CREATE INDEX ix_ag ON a (g)")
    db.execute_one("CREATE INDEX ix_av ON a (v)")
    db.execute_one("CREATE INDEX ix_bg ON b (g)")
    for table, rows in zip(("a", "b"), DATASETS[kind]):
        for row in rows:
            db.execute_one("INSERT INTO " + table + " VALUES (" + ", ".join(_lit(v) for v in row) + ")")


def _build_duck(db: duckdb.DuckDBPyConnection, kind: str) -> None:
    db.execute("CREATE TABLE a (id INT PRIMARY KEY, g INT, v INT)")
    db.execute("CREATE TABLE b (id INT PRIMARY KEY, g INT, v INT)")
    for table, rows in zip(("a", "b"), DATASETS[kind]):
        for row in rows:
            db.execute("INSERT INTO " + table + " VALUES (" + ", ".join(_lit(v) for v in row) + ")")


def _run(db: Database, sql: str):
    try:
        return ("ok", [tuple(r) for r in db.execute_one(sql).rows])
    except Exception as exc:
        return ("err", type(exc).__name__, str(exc))


def _run_duck(db: duckdb.DuckDBPyConnection, sql: str):
    try:
        return ("ok", [tuple(r) for r in db.execute(sql).fetchall()])
    except Exception as exc:
        return ("err", type(exc).__name__, str(exc))


def _clear_topn(monkeypatch, method_name: str) -> None:
    original = getattr(Binder, method_name)

    def wrapped(self, *args, **kwargs):
        node, cols = original(self, *args, **kwargs)
        sort = node.child if isinstance(node, Limit) else node
        if isinstance(sort, Sort):
            sort.top_n = 0
        return node, cols

    monkeypatch.setattr(Binder, method_name, wrapped)


def _disable_cte_materialization(monkeypatch) -> None:
    original = Executor._execute

    def wrapped(self, plan, txn):
        if isinstance(plan, CteScan) and not plan.recursive and plan.child is not None:
            self._cte_materialized.clear()
            yield from self._execute(plan.child, txn)
            return
        yield from original(self, plan, txn)

    monkeypatch.setattr(Executor, "_execute", wrapped)


def _disable_window_pass_sharing(monkeypatch) -> None:
    def wrapped(self, spec, schema) -> int:
        with self._windows_disallowed():
            partition_fns = [self.compile(e, schema, allow_agg=False)[0] for e in spec.partition_by]
            order_specs = []
            order_types = []
            for item in spec.order_by:
                fn, order_type = self.compile(item.expr, schema, allow_agg=False)
                order_specs.append((fn, item.descending, item.nulls_first))
                order_types.append(order_type)
            frame = _parse_window_frame(spec.frame, order_types)
        self._window_passes.append(
            WindowPass(partition_fns=partition_fns, order_specs=order_specs, frame=frame)
        )
        return len(self._window_passes) - 1

    monkeypatch.setattr(Binder, "_find_or_add_window_pass", wrapped)


def _disable_ordering_elimination(monkeypatch) -> None:
    seen = set()
    stack = [PlanNode]
    while stack:
        cls = stack.pop()
        if cls in seen:
            continue
        seen.add(cls)
        monkeypatch.setattr(cls, "request_ordering", lambda self, wanted: 0)
        stack.extend(cls.__subclasses__())


def _apply_combination(monkeypatch, executor: Executor, mask: int) -> None:
    """在 monkeypatch.context() 内施加任意开关子集，退出上下文自动恢复。"""
    active = {t for i, t in enumerate(TOGGLES) if mask & (1 << i)}
    if "select_topn" in active:
        _clear_topn(monkeypatch, "bind_select")
    if "compound_topn" in active:
        _clear_topn(monkeypatch, "_bind_compound")
    if "cte_materialization" in active:
        _disable_cte_materialization(monkeypatch)
    if "window_pass_sharing" in active:
        _disable_window_pass_sharing(monkeypatch)
    if "request_ordering" in active:
        _disable_ordering_elimination(monkeypatch)

    original_new_binder = executor._new_binder

    def _new_binder():
        binder = original_new_binder()
        if "pushdown_filters" in active:
            binder._pushdown_filters = lambda bindings, where: bindings
        if "choose_join_order" in active:
            binder._choose_join_order = lambda bindings, where: (None, 0, [])
        if "index_paths" in active:
            for name in INDEX_PATHS:
                setattr(binder, name, lambda *args, **kwargs: None)
        return binder

    monkeypatch.setattr(executor, "_new_binder", _new_binder)
    if "pushdown_filters" in active:
        executor.binder._pushdown_filters = lambda bindings, where: bindings
    if "choose_join_order" in active:
        executor.binder._choose_join_order = lambda bindings, where: (None, 0, [])
    if "index_paths" in active:
        for name in INDEX_PATHS:
            setattr(executor.binder, name, lambda *args, **kwargs: None)


@pytest.fixture(scope="module")
def baseline():
    """全开 LumenDB 与 DuckDB 独立参照的逐条结果。"""
    expected = {}
    for kind in DATASETS:
        root = Path(tempfile.mkdtemp())
        lum = Database(root / "lumendb")
        duck = duckdb.connect(str(root / "duckdb"))
        _build(lum, kind)
        _build_duck(duck, kind)
        expected[kind] = {sql: (_run(lum, sql), _run_duck(duck, sql)) for sql in QUERIES}
        lum.close()
        duck.close()
    return expected


@pytest.mark.parametrize("mask", list(range(1 << len(TOGGLES))))
def test_all_rewrite_toggle_combinations_match_reference(baseline, monkeypatch, mask):
    """穷举 2^8 改写开关组合，全开对齐 DuckDB，任意组合对齐全开。"""
    active = [t for i, t in enumerate(TOGGLES) if mask & (1 << i)]
    for kind in DATASETS:
        root = Path(tempfile.mkdtemp())
        db = Database(root / "lumendb")
        _build(db, kind)
        try:
            with monkeypatch.context() as m:
                _apply_combination(m, db.executor, mask)
                for sql in QUERIES:
                    lum_base, duck_ref = baseline[kind][sql]
                    assert lum_base == duck_ref, f"[DuckDB 参照/{kind}] {sql}\n  lum={lum_base}\n  duck={duck_ref}"
                    got = _run(db, sql)
                    assert got == lum_base, (
                        f"[mask={mask} {active}/{kind}] {sql}\n  full={lum_base}\n  toggled={got}"
                    )
        finally:
            db.close()


def test_negative_control_detects_combination_divergence(monkeypatch):
    """负向对照：叠加开关时破坏 TopN 下推的排序界，判据必须报出分歧。"""
    root = Path(tempfile.mkdtemp())
    db = Database(root / "lumendb")
    _build(db, "clean")
    sql = "SELECT id, v FROM a ORDER BY v ASC NULLS LAST, id LIMIT 4"
    baseline = _run(db, sql)
    try:
        with monkeypatch.context() as m:
            _apply_combination(m, db.executor, (1 << len(TOGGLES)) - 1)
            m.setattr(Sort, "top_n", property(lambda self: 2))
            assert _run(db, sql) != baseline
    finally:
        db.close()
