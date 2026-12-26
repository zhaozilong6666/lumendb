"""窗口趟共享归约单开关差分 oracle。

文献依据：SQL-RewriteBench (arXiv:2607.09251) 把 Window recomputation 列为
高频改写机会（13/180），要求 Result Consistency 与 UnsafeRewrite Rate；
OraclePlate 的级联重写组合视角要求逐项关开内核归约，避免多开关互相掩护。

本 oracle 关闭 ``Binder._find_or_add_window_pass`` 的窗口趟共享归约：
相同 OVER 子句的多个窗口调用不再复用同一 WindowPass，而是各自单开一趟。
在 4 个数据集（clean / nulls / all_null / empty）上逐条比对行集、行序与
错误类型，并要求 EXPLAIN 的窗口趟数确实变化；附负向对照证明判据非空。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.engine.executor import Executor
from lumendb.plan.binder import Binder

QUERIES = [
    "SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn, "
    "RANK() OVER (PARTITION BY g ORDER BY v) AS rk, "
    "DENSE_RANK() OVER (PARTITION BY g ORDER BY v) AS dr "
    "FROM a ORDER BY id",
    "SELECT id, g, v, SUM(v) OVER (PARTITION BY g ORDER BY v) AS s, "
    "AVG(v) OVER (PARTITION BY g ORDER BY v) AS av, "
    "COUNT(v) OVER (PARTITION BY g ORDER BY v) AS cn "
    "FROM a ORDER BY id",
    "SELECT id, g, v, LAG(v, 1) OVER (PARTITION BY g ORDER BY id) AS prev_val, "
    "LEAD(v, 1) OVER (PARTITION BY g ORDER BY id) AS next_val, "
    "FIRST_VALUE(v) OVER (PARTITION BY g ORDER BY id) AS first_val "
    "FROM a ORDER BY id",
    "SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn, "
    "SUM(v) OVER (PARTITION BY g ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s "
    "FROM a ORDER BY id",
    "SELECT id, g, v, SUM(v) OVER (ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s, "
    "COUNT(*) OVER (ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cn "
    "FROM a ORDER BY id",
    "SELECT id, g, v, NTILE(2) OVER (PARTITION BY g ORDER BY id) AS bucket, "
    "ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn "
    "FROM a ORDER BY id",
    "SELECT id, g, v, ROW_NUMBER() OVER w AS rn, RANK() OVER w AS rk, "
    "SUM(v) OVER w AS s FROM a WINDOW w AS (PARTITION BY g ORDER BY v) ORDER BY id",
    "SELECT id, g, v, SUM(v) OVER (PARTITION BY g ORDER BY v) AS s, "
    "AVG(v) OVER (PARTITION BY g ORDER BY v DESC) AS av "
    "FROM a ORDER BY id",
    "SELECT id, g, v, COUNT(*) OVER (PARTITION BY g) AS cnt, "
    "SUM(v) OVER (PARTITION BY g ORDER BY v DESC NULLS FIRST) AS s "
    "FROM a ORDER BY id",
    "SELECT id, g FROM ("
    "SELECT id, g, SUM(v) OVER (PARTITION BY g) AS s, "
    "AVG(v) OVER (PARTITION BY g) AS av FROM a"
    ") WHERE s > av ORDER BY id",
    "WITH c AS ("
    "SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn, "
    "RANK() OVER (PARTITION BY g ORDER BY v) AS rk FROM a"
    ") SELECT id, rn, rk FROM c ORDER BY id",
    "SELECT g, SUM(v) OVER (PARTITION BY g ORDER BY id) AS s "
    "FROM a ORDER BY s DESC, id LIMIT 3",
]


def _build_dataset(db: Database, kind: str) -> None:
    db.execute_one("CREATE TABLE a (id INT PRIMARY KEY, g INT, v INT)")
    if kind == "empty":
        return
    if kind == "clean":
        rows = [
            (1, 1, 10), (2, 1, 20), (3, 2, 10), (4, 2, 30),
            (5, 3, 20), (6, 3, 40), (7, 1, 10),
        ]
    elif kind == "nulls":
        rows = [
            (1, 1, 10), (2, None, 20), (3, 2, None), (4, None, None),
            (5, 3, 20), (6, 3, 10), (7, 1, 10),
        ]
    else:  # all_null
        rows = [(1, None, None), (2, None, None), (3, None, None)]
    for row in rows:
        values = ", ".join("NULL" if x is None else str(x) for x in row)
        db.execute_one(f"INSERT INTO a VALUES ({values})")


@pytest.fixture(scope="module")
def pairs(tmp_path_factory):
    result = {}
    for kind in ("clean", "nulls", "all_null", "empty"):
        root = tmp_path_factory.mktemp("window_toggle") / kind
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


def _disable_window_pass_sharing(monkeypatch) -> None:
    """关闭窗口趟共享：每个窗口调用都独占一趟 WindowPass。"""
    original = Binder._find_or_add_window_pass

    def wrapped(self, spec, schema) -> int:
        with self._windows_disallowed():
            from lumendb.plan.binder import _parse_window_frame

            partition_fns = [self.compile(e, schema, allow_agg=False)[0] for e in spec.partition_by]
            order_specs = []
            order_types = []
            for item in spec.order_by:
                fn, order_type = self.compile(item.expr, schema, allow_agg=False)
                order_specs.append((fn, item.descending, item.nulls_first))
                order_types.append(order_type)
            frame = _parse_window_frame(spec.frame, order_types)
        from lumendb.plan.nodes import WindowPass

        self._window_passes.append(
            WindowPass(partition_fns=partition_fns, order_specs=order_specs, frame=frame)
        )
        return len(self._window_passes) - 1

    monkeypatch.setattr(Binder, "_find_or_add_window_pass", wrapped)


def test_window_pass_sharing_toggle_matches_full_plan(pairs, monkeypatch):
    """关闭窗口趟共享归约后，结果行序/行集/错误必须与全开一致，且计划有区分度。"""
    baseline = {
        kind: [(sql, _run(full, sql), _run(full, "EXPLAIN " + sql)) for sql in QUERIES]
        for kind, (full, _toggled) in pairs.items()
    }
    _disable_window_pass_sharing(monkeypatch)
    plan_diffs = 0
    for kind, (_full, toggled) in pairs.items():
        for sql, full_result, full_plan in baseline[kind]:
            toggled_result = _run(toggled, sql)
            assert full_result == toggled_result, (
                f"[{kind}] {sql}\n  full={full_result}\n  toggled={toggled_result}"
            )
            if full_plan != _run(toggled, "EXPLAIN " + sql):
                plan_diffs += 1
    assert plan_diffs > 0, "关闭窗口趟共享后没有任何查询改变计划，区分度不足"


def test_negative_controls_are_detected(pairs, monkeypatch):
    """负向对照：打乱窗口帧与交换排序方向都必须被判据拒绝。"""
    db = pairs["clean"][0]
    sql = (
        "SELECT id, SUM(v) OVER (PARTITION BY g ORDER BY v "
        "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM a ORDER BY id"
    )
    full = _run(db, sql)
    original_window = Executor._window

    def corrupt_frame(self, node, txn):
        node.specs = [
            type(spec)(
                partition_fns=spec.partition_fns,
                order_specs=spec.order_specs,
                frame=("ROWS", "unbounded_preceding", 0, "current", 0)
                if spec.frame is not None
                else None,
                calls=spec.calls,
            )
            for spec in node.specs
        ]
        yield from original_window(self, node, txn)

    monkeypatch.setattr(Executor, "_window", corrupt_frame)
    try:
        assert _run(db, sql) != full, "窗口帧篡改未被检出"
    finally:
        monkeypatch.undo()

    sql2 = "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn FROM a ORDER BY id"
    full2 = _run(db, sql2)

    def corrupt_order(self, node, txn):
        node.specs = [
            type(spec)(
                partition_fns=spec.partition_fns,
                order_specs=[
                    (fn, not desc, not nulls_first)
                    for fn, desc, nulls_first in spec.order_specs
                ],
                frame=spec.frame,
                calls=spec.calls,
            )
            for spec in node.specs
        ]
        yield from original_window(self, node, txn)

    monkeypatch.setattr(Executor, "_window", corrupt_order)
    assert _run(db, sql2) != full2, "窗口排序方向篡改未被检出"
