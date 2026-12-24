"""计划差分 oracle（连接/归约改写层）：逐项关闭非索引优化规则。

索引识别器单开关覆盖见 ``test_plan_differential_oracle.py``；本文件把
同样的差分方法用于连接顺序、谓词下推、输出列顺序还原与 ORDER BY 消除
排序四条改写。每条规则单独作为实验组，与全开计划对照结果及错误类型。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.plan.nodes import PlanNode

TOGGLES = (
    "_pushdown_filters",
    "_choose_join_order",
    "request_ordering",
)

QUERIES = [
    "SELECT t.id, u.id, t.a, u.k FROM t JOIN u ON t.id = u.t_id ORDER BY t.id, u.id",
    "SELECT t.id, u.id, t.a, u.k FROM t JOIN u ON t.id = u.t_id WHERE t.a > 2 AND u.k >= 2 ORDER BY t.id, u.id",
    "SELECT t.id, u.id, v.id FROM t JOIN u ON t.id = u.t_id JOIN v ON u.k = v.k WHERE t.a = 3 ORDER BY t.id, u.id, v.id",
    "SELECT t.id, u.id FROM t JOIN u ON t.id = u.t_id WHERE t.s LIKE 'abc%' AND u.s IS NOT NULL ORDER BY t.id, u.id",
    "SELECT t.id, u.id FROM t LEFT JOIN u ON t.id = u.t_id WHERE t.a < 10 ORDER BY t.id, u.id",
    "SELECT t.id, u.id FROM t LEFT JOIN u ON t.id = u.t_id WHERE u.k IS NULL ORDER BY t.id, u.id",
    "SELECT t.a, COUNT(*) FROM t JOIN u ON t.id = u.t_id WHERE u.k > 1 GROUP BY t.a ORDER BY t.a",
    "SELECT DISTINCT t.a FROM t JOIN u ON t.id = u.t_id ORDER BY t.a DESC",
    "SELECT t.id, u.id FROM t JOIN u ON t.id = u.t_id ORDER BY t.a DESC, u.k ASC, t.id LIMIT 8 OFFSET 2",
    "SELECT u.id, t.id FROM u JOIN t ON u.t_id = t.id WHERE t.a IN (1, 3) ORDER BY u.id, t.id",
    "SELECT t.id, u.id, ROW_NUMBER() OVER (ORDER BY t.a, u.id) FROM t JOIN u ON t.id = u.t_id ORDER BY t.id, u.id",
    "SELECT t.id, u.id FROM t JOIN u ON t.id = u.t_id WHERE t.a = 3 OR u.k = 1 ORDER BY t.id, u.id",
    # 顺序属性驱动的 ORDER BY 消除排序（索引前缀序）
    "SELECT a FROM t WHERE a > 1 ORDER BY a",
    "SELECT a FROM t WHERE a = 3 ORDER BY a",
    "SELECT DISTINCT a FROM t WHERE a > 1 ORDER BY a",
    "SELECT a, COUNT(*) FROM t WHERE a > 1 GROUP BY a ORDER BY a",
    "SELECT a FROM t WHERE a > 1 ORDER BY a LIMIT 5 OFFSET 1",
    # 三表连接 + NULL 与析取谓词组合，覆盖下推与连接顺序交互
    "SELECT t.id, u.id, v.id FROM t LEFT JOIN u ON t.id = u.t_id "
    "LEFT JOIN v ON u.k = v.k WHERE t.a IS NULL OR v.k = 3 ORDER BY t.id, u.id, v.id",
    "SELECT t.a, COUNT(*) FROM t JOIN u ON t.id = u.t_id "
    "LEFT JOIN v ON u.k = v.k WHERE t.b IS NOT NULL "
    "GROUP BY t.a HAVING COUNT(*) > 1 ORDER BY t.a",
    "SELECT DISTINCT t.a FROM t JOIN u ON t.id = u.t_id "
    "WHERE u.s LIKE 'x%' OR u.k IS NULL ORDER BY t.a DESC",
]


@pytest.fixture
def dbs(tmp_path):
    dbs = []
    for suffix in ("full", "toggled"):
        db = Database(tmp_path / f"join_{suffix}", checkpoint_wal_bytes=0)
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
        db.execute_one("CREATE TABLE u (id INT PRIMARY KEY, t_id INT, k INT, s TEXT)")
        db.execute_one("CREATE TABLE v (id INT PRIMARY KEY, k INT, label TEXT)")
        t_rows = [
            (1, 1, 2, "abc1"), (2, 3, 2, "abc1"), (3, 3, None, "abc2"),
            (4, 3, 3, "ABCD"), (5, 5, 1, "abd"), (6, 8, 5, None),
            (7, 13, 3, "abc9"), (8, 21, None, "bcd"), (9, 34, 1, "ab"),
            (10, 55, 2, "abc1"), (11, None, None, None), (12, None, 1, "abc1"),
        ]
        u_rows = [
            (1, 1, 1, "x"), (2, 1, 2, "y"), (3, 2, 1, None),
            (4, 3, 2, "z"), (5, 4, 3, "x"), (6, 5, 1, "y"),
            (7, 5, 2, "z"), (8, 8, 1, "x"), (9, 20, 9, "orphan"),
            (10, None, 1, "null_fk"), (11, 10, 3, "y"),
        ]
        v_rows = [(1, 1, "one"), (2, 2, "two"), (3, 3, "three"), (4, None, "none")]
        for table, rows in (("t", t_rows), ("u", u_rows), ("v", v_rows)):
            for row in rows:
                nulls = ", ".join("NULL" if x is None else repr(x) for x in row)
                db.execute_one(f"INSERT INTO {table} VALUES ({nulls})")
        db.execute_one("CREATE INDEX ix_t_a ON t (a)")
        db.execute_one("CREATE INDEX ix_t_s ON t (s)")
        db.execute_one("CREATE INDEX ix_u_tid ON u (t_id)")
        db.execute_one("CREATE INDEX ix_u_k ON u (k)")
        db.execute_one("ANALYZE t")
        db.execute_one("ANALYZE u")
        dbs.append(db)
    yield dbs
    for db in dbs:
        db.close()


def _run(db: Database, sql: str):
    try:
        return ("ok", [tuple(r) for r in db.execute_one(sql).rows])
    except Exception as exc:
        return ("err", type(exc).__name__, str(exc))


def _apply_toggle(binder, name: str) -> None:
    if name == "_pushdown_filters":
        binder._pushdown_filters = lambda bindings, where: bindings
    elif name == "_choose_join_order":
        binder._choose_join_order = lambda bindings, where: (None, 0, [])


def _disable_ordering_elimination(monkeypatch) -> None:
    """强制所有节点不承诺任何顺序，使每个 ORDER BY 都补一个 Sort。"""
    seen = set()
    stack = [PlanNode]
    while stack:
        cls = stack.pop()
        if cls in seen:
            continue
        seen.add(cls)
        monkeypatch.setattr(cls, "request_ordering", lambda self, wanted: 0)
        stack.extend(cls.__subclasses__())


@pytest.mark.parametrize("toggle", TOGGLES)
def test_non_index_rewrite_toggle_matches_full_plan(dbs, monkeypatch, toggle):
    """每一条连接/归约改写单独关闭后，结果仍须与全开计划一致。"""
    db_full, db_toggled = dbs
    baseline = [(sql, _run(db_full, "EXPLAIN " + sql), _run(db_full, sql)) for sql in QUERIES]
    original_new_binder = db_toggled.executor._new_binder

    def _new_binder():
        binder = original_new_binder()
        _apply_toggle(binder, toggle)
        return binder

    monkeypatch.setattr(db_toggled.executor, "_new_binder", _new_binder)
    _apply_toggle(db_toggled.executor.binder, toggle)
    if toggle == "request_ordering":
        _disable_ordering_elimination(monkeypatch)

    failures = []
    plan_diffs = 0
    for sql, full_explain, full_result in baseline:
        if full_explain != _run(db_toggled, "EXPLAIN " + sql):
            plan_diffs += 1
        right = _run(db_toggled, sql)
        if full_result != right:
            failures.append((sql, full_result, right))
    assert plan_diffs >= 1, f"单开关 {toggle} 未改变任何计划，失去区分度"
    assert not failures, f"单开关 {toggle} 与全开计划不一致：\n" + "\n".join(
        f"{sql}\n  full={left}\n  toggled={right}" for sql, left, right in failures
    )
