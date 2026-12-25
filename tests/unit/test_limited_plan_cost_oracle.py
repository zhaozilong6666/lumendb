"""PUPPY 风格有限优化计划代价非退化 oracle。

文献：Xu et al., *Puppy: Finding Performance Degradation Bugs in DBMSs via
Limited Optimization Plan Comparison*, ICSE 2025, doi:10.1109/icse55347.2025.00045。
核心思想：禁用一项优化得到「有限优化计划」，与全优化计划对比；若开启优化
反而更慢，就是性能退化 bug。本库用 EXPLAIN 的确定性 ``cpu≈`` 估算替代
不稳定的墙钟计时，同时要求真实结果逐条等价：

* 4 个单开关（谓词下推 / 连接重排 / ORDER BY 消除排序 / 索引访问）×
  2 组数据规模/偏斜 × 17 条查询形状；
* 断言 ``cost(full) <= cost(limited)``（含残余 Filter 后的完整子树代价），
  否则说明代价模型在不同路径间不一致；
* 负向对照：颠倒 full/limited 代价后检查器必须拒绝，证明判据非空。
"""

from __future__ import annotations

import math
import re
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.plan.nodes import PlanNode

_COST_RE = re.compile(r"cpu≈([0-9]+(?:\.[0-9]+)?)")
_ROWS_RE = re.compile(r"rows≈([0-9]+(?:\.[0-9]+)?)")

QUERIES = [
    "SELECT t.id, u.id, t.a, u.k FROM t JOIN u ON t.id = u.t_id ORDER BY t.id, u.id",
    "SELECT t.id, u.id FROM t JOIN u ON t.id = u.t_id WHERE t.a > 2 AND u.k >= 2 ORDER BY t.id, u.id",
    "SELECT t.a, COUNT(*) FROM t JOIN u ON t.id = u.t_id WHERE u.k > 1 GROUP BY t.a ORDER BY t.a",
    "SELECT DISTINCT t.a FROM t JOIN u ON t.id = u.t_id ORDER BY t.a DESC",
    "SELECT t.id, u.id FROM t JOIN u ON t.id = u.t_id ORDER BY t.a DESC, u.k ASC LIMIT 8 OFFSET 2",
    "SELECT t.id FROM t WHERE t.a = 3 ORDER BY t.id",
    "SELECT t.id FROM t WHERE t.a > 2 ORDER BY t.a",
    "SELECT t.id, t.s FROM t WHERE t.s = 'abc1' ORDER BY t.id",
    "SELECT t.a, COUNT(*) FROM t WHERE t.a > 1 GROUP BY t.a ORDER BY t.a",
    "SELECT DISTINCT t.a FROM t WHERE t.a > 1 ORDER BY t.a",
    "SELECT t.id FROM t WHERE t.a IN (1, 3, 5) ORDER BY t.id",
    "SELECT t.id FROM t WHERE t.a BETWEEN 2 AND 10 ORDER BY t.a",
    "SELECT t.id, u.id FROM t LEFT JOIN u ON t.id = u.t_id WHERE t.a < 10 ORDER BY t.id, u.id",
    "SELECT u.id, t.id FROM u JOIN t ON u.t_id = t.id WHERE t.a IN (1, 3) ORDER BY u.id, t.id",
    "SELECT t.id, u.id, v.id FROM t JOIN u ON t.id = u.t_id JOIN v ON u.k = v.k "
    "WHERE t.a = 3 ORDER BY t.id, u.id, v.id",
    "SELECT t.id, u.id, v.id FROM t JOIN u ON t.id = u.t_id JOIN v ON u.k = v.k "
    "WHERE v.k = 3 AND t.a > 1 ORDER BY t.id, u.id, v.id",
    "SELECT t.a, COUNT(*) FROM t JOIN u ON t.id = u.t_id LEFT JOIN v ON u.k = v.k "
    "WHERE t.b IS NOT NULL GROUP BY t.a HAVING COUNT(*) > 1 ORDER BY t.a",
]


def _cost(db: Database, sql: str) -> tuple[float, float, str]:
    lines = [r[0] for r in db.execute_one("EXPLAIN " + sql).rows]
    m, r = _COST_RE.search(lines[0]), _ROWS_RE.search(lines[0])
    assert m and r, f"EXPLAIN 首行没有 cpu≈/rows≈：{lines[0]}"
    cpu, rows = float(m.group(1)), float(r.group(1))
    assert math.isfinite(cpu) and cpu >= 0 and math.isfinite(rows) and rows >= 0
    return cpu, rows, "\n".join(lines)


def _setup(root: Path, scale: int, skew: bool = False) -> Database:
    db = Database(root / "db")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
    db.execute_one("CREATE TABLE u (id INT PRIMARY KEY, t_id INT, k INT, s TEXT)")
    db.execute_one("CREATE TABLE v (id INT PRIMARY KEY, k INT, label TEXT)")
    db.execute_one("CREATE INDEX ix_t_a ON t (a)")
    db.execute_one("CREATE INDEX ix_t_s ON t (s)")
    db.execute_one("CREATE INDEX ix_u_tid ON u (t_id)")
    db.execute_one("CREATE INDEX ix_u_k ON u (k)")
    for i in range(1, scale + 1):
        a = 3 if skew and i % 5 else i % 40
        s = "abc1" if skew and i % 4 else f"abc{i % 7}"
        db.execute_one(f"INSERT INTO t VALUES ({i}, {a}, {i % 9}, '{s}')")
        db.execute_one(f"INSERT INTO u VALUES ({i}, {(i % scale) + 1}, {i % 12}, 'x')")
        db.execute_one(f"INSERT INTO v VALUES ({i}, {i % 12}, 'v{i % 3}')")
    db.execute_one("ANALYZE t")
    db.execute_one("ANALYZE u")
    return db


def _disable_ordering_elimination(monkeypatch) -> None:
    seen, stack = set(), [PlanNode]
    while stack:
        cls = stack.pop()
        if cls in seen:
            continue
        seen.add(cls)
        monkeypatch.setattr(cls, "request_ordering", lambda self, wanted: 0)
        stack.extend(cls.__subclasses__())


def _patch_toggle(db: Database, monkeypatch, toggle: str) -> None:
    orig = db.executor._new_binder

    def _new_binder():
        binder = orig()
        if toggle == "_pushdown_filters":
            binder._pushdown_filters = lambda bindings, where: bindings
        elif toggle == "_choose_join_order":
            binder._choose_join_order = lambda bindings, where: (None, 0, [])
        elif toggle == "no_index":
            for name in dir(binder):
                if name.startswith("_try_index_") or name.startswith("_index_"):
                    setattr(binder, name, lambda *a, **k: None)
        return binder

    monkeypatch.setattr(db.executor, "_new_binder", _new_binder)
    if toggle == "no_index":
        binder = db.executor.binder
        for name in dir(binder):
            if name.startswith("_try_index_") or name.startswith("_index_"):
                setattr(binder, name, lambda *a, **k: None)
    if toggle == "request_ordering":
        _disable_ordering_elimination(monkeypatch)


def _assert_no_regression(label: str, full: float, limited: float, tol: float = 1e-6):
    assert full <= limited + tol, f"{label}: 全优化计划更贵 full={full} > limited={limited}"


@pytest.mark.parametrize(
    "toggle", ("_pushdown_filters", "_choose_join_order", "request_ordering", "no_index")
)
@pytest.mark.parametrize("scale,skew", ((6, False), (40, True)))
def test_limited_optimization_never_cheaper(tmp_path, monkeypatch, scale, skew, toggle):
    full_db = _setup(tmp_path / "full", scale, skew)
    lim_db = _setup(tmp_path / "lim", scale, skew)
    try:
        baseline = [(sql, _cost(full_db, sql)) for sql in QUERIES]
        _patch_toggle(lim_db, monkeypatch, toggle)
        diffs = 0
        for sql, (cpu_full, rows_full, plan_full) in baseline:
            cpu_lim, rows_lim, plan_lim = _cost(lim_db, sql)
            assert full_db.execute(sql) == lim_db.execute(sql), (sql, toggle)
            if plan_lim != plan_full:
                diffs += 1
            _assert_no_regression(
                f"scale={scale} skew={skew} {toggle} {sql}", cpu_full, cpu_lim
            )
        if toggle == "no_index" or (toggle == "request_ordering" and scale == 6):
            assert diffs >= 1, f"开关 {toggle} 未改变任何计划文本，失去区分度"
    finally:
        full_db.close()
        lim_db.close()
        monkeypatch.undo()


def test_checker_catches_regression():
    with pytest.raises(AssertionError, match="全优化计划更贵"):
        _assert_no_regression("negative", full=20.0, limited=5.0)
    _assert_no_regression("ok", full=5.0, limited=20.0)
    _assert_no_regression("ok-equal", full=5.0, limited=5.0)
