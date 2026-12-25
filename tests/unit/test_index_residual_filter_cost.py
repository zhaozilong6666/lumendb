"""索引路径代价必须计入残余 Filter：PUPPY 代价 oracle 抓到的真退化回归。

索引识别器命中后仍挂一层 ``Filter(compile(where))`` 做语义复核，该 Filter
按输出行数计 CPU。旧版在 ``estimate.total >= seq_estimate.total`` 的比较里
只算索引扫描本身，漏掉这层复核：高选择率范围查询（如偏斜数据上的
``a > 1``，40/40 行命中）会误选 IndexRange，导致整棵计划比 SeqScan 更贵。
"""

from __future__ import annotations

from lumendb.engine.database import Database
from lumendb.plan.binder import Binder
from lumendb.plan.cost import CostEstimate, filter_estimate

SKEW_QUERY = "SELECT t.a, COUNT(*) FROM t WHERE t.a > 1 GROUP BY t.a ORDER BY t.a"


def _plan(db: Database, sql: str) -> list[str]:
    return [r[0] for r in db.execute_one("EXPLAIN " + sql).rows]


def _root_cpu(plan: list[str]) -> float:
    import re

    m = re.search(r"cpu≈([0-9]+(?:\.[0-9]+)?)", plan[0])
    assert m, plan[0]
    return float(m.group(1))


def _db(path) -> Database:
    db = Database(path / "db")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
    db.execute_one("CREATE INDEX ix_t_a ON t (a)")
    for i in range(1, 41):
        a = 3 if i % 5 else i % 40
        db.execute_one(f"INSERT INTO t VALUES ({i}, {a}, {i % 9}, 'x')")
    db.execute_one("ANALYZE t")
    return db


def test_index_subtree_total_includes_residual_filter():
    scan = CostEstimate(rows=40.0, cpu=64.9, confidence="stats")
    # 残余 Filter 的选择率固定为 1.0，只做逐行复核
    assert Binder._index_subtree_total(scan) == filter_estimate(scan, 1.0).total
    # 旧比较把 104.9 拿去跟 seq≈118 比；真实子树 144.9 应当输给顺序扫描
    assert Binder._index_subtree_total(scan) == 144.9
    assert scan.total < 118.0 < Binder._index_subtree_total(scan)


def test_high_selectivity_range_prefers_seq_scan(tmp_path, monkeypatch):
    full = _db(tmp_path / "full")
    limited = _db(tmp_path / "limited")
    try:
        plan_full = _plan(full, SKEW_QUERY)
        assert "SeqScan t" in "\n".join(plan_full), plan_full
        assert "IndexRangeScan" not in "\n".join(plan_full), plan_full

        # 禁用所有索引识别器作为有限优化参照：全优化计划不得更贵
        binder = limited.executor.binder
        for name in dir(binder):
            if name.startswith("_try_index_") or name.startswith("_index_"):
                monkeypatch.setattr(binder, name, lambda *a, **k: None)
        plan_limited = _plan(limited, SKEW_QUERY)
        assert _root_cpu(plan_full) <= _root_cpu(plan_limited), (plan_full, plan_limited)
        assert full.execute(SKEW_QUERY) == limited.execute(SKEW_QUERY)
    finally:
        full.close()
        limited.close()
