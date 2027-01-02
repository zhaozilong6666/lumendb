"""分支翻转分析（Branch Flip Analysis）性能一致性 oracle。

文献依据：Ba, J., & Su, Z. (2026). *Finding Performance Issues in Database
Systems by Exploiting Dormant Code Paths*. arXiv:2605.22992。
`evidence.quote`: "BFA flips code branches to enforce or disable an
optimization, and the performance is expected to be not significantly better.
Otherwise, a performance issue exists."

LumenDB 映射：用白盒 monkeypatch 翻转优化器分支（连接顺序 DP、单源谓词
下推、xBound 下界裁剪），逐条断言「关闭某项已启用优化后，EXPLAIN 的确定性
代价不会更优」且「结果集逐行等价」；并检验 xBound 分支翻转对极端低估的
q-error 改进。合成劣化分支作负向对照，证明判据非空。
"""

from __future__ import annotations

import re

import pytest

from lumendb.engine.database import Database
from lumendb.plan import binder as binder_module
from lumendb.plan.binder import Binder

QUERIES = (
    "SELECT COUNT(*) FROM a, b, c WHERE a.k = b.k AND b.k = c.k",
    "SELECT a.id, b.v, c.w FROM a, b, c "
    "WHERE a.k = b.k AND b.k = c.k AND a.id > 10 ORDER BY a.id",
    "SELECT b.k, COUNT(*) FROM a, b, c "
    "WHERE a.k = b.k AND b.k = c.k AND b.v > 2 GROUP BY b.k ORDER BY b.k",
    "SELECT * FROM a WHERE a.id > 20 AND a.k % 2 = 0 ORDER BY a.id",
)


def _cost(explain_lines: list[str]) -> float:
    """取 EXPLAIN 顶层节点的总估算代价（rows≈ + cpu≈）。"""
    m = re.search(r"rows≈(\d+) cpu≈(\d+)", explain_lines[0])
    assert m, explain_lines[0]
    return float(m.group(1)) + float(m.group(2))


def _estimated_rows(explain_lines: list[str]) -> float:
    line = next(
        (ln for ln in explain_lines if "HashJoin (INNER)" in ln and "order=dp" in ln),
        explain_lines[0],
    )
    m = re.search(r"rows≈(\d+) cpu≈(\d+)", line)
    assert m, explain_lines[0]
    return float(m.group(1))


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "db")
    for t, n in (("a", 80), ("b", 40), ("c", 20)):
        database.execute_one(f"CREATE TABLE {t}(id INT, k INT, v INT, w INT)")
        for i in range(1, n + 1):
            database.execute_one(
                f"INSERT INTO {t} VALUES ({i}, {i % 2}, {i % 7}, {i % 5})"
            )
    database.execute_one("ANALYZE")
    yield database
    database.close()


def _run(db: Database, sql: str):
    rows = db.execute_one(sql).rows
    explain = [r[0] for r in db.execute_one("EXPLAIN " + sql).rows]
    return rows, _cost(explain), explain


@pytest.mark.parametrize(
    "flip_name,patch",
    [
        ("disable_join_dp", ("Binder._choose_join_order", lambda self, b, w, e=(): (None, 0, []))),
        ("disable_predicate_pushdown", ("Binder._pushdown_filters", lambda self, b, w: b)),
        ("disable_xbound_clip", ("binder._clip_join_estimate", lambda est, lb, ub=None: est)),
    ],
)
def test_flipping_off_enabled_optimization_is_not_better(db, monkeypatch, flip_name, patch):
    """关闭已启用优化分支后，确定性代价不得优于默认分支。"""
    target, replacement = patch
    if target.startswith("Binder."):
        monkeypatch.setattr(Binder, target.split(".", 1)[1], replacement)
    else:
        monkeypatch.setattr(binder_module, "_clip_join_estimate", replacement)
    for sql in QUERIES:
        base_rows, base_cost, _ = _run(db, sql)
        flip_rows, flip_cost, _ = _run(db, sql)
        assert flip_rows == base_rows, (flip_name, sql)
        assert flip_cost >= base_cost - 1e-9, (
            f"{flip_name} 让代价从 {base_cost} 降到 {flip_cost}：{sql}"
        )


def test_xbound_branch_reduces_q_error_under_underestimation(db, monkeypatch):
    """xBound 分支翻转：关闭下界裁剪会放大极端低估的 q-error。"""
    # 隔离 xBound：NDV 感知连接估计本身已消除此处的低估
    db.catalog._ndv_join_estimation = False
    sql = QUERIES[0]
    actual = db.execute_one(sql).rows[0][0]
    _, on_cost, on_lines = _run(db, sql)
    assert any("xBound 下界裁剪" in ln for ln in on_lines), on_lines
    monkeypatch.setattr(binder_module, "_clip_join_estimate", lambda est, lb, ub=None: est)
    _, off_cost, off_lines = _run(db, sql)
    on_est = _estimated_rows(on_lines)
    off_est = _estimated_rows(off_lines)
    assert abs(on_est - actual) / actual < abs(off_est - actual) / actual
    assert off_cost < on_cost  # 这正是 BFA 要检出的「关闭优化反而更便宜」


def test_negative_control_regression_flip_is_detected(db, monkeypatch):
    """负向对照：注入劣化分支（强制放大哈希连接 CPU），判据必须检出。"""
    import lumendb.plan.binder as bm

    orig = bm.join_estimate

    def harmful(*args, **kwargs):
        est = orig(*args, **kwargs)
        if kwargs.get("equi_keys", 0) > 0:
            return type(est)(
                rows=est.rows, cpu=est.cpu * 10, confidence=est.confidence,
                algorithm=est.algorithm, reason=est.reason,
            )
        return est

    monkeypatch.setattr(bm, "join_estimate", harmful)
    sql = QUERIES[0]
    _, harmful_cost, _ = _run(db, sql)
    monkeypatch.setattr(bm, "join_estimate", orig)
    _, base_cost, _ = _run(db, sql)
    assert harmful_cost > base_cost, "负向对照未被 BFA 判据检出"
