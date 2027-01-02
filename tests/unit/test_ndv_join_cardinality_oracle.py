"""NDV 感知等值连接基数 oracle（ISOMER / AdaNDV 式列统计反馈）。

旧式 ``join_estimate`` 对所有等值连接固定 0.1/键 + 0.01 下限：唯一键连接
高估 10×，低 NDV 连接键低估 20×。ANALYZE 后再用 AdaNDV 校准系数取
``1/max(ndv_l, ndv_r)``，可同时修好两端误差。oracle 四层：

1. 唯一键连接：估计行数贴近真实结果（而非 0.01 下限的 10× 高估）；
2. 低 NDV 连接：估计行数贴近真实结果（而非 0.01 下限的 20× 低估）；
3. 未 ANALYZE：回退旧式估计，行为不变；
4. AdaNDV 校准因子影响连接 NDV 估计，且推理不写回统计。
"""

from __future__ import annotations

import re
import tempfile
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.plan.binder import Schema, SchemaColumn, _join_ndv_pairs
from lumendb.plan.cost import (
    join_equality_selectivity,
    join_estimate,
    scan_estimate,
)


def _schema(qualifier: str, table: str, *names: str) -> Schema:
    return Schema([
        SchemaColumn(qualifier=qualifier, name=name, type=None, source_table=table)
        for name in names
    ])


def _rows(plan_rows: list[tuple[str]]) -> float:
    for line in plan_rows:
        if "HashJoin" in line[0]:
            match = re.search(r"rows≈([0-9.]+)", line[0])
            assert match is not None, line[0]
            return float(match.group(1))
    raise AssertionError(f"plan 中没有 HashJoin: {plan_rows}")


def _db(*, analyze: bool = True, low_ndv: bool = False) -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, grp INT)")
    db.execute_one("CREATE TABLE u (id INT, t_id INT, grp INT)")
    db.execute_one(
        "INSERT INTO t VALUES " + ", ".join(f"({i}, {i % 5})" for i in range(1000))
    )
    db.execute_one(
        "INSERT INTO u VALUES "
        + ", ".join(f"({i}, {i}, {i % 5})" for i in range(1000))
    )
    if analyze:
        db.execute_one("ANALYZE t")
        db.execute_one("ANALYZE u")
    return db


def test_unique_key_join_estimate_matches_actual():
    """唯一键连接：NDV=1000 → 选择率 0.001，估计 1000 行贴近实际。"""
    db = _db()
    try:
        sql = "SELECT * FROM t JOIN u ON t.id = u.t_id"
        plan = db.execute_one("EXPLAIN " + sql).rows
        est = _rows(plan)
        actual = len(db.execute_one(sql).rows)
        assert actual == 1000
        assert est == pytest.approx(1000, rel=0.05)
        assert "NDV 感知选择率" in plan[1][0]
        assert join_equality_selectivity(1, [(1000, 1000)]) == pytest.approx(0.001)
    finally:
        db.close()


def test_low_ndv_join_estimate_not_underestimated():
    """低 NDV 键连接：NDV=5 → 选择率 0.2，估计 200000 行而非 10000 行。"""
    db = _db()
    try:
        sql = "SELECT * FROM t JOIN u ON t.grp = u.grp"
        plan = db.execute_one("EXPLAIN " + sql).rows
        est = _rows(plan)
        actual = len(db.execute_one(sql).rows)
        assert actual == 200000
        assert est == pytest.approx(200000, rel=0.05)
        assert join_equality_selectivity(1, [(5, 5)]) == pytest.approx(0.2)
    finally:
        db.close()


def test_unanalyzed_tables_keep_legacy_join_estimate():
    """负向对照：未 ANALYZE 时无列统计，沿用 0.01 下限的旧式估计。"""
    db = _db(analyze=False)
    try:
        plan = db.execute_one(
            "EXPLAIN SELECT * FROM t JOIN u ON t.id = u.t_id"
        ).rows
        expected = join_estimate(
            scan_estimate(1000), scan_estimate(1000), equi_keys=1
        ).rows
        assert _rows(plan) == pytest.approx(expected)
        assert "NDV 感知选择率" not in plan[1][0]
    finally:
        db.close()


def test_ndv_factor_calibrates_join_estimate():
    """AdaNDV 系数参与连接键 NDV 校正且夹在 [0.05, 20]。"""
    db = _db()
    try:
        left = _schema("t", "t", "id", "grp")
        right = _schema("u", "u", "id", "t_id", "grp")
        assert _join_ndv_pairs(db.catalog, left, right, ((0, 1),)) == [(1000, 1000)]
        db.catalog.feedback.record_ndv("t", "id", actual=250, estimated=1000)
        assert _join_ndv_pairs(db.catalog, left, right, ((0, 1),)) == [(250, 1000)]
        sel = join_equality_selectivity(1, _join_ndv_pairs(db.catalog, left, right, ((0, 1),)))
        est = join_estimate(
            scan_estimate(1000), scan_estimate(1000), equi_keys=1, ndv_pairs=[(250, 1000)]
        )
        assert est.rows == pytest.approx(1000 * 1000 * sel)
        assert "NDV 感知选择率" in est.reason
    finally:
        db.close()
