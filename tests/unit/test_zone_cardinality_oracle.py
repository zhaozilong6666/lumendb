"""存储共设计基数估算 oracle（高 NDV 冷启动 + 页级 zone map 收紧）。

两个耦合的修复让冷启动点查不再被高估 200× 并触发假计划质量告警：
1. ``MIN_PREDICATE_SELECTIVITY=1e-6`` 把单表谓词下限与连接兜底
   ``MIN_SELECTIVITY=0.01`` 解耦：ANALYZE 得到的 1/ndv 不再被截断；
2. 页级 zone map（写入路径已有，零额外存储）收紧等值选择率
   ``base · (命中 zone 页数 + 无 zone 页数) / 总页数``，只减不增，
   无 zone/重开库/小表时返回 None 保守回退。
oracle 五层：

1. 20000 行唯一列乱序点查冷启动 rows≈1，无假告警，与真实行数一致；
2. 聚集写入的窄 zone 进一步收紧选择率（strictly < 1/ndv）；
3. 重开库无内存 zone 时回退，估算仍准确、不崩；
4. 小表（<500 行 / <8 页）不启用 zone 提示；
5. 范围谓词与 EXPLAIN ANALYZE 反馈路径不受影响。
"""

from __future__ import annotations

import random
import re

from lumendb.engine.database import Database


def _rows_estimate(db: Database, sql: str) -> float:
    lines = [row[0] for row in db.execute_one(f"EXPLAIN {sql}").rows]
    m = re.search(r"rows≈([0-9.]+)", lines[0])
    assert m is not None, lines
    return float(m.group(1))


def _populate(db: Database, rows: int, shuffled: bool) -> None:
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    ids = list(range(rows))
    if shuffled:
        random.Random(11).shuffle(ids)
    for i in ids:
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i})")
    db.execute_one("ANALYZE t")


def test_high_ndv_cold_equality_estimate_is_accurate(tmp_path):
    """20000 行唯一列冷启动点查 rows≈1，无假计划质量告警。"""
    db = Database(tmp_path / "cold")
    try:
        _populate(db, 20000, shuffled=True)
        sql = "SELECT * FROM t WHERE id = 777"
        plan = " ".join(row[0] for row in db.execute_one(f"EXPLAIN {sql}").rows)
        assert _rows_estimate(db, sql) <= 3
        assert "计划质量告警" not in plan
        assert db.execute_one(sql).rows == [(777, 777)]
    finally:
        db.close()


def test_clustered_zone_strictly_tightens_selectivity(tmp_path):
    """顺序写入的窄 zone 使等值选择率严格小于 1/ndv，且不破坏结果。"""
    db = Database(tmp_path / "clustered")
    try:
        _populate(db, 20000, shuffled=False)
        base = 1 / 20000
        refined = db.executor._zone_equality_selectivity("t", "id", 777, base)
        assert refined is not None and refined < base
        assert _rows_estimate(db, "SELECT * FROM t WHERE id = 777") <= 3
        assert db.execute_one("SELECT * FROM t WHERE id = 777").rows == [
            (777, 777)
        ]
    finally:
        db.close()


def test_reopen_without_zone_stats_falls_back_safely(tmp_path):
    """重开库没有内存 zone，zone 提示回退 None，估算仍准确。"""
    db = Database(tmp_path / "reopen")
    _populate(db, 20000, shuffled=True)
    db.close()
    reopened = Database(tmp_path / "reopen")
    try:
        assert (
            reopened.executor._zone_equality_selectivity("t", "id", 777, 1 / 20000)
            is None
        )
        assert _rows_estimate(reopened, "SELECT * FROM t WHERE id = 777") <= 3
    finally:
        reopened.close()


def test_small_table_skips_zone_hint(tmp_path):
    """小表 guard：stats_rows < 500 时不用 zone 提示，避免小样本噪声。"""
    db = Database(tmp_path / "small")
    try:
        _populate(db, 200, shuffled=True)
        assert (
            db.executor._zone_equality_selectivity("t", "id", 7, 1 / 200)
            is None
        )
    finally:
        db.close()


def test_range_and_feedback_paths_unchanged(tmp_path):
    """范围谓词不套等值 zone 提示；EXPLAIN ANALYZE 反馈优先于统计。"""
    db = Database(tmp_path / "range")
    try:
        _populate(db, 20000, shuffled=True)
        sql = "SELECT * FROM t WHERE id = 777"
        before = _rows_estimate(db, sql)
        db.execute_one(f"EXPLAIN ANALYZE {sql}")
        after = _rows_estimate(db, sql)
        assert before <= 3 and after <= 3
        assert _rows_estimate(db, "SELECT * FROM t WHERE id > 19990") >= 1
    finally:
        db.close()
