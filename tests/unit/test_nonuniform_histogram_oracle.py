"""桶内四分位非均匀直方图 oracle（TKHist 式放宽桶内均匀假设）。

等宽直方图默认桶内均匀插值，遇到重尾/大量重复值时同一桶里的估计会严重
失真。ANALYZE 已经在内存里持有全部值，按桶记四分位点 (q1,q2,q3) 把每桶
切成等频子区间，零额外 IO 即可显著改善范围选择率。oracle 四层：

1. 重尾桶内空区间：均匀插值高估数百行，四分位估计贴近真值 0；
2. 点质量不丢：覆盖重复值的区间仍能估出全部重复行；
3. 目录落盘重开后四分位与估计保持；
4. 负向对照：均匀分布数据上四分位与均匀估计接近，不引入失真。
"""

from __future__ import annotations

import re
import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _explain_rows(db: Database, sql: str) -> float:
    text = " ".join(r[0] for r in db.execute_one("EXPLAIN " + sql).rows)
    matches = re.findall(r"rows≈(\d+)", text)
    assert matches, text
    return float(matches[0])


def _skewed_db(path: Path) -> Database:
    db = Database(path)
    db.execute_one("CREATE TABLE t (x INT)")
    rows = ["(3)"] * 1500 + [f"({i})" for i in range(10, 110)]
    db.execute_one("INSERT INTO t VALUES " + ", ".join(rows))
    db.execute_one("ANALYZE t")
    return db


def test_quartile_refines_skewed_bucket():
    """桶内空区间 [4,7]：均匀插值高估，四分位估计贴近真值 0。"""
    db = _skewed_db(Path(tempfile.mkdtemp()) / "db")
    try:
        stats = db.catalog.get_table("t").column_stats["x"]
        assert len(stats.bucket_quantiles) == len(stats.histogram) == 16
        sql = "SELECT * FROM t WHERE x BETWEEN 5 AND 6"
        assert db.execute_one(sql).rows == []
        nonuniform = _explain_rows(db, sql)
        stats.bucket_quantiles = []  # 退回均匀插值作为对照
        uniform = _explain_rows(db, sql)
        assert uniform > 100
        assert nonuniform < uniform / 3
    finally:
        db.close()


def test_point_mass_not_lost():
    """覆盖大量重复值 3 的点区间估出重复行，不因退化四分位丢权重。"""
    db = _skewed_db(Path(tempfile.mkdtemp()) / "db")
    try:
        sql = "SELECT * FROM t WHERE x BETWEEN 3 AND 4"
        assert len(db.execute_one(sql).rows) == 1500
        est = _explain_rows(db, sql)
        assert est > 1000
    finally:
        db.close()


def test_quantiles_survive_reopen():
    """四分位随目录持久化，重开库后估计不变。"""
    path = Path(tempfile.mkdtemp()) / "db"
    db = _skewed_db(path)
    try:
        sql = "SELECT * FROM t WHERE x BETWEEN 5 AND 6"
        before = _explain_rows(db, sql)
    finally:
        db.close()
    db = Database(path)
    try:
        assert len(db.catalog.get_table("t").column_stats["x"].bucket_quantiles) == 16
        assert _explain_rows(db, sql) == before
    finally:
        db.close()


def test_uniform_data_not_distorted():
    """负向对照：均匀分布上四分位估计与均匀插值接近。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (x INT)")
    db.execute_one("INSERT INTO t VALUES " + ", ".join(f"({i})" for i in range(1, 1601)))
    db.execute_one("ANALYZE t")
    try:
        sql = "SELECT * FROM t WHERE x BETWEEN 100 AND 300"
        nonuniform = _explain_rows(db, sql)
        db.catalog.get_table("t").column_stats["x"].bucket_quantiles = []
        uniform = _explain_rows(db, sql)
        assert abs(nonuniform - uniform) <= max(10.0, uniform * 0.15)
    finally:
        db.close()
