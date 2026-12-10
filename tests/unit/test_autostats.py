"""自动统计触发（autostat）：D 子系统的触发层。

ANALYZE 已经能采能用于代价估算，但没人自动去采：表从 10 行长到 10 万行后，
估算会一直错到底。这里钉住触发层的三件事——阈值形状、显式事务不触发、
从未分析过的表不触发。
"""

from __future__ import annotations

from lumendb.engine.database import Database


def _n_distinct(db: Database, column: str = "id") -> int:
    stats = db.catalog.get_table("t").column_stats.get(column)
    return stats.n_distinct if stats is not None else -1


def test_autostats_triggers_when_modified_rows_cross_threshold(tmp_path):
    db = Database(tmp_path / "autostats")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        for i in range(100):
            db.execute_one(f"INSERT INTO t VALUES ({i})")
        db.execute_one("ANALYZE t")
        assert _n_distinct(db) == 100

        # 阈值 = max(50, 10% × 100) = 50：40 行还没到线，统计保持旧值。
        for i in range(40):
            db.execute_one(f"INSERT INTO t VALUES ({100 + i})")
        assert _n_distinct(db) == 100
        assert db.catalog.get_table("t").stats_rows == 100

        # 第 41~50 行跨过线：跨过线那条语句自己把统计重采了（表共 150 行）。
        for i in range(9):
            db.execute_one(f"INSERT INTO t VALUES ({140 + i})")
        crossing = db.execute_one(f"INSERT INTO t VALUES ({149})")
        assert crossing.tag == "INSERT 1"  # 自动触发不往客户端吐回执
        assert _n_distinct(db) == 150
        assert db.catalog.get_table("t").stats_rows == 150
        assert (
            db.catalog.get_table("t").rows_modified_since_analyze == 0
        )  # 账已清零
    finally:
        db.close()


def test_autostats_threshold_scales_with_table_size(tmp_path):
    db = Database(tmp_path / "autostats-scale")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        for i in range(1000):
            db.execute_one(f"INSERT INTO t VALUES ({i})")
        db.execute_one("ANALYZE t")
        assert _n_distinct(db) == 1000

        # 阈值 = max(50, 10% × 1000) = 100：99 行不够，第 100 行触发
        # （触发时表共 1100 行，统计跟着重采到 1100）。
        for i in range(99):
            db.execute_one(f"INSERT INTO t VALUES ({1000 + i})")
        assert _n_distinct(db) == 1000
        db.execute_one(f"INSERT INTO t VALUES ({1099})")
        assert _n_distinct(db) == 1100
    finally:
        db.close()


def test_autostats_skips_never_analyzed_table(tmp_path):
    db = Database(tmp_path / "autostats-cold")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        for i in range(500):
            db.execute_one(f"INSERT INTO t VALUES ({i})")
        # 从未 ANALYZE：stats_rows = -1，没有基数可比较，只能等用户显式分析。
        assert db.catalog.get_table("t").stats_rows == -1
        assert _n_distinct(db) == -1
        assert not db.catalog.get_table("t").column_stats
    finally:
        db.close()


def test_autostats_deferred_until_after_explicit_transaction(tmp_path):
    db = Database(tmp_path / "autostats-txn")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
        for i in range(10):
            db.execute_one(f"INSERT INTO t VALUES ({i})")
        db.execute_one("ANALYZE t")

        db.execute_one("BEGIN")
        for i in range(100):
            db.execute_one(f"INSERT INTO t VALUES ({10 + i})")
        # 事务内不触发：ANALYZE 会扫到本事务未提交的行，改变语句语义。
        assert _n_distinct(db) == 10
        assert db.catalog.get_table("t").stats_rows == 10
        db.execute_one("COMMIT")

        # 事务外第一条自动提交语句把欠下的账结清。
        db.execute_one("INSERT INTO t VALUES (999)")
        assert _n_distinct(db) == 111
        assert db.catalog.get_table("t").stats_rows == 111
    finally:
        db.close()
