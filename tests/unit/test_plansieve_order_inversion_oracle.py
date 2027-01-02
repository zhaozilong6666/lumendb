"""PLANSIEVE 式子计划相对次序翻转 oracle（arXiv:2501.16544）。

统计缺失或过期时单个算子的 q-error 可能未越阈值，但连接两侧子计划在所有
谓词求值后的相对大小已经反转，优化器据此选出的构建侧/访问路径次优。
ANALYZE 前后对照验证告警只在次序真翻转时出现，且结果集逐行一致。
"""

from __future__ import annotations

from pathlib import Path

from lumendb.engine.database import Database


def _explain_analyze(db: Database, sql: str) -> str:
    return "\n".join(str(row[0]) for row in db.execute_one("EXPLAIN ANALYZE " + sql).rows)


def test_order_inversion_warns_before_analyze_and_clears_after(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE lhs (id INT, g INT)")
        db.execute_one("CREATE TABLE rhs (id INT, g INT)")
        # lhs.g 全为 1 且不 ANALYZE：默认等值选择率把 lhs 支路严重低估
        db.execute_one(
            "INSERT INTO lhs VALUES "
            + ", ".join(f"({i}, 1)" for i in range(2000))
        )
        db.execute_one(
            "INSERT INTO rhs VALUES "
            + ", ".join(f"({i}, {i % 100})" for i in range(600))
        )
        db.execute_one("ANALYZE rhs")
        sql = (
            "SELECT * FROM (SELECT * FROM lhs WHERE g = 1) a "
            "JOIN rhs ON a.id = rhs.id"
        )
        expected = db.execute_one(sql).rows
        text = _explain_analyze(db, sql)
        assert "子计划次序翻转" in text
        assert sorted(db.execute_one(sql).rows) == sorted(expected)

        db.execute_one("ANALYZE lhs")
        assert "子计划次序翻转" not in _explain_analyze(db, sql)
        assert sorted(db.execute_one(sql).rows) == sorted(expected)
    finally:
        db.close()


def test_accurate_order_does_not_warn(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE lhs (id INT, g INT)")
        db.execute_one("CREATE TABLE rhs (id INT, g INT)")
        db.execute_one(
            "INSERT INTO lhs VALUES "
            + ", ".join(f"({i}, 1)" for i in range(100))
        )
        db.execute_one(
            "INSERT INTO rhs VALUES "
            + ", ".join(f"({i}, {i % 100})" for i in range(600))
        )
        db.execute_one("ANALYZE lhs")
        db.execute_one("ANALYZE rhs")
        text = _explain_analyze(
            db,
            "SELECT * FROM (SELECT * FROM lhs WHERE g = 1) a "
            "JOIN rhs ON a.id = rhs.id",
        )
        assert "子计划次序翻转" not in text
    finally:
        db.close()
