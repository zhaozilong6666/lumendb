"""`ANALYZE` 的回执要说清"采到了什么"。

统计是优化器输入，用户看不见字段值；如果回执只写"分析了 N 列"，就没法判断
`n_distinct` 是不是 0（全 NULL）、抽样是不是太少。这里钉住回执里的关键数字。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


@pytest.fixture
def db(tmp_path):
    db = Database(tmp_path / "db", checkpoint_wal_bytes=0)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT, s TEXT)")
    for i in range(50):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 5}, '{'x' * (i % 3)}')")
    db.execute_one("INSERT INTO t VALUES (100, NULL, NULL)")
    yield db
    db.close()


def test_notice_reports_collected_stats(db):
    result = db.execute_one("ANALYZE t")
    notice = result.notice or ""
    assert "n_distinct=" in notice
    assert "null=" in notice
    assert "t.id n_distinct=51" in notice
    assert "t.v n_distinct=5" in notice  # 5 个非 NULL 取值


def test_notice_is_bounded_for_wide_tables(db):
    """宽表不能把回执刷成一行长文：最多回显 6 列。"""
    db.execute_one(
        "CREATE TABLE wide (" + ", ".join(f"c{i} INT" for i in range(10)) + ")"
    )
    db.execute_one("ANALYZE wide")
    notice = db.execute_one("ANALYZE wide").notice or ""
    assert notice.count("n_distinct=") <= 12  # t 的 3 列 + wide 的 6 列
