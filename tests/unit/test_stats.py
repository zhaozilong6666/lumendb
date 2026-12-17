"""ANALYZE 与统计驱动估算：D 子系统的第一块。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError


def _plan(db: Database, sql: str) -> str:
    return "\n".join(row[0] for row in db.execute_one("EXPLAIN " + sql).rows)


def test_analyze_computes_column_stats_and_persists(tmp_path):
    db = Database(tmp_path / "stats")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, code INT, pad VARCHAR(16))")
    for i in range(12):
        db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 4}, 'p{i}')")
    result = db.execute_one("ANALYZE t")
    assert "3 column(s)" in result.tag
    table = db.catalog.get_table("t")
    assert table.stats_rows == 12
    assert table.column_stats["code"].n_distinct == 4
    assert table.column_stats["code"].null_frac == 0.0
    db.close()

    reopened = Database(tmp_path / "stats")
    try:
        table = reopened.catalog.get_table("t")
        assert table.stats_rows == 12
        assert table.column_stats["code"].n_distinct == 4
        assert table.column_stats["id"].n_distinct == 12
    finally:
        reopened.close()


def test_analyze_changes_equality_estimate(tmp_path):
    db = Database(tmp_path / "estimate")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, code INT)")
        for i in range(100):
            db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 4})")
        before = _plan(db, "SELECT id FROM t WHERE code = 1")
        assert "rows≈10" in before, before
        db.execute_one("ANALYZE t")
        after = _plan(db, "SELECT id FROM t WHERE code = 1")
        assert "rows≈25" in after, after
        assert "reason=顺序扫描基表" in after
    finally:
        db.close()


def test_explain_reports_index_choice_reason(tmp_path):
    db = Database(tmp_path / "access_reason")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, code INT)")
        for i in range(12):
            db.execute_one(f"INSERT INTO t VALUES ({i}, {i % 4})")
        db.execute_one("ANALYZE t")
        db.execute_one("CREATE INDEX ix_code ON t (code)")
        plan = _plan(db, "SELECT id FROM t WHERE code = 1")
        assert "IndexScan" in plan
        assert "reason=等值谓词命中索引" in plan
        assert "SeqScan≈12" in plan and "IndexScan≈3" in plan
    finally:
        db.close()


def test_index_choice_compares_costs_before_using_index(tmp_path):
    """索引不是规则命中即用：命中面太大时要让位给顺序扫描。"""
    db = Database(tmp_path / "index_cost")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        for i in range(1000):
            db.execute_one(f"INSERT INTO t VALUES ({i}, 1)")
        db.execute_one("CREATE INDEX ix_v ON t (v)")
        db.execute_one("ANALYZE t")

        broad = _plan(db, "SELECT id FROM t WHERE v = 1")
        assert "IndexScan" not in broad, broad
        assert "选顺序扫描" in broad, broad
        assert "代价 index≈" in broad, broad

        narrow = _plan(db, "SELECT v FROM t WHERE id = 500")
        assert "IndexScan t [t_pkey(id) = (500)]" in narrow, narrow
        assert "代价 index≈" in narrow and "< seq≈" in narrow, narrow
    finally:
        db.close()


def test_analyze_histogram_drives_range_estimate(tmp_path):
    db = Database(tmp_path / "range")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        for i in range(100):
            db.execute_one(f"INSERT INTO t VALUES ({i}, {i})")
        before = _plan(db, "SELECT id FROM t WHERE id > 90")
        assert "rows≈33" in before, before
        db.execute_one("ANALYZE t")
        after = _plan(db, "SELECT id FROM t WHERE id > 90")
        assert "rows≈10" in after, after
        assert "范围已由 IndexRange 应用" in after
        assert "SeqScan≈100 → IndexRange≈10" in after
    finally:
        db.close()


def test_string_histogram_drives_lexicographic_range_estimate(tmp_path):
    db = Database(tmp_path / "string_range")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, s TEXT)")
        for i in range(100):
            db.execute_one(f"INSERT INTO t VALUES ({i}, '{i:03d}')")
        before = _plan(db, "SELECT id FROM t WHERE s > '090'")
        assert "rows≈33" in before, before
        db.execute_one("ANALYZE t")
        stats = db.catalog.get_table("t").column_stats["s"]
        assert stats.min_value == "000"
        assert stats.max_value == "099"
        assert len(stats.histogram) == 16
        assert sum(count for _lo, _hi, count in stats.histogram) == 100
        after = _plan(db, "SELECT id FROM t WHERE s > '090'")
        assert "rows≈13" in after, after
        # 字符串边界不能按数值转换：'090' 在字典序里仍小于 '1'。
        assert stats.range_selectivity("090", None) == pytest.approx(0.13)
    finally:
        db.close()


def test_show_statistics_exposes_analyzed_catalog(tmp_path):
    db = Database(tmp_path / "show_stats")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, s TEXT)")
        for i in range(20):
            db.execute_one(f"INSERT INTO t VALUES ({i}, '{i:02d}')")
        db.execute_one("ANALYZE t")
        result = db.execute_one("SHOW STATISTICS FROM t")
        assert [col.name for col in result.columns] == [
            "table",
            "column",
            "rows",
            "n_distinct",
            "null_frac",
            "min",
            "max",
            "buckets",
            "sample_rows",
        ]
        rows = {row[1]: row for row in result.rows}
        assert rows["id"][2:] == (20, 20, 0.0, "0.0", "19.0", 16, 0)
        assert rows["s"][2:] == (20, 20, 0.0, "00", "19", 16, 0)
        assert result.tag == "STATISTICS 2"
    finally:
        db.close()


def test_analyze_sample_bounds_memory_and_stays_approximate(tmp_path):
    db = Database(tmp_path / "sample")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, s TEXT)")
    for i in range(100):
        db.execute_one(f"INSERT INTO t VALUES ({i}, '{i:03d}')")
    result = db.execute_one("ANALYZE t SAMPLE 10")
    assert result.affected == 100
    assert "抽样 10 行" in result.notice
    table = db.catalog.get_table("t")
    assert table.stats_rows == 100
    assert table.row_count_hint == 100
    id_stats = table.column_stats["id"]
    # 样本里 10 行全不重复，判为唯一列后外推成 100——这正是抽样 ANALYZE
    # 该给的结果。此前直接把样本 distinct 个数（10）当全表值，等值选择率
    # 会被放大 10 倍。
    assert id_stats.n_distinct == 100
    assert sum(bucket[2] for bucket in id_stats.histogram) == 10
    assert db.execute_one("SHOW STATISTICS FROM t").rows[0][-1] == 10
    with pytest.raises(BinderError):
        db.execute_one("ANALYZE t SAMPLE 0")
    db.close()


def _sample_stats(db: Database, rows: list[tuple], sample: int) -> dict:
    """建表、灌数据、抽样 ANALYZE，返回该表的 column_stats。"""
    db.execute_one("CREATE TABLE t (a INT, b INT)")
    values = ",".join(f"({a},{b})" for a, b in rows)
    db.execute_one(f"INSERT INTO t VALUES {values}")
    db.execute_one(f"ANALYZE t SAMPLE {sample}")
    return db.catalog.get_table("t").column_stats


def test_sample_distinct_is_extrapolated_for_unique_column(tmp_path):
    """唯一列抽样后必须外推回全表行数，不能停在样本大小。

    直接数样本 distinct 会让等值选择率放大 N/n 倍：2000 行表抽 200 行，
    唯一列的等值谓词会被估成 10 行而不是 1 行，索引代价随之失真。
    """
    db = Database(tmp_path / "unique")
    try:
        stats = _sample_stats(db, [(i, i) for i in range(2000)], 200)
        assert stats["a"].n_distinct == 2000
        # 等值选择率 1/2000，与全量 ANALYZE 一致。
        assert stats["a"].equality_selectivity == pytest.approx(1 / 2000)
    finally:
        db.close()


def test_sample_distinct_stays_close_for_repeated_values(tmp_path):
    """低基数列抽样后不能被外推成"几乎唯一"。

    500 个值各出现 4 次时，200 行的样本里几乎每个值都只出现一次；若照
    "单例都还有一份"外推，会把 500 估成 1500 以上。Haas–Stokes 的形式在
    这里收敛到真值附近，容差给到 ±25%。
    """
    db = Database(tmp_path / "repeated")
    try:
        stats = _sample_stats(db, [(i, i % 500) for i in range(2000)], 200)
        estimated = stats["b"].n_distinct
        assert 375 <= estimated <= 625, f"估成 {estimated}，真实值 500"
    finally:
        db.close()


def test_sample_distinct_never_exceeds_row_count(tmp_path):
    """外推值不能超过总行数，也不能小于样本里已经看到的个数。"""
    db = Database(tmp_path / "bounded")
    try:
        # 60 行里只有 3 个取值，样本 10 行必然全是重复值。
        stats = _sample_stats(db, [(i % 3, i) for i in range(60)], 10)
        assert stats["a"].n_distinct == 3
        assert stats["b"].n_distinct <= 60
        assert stats["b"].n_distinct >= 10
    finally:
        db.close()


def test_full_analyze_does_not_extrapolate(tmp_path):
    """不抽样时 distinct 就是精确值，外推逻辑必须原样放行。"""
    db = Database(tmp_path / "full")
    try:
        stats = _sample_stats(db, [(i, i % 7) for i in range(140)], 140)
        assert stats["a"].n_distinct == 140
        assert stats["b"].n_distinct == 7
    finally:
        db.close()
