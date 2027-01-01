"""索引顾问 workload 反馈 oracle（AIM/AutoIndexer 式自适应索引的本地映射）。

AIM（PVLDB 2026, arXiv:2605.31406）与 AutoIndexer（arXiv:2507.23084）的核心
思想：索引该建什么由真实 workload 反馈决定，而不是拍脑袋。LumenDB 的本地
映射：执行期累计每表每列被等值/范围/IN 谓词命中的次数（``SHOW INDEX
SUGGESTIONS``），对高频谓词列 + 尚无单列索引的列给出 CREATE INDEX 建议。

oracle 三层：
1. 统计真实：等值/范围/IN 各计一次，查询次数与命中次数一致；
2. 建议正确：已建索引的列不再建议（否则重复建设）；
3. 排序正确：等值命中多的列排前面（等值对索引收益最大）。
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from lumendb.engine.database import Database


def _make_db() -> Database:
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT, name TEXT, score INT)")
    for i in range(200):
        db.execute_one(
            f"INSERT INTO t VALUES ({i}, 'user{i}', {i % 10})"
        )
    return db


def test_workload_tallies_predicate_columns():
    """统计真实：等值/范围/IN 各计一次，次数与查询一致。"""
    db = _make_db()
    db.execute_one("SELECT * FROM t WHERE id = 5")
    db.execute_one("SELECT * FROM t WHERE id = 6")
    db.execute_one("SELECT * FROM t WHERE score > 3")
    db.execute_one("SELECT * FROM t WHERE name IN ('a', 'b')")
    w = db.executor._workload["t"]
    assert w["id"]["eq"] == 2
    assert w["score"]["range"] == 1
    assert w["name"]["in"] == 1


def test_suggestion_skips_indexed_columns():
    """已有单列索引的列不重复建议。"""
    db = _make_db()
    db.execute_one("CREATE INDEX ix_id ON t (id)")
    for _ in range(3):
        db.execute_one("SELECT * FROM t WHERE id = 5")
    db.execute_one("SELECT * FROM t WHERE score > 3")  # 范围谓词命中但无索引
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR t")
    columns = [row[1] for row in res.rows]
    assert "id" not in columns
    assert "score" in columns  # 范围谓词命中但无索引 → 建议


def test_suggestion_orders_by_equality_weight():
    """等值命中多的列排前面（eq×3 > range×2 > in×1）。"""
    db = _make_db()
    db.execute_one("SELECT * FROM t WHERE id = 1")  # eq ×1 → 3 分
    db.execute_one("SELECT * FROM t WHERE score > 1")  # range ×1 → 2 分
    db.execute_one("SELECT * FROM t WHERE name IN ('x')")  # in ×1 → 1 分
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR t")
    columns = [row[1] for row in res.rows]
    assert columns == ["id", "score", "name"]


def test_suggestion_sql_is_executable():
    """建议的 CREATE INDEX 可直接执行，且建后不再建议该列。"""
    db = _make_db()
    for _ in range(2):
        db.execute_one("SELECT * FROM t WHERE id = 5")
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR t")
    sql = res.rows[0][4]
    assert sql.startswith("CREATE INDEX ix_t_id ON t (id)")
    db.execute_one(sql)
    res2 = db.execute_one("SHOW INDEX SUGGESTIONS FOR t")
    assert all(row[1] != "id" for row in res2.rows)
    # 索引真的生效：点查走索引（EXPLAIN 全文里出现索引名/IndexLookup）
    plan = " ".join(r[0] for r in db.execute_one("EXPLAIN SELECT * FROM t WHERE id = 5").rows)
    assert "ix_t_id" in plan or "IndexLookup" in plan


def test_no_queries_no_suggestions():
    """没有 workload 就没有建议（负向对照：空表不出建议）。"""
    db = Database(Path(tempfile.mkdtemp()) / "db")
    db.execute_one("CREATE TABLE t (id INT)")
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR t")
    assert res.rows == []


def test_unknown_table_raises():
    db = _make_db()
    try:
        db.execute_one("SHOW INDEX SUGGESTIONS FOR nope")
        raised = False
    except Exception:
        raised = True
    assert raised


def test_high_churn_gets_write_amplification_warning():
    """成本意识：更新 churn 高（>10% 行数）时建议附写放大警告。"""
    db = _make_db()
    for _ in range(2):
        db.execute_one("SELECT * FROM t WHERE id = 5")
    # 25 次 UPDATE 超过 200 行的 10% churn
    for i in range(25):
        db.execute_one(f"UPDATE t SET score = {i} WHERE id = {i}")
    res = db.execute_one("SHOW INDEX SUGGESTIONS FOR t")
    sql = res.rows[0][4]
    assert "注意" in sql and "churn" in sql


def test_all_tables_suggestion():
    """不带 FOR：全库建议，跨表汇总。"""
    db = _make_db()
    db.execute_one("CREATE TABLE u (k INT)")
    db.execute_one("INSERT INTO u VALUES (1)")
    db.execute_one("SELECT * FROM u WHERE k = 1")
    db.execute_one("SELECT * FROM t WHERE id = 1")
    res = db.execute_one("SHOW INDEX SUGGESTIONS")
    tables = {row[0] for row in res.rows}
    assert {"t", "u"} <= tables
