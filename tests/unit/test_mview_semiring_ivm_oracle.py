"""物化视图 semiring IVM oracle（arXiv:2606.07795）。

验证六件事：
1. 增量正确性：INSERT VALUES 后维护结果与从头重算逐批 bag 一致；
2. 回退路由：UPDATE/DELETE、自连接、聚合、DISTINCT 按论文二分回退
   全量重算且结果仍与重算一致（NC3 路由安全）；
3. bag 多重性：重复输出元组的计数精确；
4. 只读守卫：对 MV 直接 DML / DROP TABLE 被拒；
5. NC1 吞增量：跳过一次 delta 应用必须被「维护 vs 重算」比对检出，
   恢复后下一条 INSERT 自愈；
6. NC2 符号翻转：把 delta 按 DELETE 应用必须被检出。
"""

import tempfile
from collections import Counter
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError, TableAlreadyExistsError
from lumendb.sql.ast import Literal
from lumendb.sql.parser import parse_sql

JOIN_SQL = (
    "SELECT c.name, o.total FROM customer c JOIN orders o "
    "ON c.cid = o.cid WHERE c.type = 'vip'"
)


def _db(tmp_path):
    db = Database(Path(tmp_path) / "db")
    db.execute_one("CREATE TABLE customer (cid INTEGER, name TEXT, type TEXT)")
    db.execute_one("CREATE TABLE orders (oid INTEGER, cid INTEGER, total DOUBLE)")
    db.execute_one("INSERT INTO customer VALUES (1, 'alice', 'vip'), (2, 'bob', 'std')")
    db.execute_one("INSERT INTO orders VALUES (10, 1, 9.5)")
    return db


def _bag(rows):
    return Counter(tuple(r) for r in rows)


def test_incremental_insert_batches_match_recompute(tmp_path):
    db = _db(tmp_path)
    r = db.execute_one(f"CREATE MATERIALIZED VIEW vip AS {JOIN_SQL}")
    assert "增量维护" in r.notice
    assert _bag(db.execute_one("SELECT * FROM vip").rows) == _bag(
        db.execute_one(JOIN_SQL).rows
    )
    base_fallback = db.executor._mv_fallback_count
    for batch in [
        "INSERT INTO customer VALUES (3, 'carol', 'vip')",
        "INSERT INTO orders VALUES (11, 3, 4.5)",
        "INSERT INTO orders VALUES (12, 1, 7.0), (13, 1, 7.0)",
        "INSERT INTO customer VALUES (4, 'dave', 'std')",
    ]:
        db.execute_one(batch)
        assert _bag(db.execute_one("SELECT * FROM vip").rows) == _bag(
            db.execute_one(JOIN_SQL).rows
        )
    assert db.executor._mv_fallback_count == base_fallback  # 纯增量路径


def test_bag_multiplicity_exact(tmp_path):
    db = _db(tmp_path)
    db.execute_one(f"CREATE MATERIALIZED VIEW vip AS {JOIN_SQL}")
    # alice 名下两笔同额订单：输出元组 ('alice', 7.0) 必须出现两次
    db.execute_one("INSERT INTO orders VALUES (14, 1, 7.0), (15, 1, 7.0)")
    rows = db.execute_one("SELECT * FROM vip").rows
    assert _bag(rows)[("alice", 7.0)] == 2
    assert _bag(rows) == _bag(db.execute_one(JOIN_SQL).rows)


def test_update_delete_routes_fallback_and_stays_correct(tmp_path):
    db = _db(tmp_path)
    db.execute_one(f"CREATE MATERIALIZED VIEW vip AS {JOIN_SQL}")
    db.execute_one("UPDATE customer SET name = 'ALICE' WHERE cid = 1")
    assert db.executor._mv_fallback_count >= 1
    assert _bag(db.execute_one("SELECT * FROM vip").rows) == _bag(
        db.execute_one(JOIN_SQL).rows
    )
    db.execute_one("DELETE FROM orders WHERE oid = 10")
    assert _bag(db.execute_one("SELECT * FROM vip").rows) == _bag(
        db.execute_one(JOIN_SQL).rows
    )


def test_self_join_routes_fallback_nc3(tmp_path):
    db = _db(tmp_path)
    r = db.execute_one(
        "CREATE MATERIALIZED VIEW pairs AS SELECT a.cid AS x, b.cid AS y "
        "FROM customer a JOIN customer b ON a.cid < b.cid"
    )
    assert "回退全量重算：自连接" in r.notice
    base = db.executor._mv_fallback_count
    db.execute_one("INSERT INTO customer VALUES (3, 'carol', 'vip')")
    assert db.executor._mv_fallback_count == base + 1  # 路由确实走了回退
    assert _bag(db.execute_one("SELECT * FROM pairs").rows) == _bag(
        db.execute_one(
            "SELECT a.cid, b.cid FROM customer a JOIN customer b ON a.cid < b.cid"
        ).rows
    )


def test_aggregate_and_distinct_route_fallback(tmp_path):
    db = _db(tmp_path)
    r1 = db.execute_one(
        "CREATE MATERIALIZED VIEW by_type AS SELECT type, COUNT(*) AS n "
        "FROM customer GROUP BY type"
    )
    assert "聚合" in r1.notice
    r2 = db.execute_one("CREATE MATERIALIZED VIEW names AS SELECT DISTINCT name FROM customer")
    assert "DISTINCT" in r2.notice
    db.execute_one("INSERT INTO customer VALUES (5, 'erin', 'vip')")
    assert _bag(db.execute_one("SELECT * FROM by_type").rows) == _bag(
        db.execute_one("SELECT type, COUNT(*) FROM customer GROUP BY type").rows
    )
    assert _bag(db.execute_one("SELECT * FROM names").rows) == _bag(
        db.execute_one("SELECT DISTINCT name FROM customer").rows
    )


def test_readonly_guards(tmp_path):
    db = _db(tmp_path)
    db.execute_one(f"CREATE MATERIALIZED VIEW vip AS {JOIN_SQL}")
    with pytest.raises(NotSupportedError):
        db.execute_one("INSERT INTO vip VALUES ('x', 1.0)")
    with pytest.raises(NotSupportedError):
        db.execute_one("UPDATE vip SET total = 0")
    with pytest.raises(NotSupportedError):
        db.execute_one("DELETE FROM vip")
    with pytest.raises(NotSupportedError):
        db.execute_one("DROP TABLE vip")
    db.execute_one("DROP MATERIALIZED VIEW vip")
    assert not db.executor._catalog.has_table("vip")
    assert not db.executor._mviews


def test_name_conflict_with_existing_table(tmp_path):
    db = _db(tmp_path)
    with pytest.raises(TableAlreadyExistsError):
        db.execute_one("CREATE MATERIALIZED VIEW customer AS SELECT oid FROM orders")


def test_nc1_skipped_delta_detected_then_heals(tmp_path):
    db = _db(tmp_path)
    db.execute_one(f"CREATE MATERIALIZED VIEW vip AS {JOIN_SQL}")
    executor = db.executor
    original = executor._mv_apply_delta
    executor._mv_apply_delta = lambda txn, name, mv, base, rows: None  # 吞掉增量
    try:
        db.execute_one("INSERT INTO orders VALUES (16, 1, 6.0)")
        assert _bag(db.execute_one("SELECT * FROM vip").rows) != _bag(
            db.execute_one(JOIN_SQL).rows
        )  # 比对必须咬合：吞增量立刻被检出
    finally:
        executor._mv_apply_delta = original
    db.execute_one("INSERT INTO orders VALUES (17, 1, 5.0)")
    bags = _bag(db.execute_one("SELECT * FROM vip").rows)
    truth = _bag(db.execute_one(JOIN_SQL).rows)
    # 被吞掉的 delta 是永久空洞（6.0 缺失），但维护已恢复（5.0 落地）
    assert bags != truth
    assert bags[("alice", 5.0)] == 1 and ("alice", 6.0) not in bags


def test_nc2_sign_flipped_delta_detected(tmp_path):
    db = _db(tmp_path)
    db.execute_one(f"CREATE MATERIALIZED VIEW vip AS {JOIN_SQL}")
    executor = db.executor
    cols = [c.name for c in executor._catalog.get_table("vip").columns]
    original_append = executor._mv_append_rows

    def delete_append(txn, name, rows):
        # 负向对照：把增量按 DELETE 而不是 INSERT 应用
        executor._mv_internal_write = True
        try:
            for row in rows:
                pred = " AND ".join(
                    f"{c} = {Literal(v).render()}" for c, v in zip(cols, row)
                )
                for parsed in parse_sql(f"DELETE FROM {name} WHERE {pred}"):
                    executor.run(parsed, txn)
        finally:
            executor._mv_internal_write = False

    executor._mv_append_rows = delete_append
    try:
        db.execute_one("INSERT INTO orders VALUES (18, 1, 3.0)")
        assert _bag(db.execute_one("SELECT * FROM vip").rows) != _bag(
            db.execute_one(JOIN_SQL).rows
        )  # 3.0 应插入却被删除（无行可删）→ MV 少一行，比对检出
    finally:
        executor._mv_append_rows = original_append


def test_two_mviews_on_same_base_both_maintained(tmp_path):
    db = _db(tmp_path)
    db.execute_one("CREATE MATERIALIZED VIEW names AS SELECT name FROM customer")
    db.execute_one(
        "CREATE MATERIALIZED VIEW totals AS SELECT oid, total FROM orders WHERE total > 5"
    )
    db.execute_one("INSERT INTO customer VALUES (6, 'frank', 'vip')")
    db.execute_one("INSERT INTO orders VALUES (19, 1, 99.0), (20, 2, 1.0)")
    assert _bag(db.execute_one("SELECT * FROM names").rows) == _bag(
        db.execute_one("SELECT name FROM customer").rows
    )
    assert _bag(db.execute_one("SELECT * FROM totals").rows) == _bag(
        db.execute_one("SELECT oid, total FROM orders WHERE total > 5").rows
    )
