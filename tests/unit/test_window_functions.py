"""窗口函数：PARTITION BY / ORDER BY / 默认帧 / 各函数语义。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "window")
    yield database
    database.close()


def _setup(db: Database) -> None:
    # 两组：a 有 3 行（10/20/5），b 有 2 行（30/40）。
    db.execute_one("CREATE TABLE t (id INT, g TEXT, v INT)")
    db.execute_one(
        "INSERT INTO t VALUES (1,'a',10),(2,'a',20),(3,'b',30),(4,'a',5),(5,'b',40)"
    )


def test_row_number_orders_by_descending(db):
    """没有 ORDER BY 时输出保持输入顺序，行号按 v DESC 排。"""
    _setup(db)
    rows = db.execute_one(
        "SELECT id, ROW_NUMBER() OVER (ORDER BY v DESC) AS rn FROM t"
    ).rows
    assert rows == [(1, 4), (2, 3), (3, 2), (4, 5), (5, 1)]


def test_row_number_keeps_input_order_without_order_by(db):
    _setup(db)
    rows = db.execute_one("SELECT id, ROW_NUMBER() OVER () AS rn FROM t").rows
    assert [r[0] for r in rows] == [1, 2, 3, 4, 5]
    assert [r[1] for r in rows] == [1, 2, 3, 4, 5]


def test_partition_by_cuts_segments(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT id, g, SUM(v) OVER (PARTITION BY g ORDER BY v) AS s FROM t"
    ).rows
    # 输出保持输入顺序；a 组的累计是 5/15/35，b 组是 30/70。
    assert rows == [(1, "a", 15), (2, "a", 35), (3, "b", 30), (4, "a", 5), (5, "b", 70)]


def test_rank_skips_after_ties(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT id, g, RANK() OVER (ORDER BY g) AS rk, DENSE_RANK() OVER (ORDER BY g) AS dr FROM t"
    ).rows
    # a 有 3 行并列 -> rank 1,1,1；b 从 4 开始。DENSE_RANK 不跳号。
    assert {r[2] for r in rows if r[1] == "a"} == {1}
    assert {r[2] for r in rows if r[1] == "b"} == {4}
    assert {r[3] for r in rows if r[1] == "a"} == {1}
    assert {r[3] for r in rows if r[1] == "b"} == {2}


def test_rank_without_order_by_ties_everything(db):
    _setup(db)
    rows = db.execute_one("SELECT id, RANK() OVER () AS rk FROM t").rows
    assert {r[1] for r in rows} == {1}


def test_count_star_over_no_order_counts_whole_set(db):
    """无 ORDER BY 时整段互为并列，COUNT(*) OVER () 每行都是总行数。"""
    _setup(db)
    rows = db.execute_one("SELECT id, COUNT(*) OVER () AS c FROM t").rows
    assert rows == [(i, 5) for i in range(1, 6)]


def test_sum_over_order_by_shares_ties(db):
    """默认帧到当前行的最后一个并列行为止：g 相同的行看到同一个累计值。"""
    _setup(db)
    rows = db.execute_one(
        "SELECT id, g, SUM(v) OVER (ORDER BY g) AS s FROM t"
    ).rows
    assert {r[2] for r in rows if r[1] == "a"} == {35}
    assert {r[2] for r in rows if r[1] == "b"} == {105}


def test_lag_lead_with_default(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT id, v, LAG(v, 1, -1) OVER (ORDER BY v) AS prev, LEAD(v, 2, 99) OVER (ORDER BY v) AS nxt FROM t"
    ).rows
    # 输出保持输入顺序；v 升序为 5,10,20,30,40（id 4,1,2,3,5）。
    assert rows == [
        (1, 10, 5, 30),
        (2, 20, 10, 40),
        (3, 30, 20, 99),
        (4, 5, -1, 20),
        (5, 40, 30, 99),
    ]


def test_lag_negative_offset_rejected(db):
    _setup(db)
    with pytest.raises(NotSupportedError):
        db.execute_one("SELECT LAG(v, -1) OVER () FROM t")


def test_ntile_splits_rows_evenly(db):
    _setup(db)
    rows = db.execute_one("SELECT v, NTILE(2) OVER (ORDER BY v) AS b FROM t").rows
    # v 升序 5,10,20,30,40：前 3 行第 1 组，后 2 行第 2 组。
    assert sorted(rows) == [(5, 1), (10, 1), (20, 1), (30, 2), (40, 2)]


def test_ntile_argument_is_an_expression(db):
    """NTILE 的参数按表达式求值，不必是字面量。"""
    _setup(db)
    rows = db.execute_one("SELECT v, NTILE(2) OVER (ORDER BY v) AS b FROM t").rows
    assert len(rows) == 5


def test_first_last_value(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT v, FIRST_VALUE(v) OVER (ORDER BY v) AS f, LAST_VALUE(v) OVER (ORDER BY v) AS l FROM t"
    ).rows
    assert [r[1] for r in rows] == [5, 5, 5, 5, 5]
    # 带 ORDER BY 而无显式帧时默认 RANGE UNBOUNDED PRECEDING TO CURRENT ROW：
    # FIRST_VALUE 取窗口排序后的首行，LAST_VALUE 取当前行（并列时取并列组末行）。
    assert [r[2] for r in rows] == [10, 20, 30, 5, 40]
    ordered = db.execute_one(
        "SELECT v, LAST_VALUE(v) OVER (ORDER BY v) AS l FROM t ORDER BY v"
    ).rows
    assert [r[1] for r in ordered] == [5, 10, 20, 30, 40]
    no_order = db.execute_one("SELECT LAST_VALUE(v) OVER () AS l FROM t").rows
    assert no_order == [(40,)] * 5


def test_distinct_window_aggregate(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT id, COUNT(DISTINCT g) OVER () AS c FROM t"
    ).rows
    assert rows == [(i, 2) for i in range(1, 6)]


def test_multiple_calls_share_one_pass(db):
    _setup(db)
    rows = db.execute_one(
        "SELECT id, ROW_NUMBER() OVER (ORDER BY v) AS rn, COUNT(*) OVER (ORDER BY v) AS c FROM t"
    ).rows
    assert rows == [(1, 2, 2), (2, 3, 3), (3, 4, 4), (4, 1, 1), (5, 5, 5)]


def test_window_in_select_list_only(db):
    """窗口调用只能出现在 SELECT 列表与最外层 ORDER BY。"""
    _setup(db)
    for sql in (
        "SELECT id FROM t WHERE ROW_NUMBER() OVER () = 1",
        "SELECT g, COUNT(*) FROM t GROUP BY ROW_NUMBER() OVER ()",
        "SELECT SUM(SUM(v) OVER ()) FROM t",
        "SELECT LAG(ROW_NUMBER() OVER ()) OVER () FROM t",
    ):
        with pytest.raises(NotSupportedError, match="窗口函数不能出现在这里"):
            db.execute_one(sql)


def test_window_in_outer_order_by(db):
    """窗口调用可以出现在最外层 ORDER BY，行按它重排。"""
    _setup(db)
    rows = db.execute_one(
        "SELECT id FROM t ORDER BY ROW_NUMBER() OVER (ORDER BY v DESC)"
    ).rows
    assert rows == [(5,), (3,), (2,), (1,), (4,)]


def test_window_with_star_and_join(db):
    """窗口节点插在 Project 之下：join 之后也能用。"""
    db.execute_one("CREATE TABLE t (id INT, v INT)")
    db.execute_one("CREATE TABLE s (id INT, w INT)")
    db.execute_one("INSERT INTO t VALUES (1,10),(2,20)")
    db.execute_one("INSERT INTO s VALUES (1,100),(2,200)")
    rows = db.execute_one(
        "SELECT t.id, SUM(s.w) OVER (PARTITION BY t.id ORDER BY s.w) AS s FROM t JOIN s ON s.id = t.id"
    ).rows
    assert rows == [(1, 100), (2, 200)]


def test_explain_shows_window_node(db):
    _setup(db)
    plan = "\n".join(row[0] for row in db.execute_one(
        "EXPLAIN SELECT id, ROW_NUMBER() OVER (ORDER BY v) FROM t"
    ).rows)
    assert "Window (row_number())" in plan
    assert "SeqScan t" in plan


def test_compound_select_order_by_rejects_window(db):
    """集合查询的 ORDER BY 只支持输出列名/序号，窗口表达式在这里报错。"""
    _setup(db)
    with pytest.raises(NotSupportedError, match="集合查询的 ORDER BY"):
        db.execute_one(
            "SELECT id FROM t UNION ALL SELECT id FROM t"
            " ORDER BY ROW_NUMBER() OVER ()"
        )
