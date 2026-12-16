"""LIMIT/OFFSET 下推到 SORT 的 top-N 优化：正确性 + 计划标记 + 边界。

核心不变式：堆选择路径 nsmallest(top_n) 必须与原来的全量稳定排序后
切片完全一致——包括多列、升降序、NULLS FIRST/LAST、OFFSET。
"""
import pytest


@pytest.fixture
def db(tmp_path):
    from lumendb.engine.database import Database

    database = Database(str(tmp_path))
    database.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT, s TEXT)")
    # 构造含重复键、NULL、多列的样本
    for i in range(1, 21):
        v = None if i % 4 == 0 else (i * 7) % 11
        s = None if i % 5 == 0 else chr(ord("a") + (i % 6))
        vlit = "NULL" if v is None else str(v)
        slit = "NULL" if s is None else "'" + s + "'"
        database.execute_one(f"INSERT INTO t VALUES ({i}, {vlit}, {slit})")
    yield database
    database.close()


def rows_of(db, sql):
    return [tuple(r) for r in db.execute_one(sql).rows]


def plan_of(db, sql):
    return [str(r[0]) for r in db.execute_one("EXPLAIN " + sql).rows]


# --- 计划标记：下推发生 ------------------------------------------------

def test_plan_marks_top_n_when_limit_directly_follows_sort(db):
    plan = plan_of(db, "SELECT id, v FROM t ORDER BY v LIMIT 5")
    sort_lines = [line for line in plan if "Sort" in line]
    assert len(sort_lines) == 1
    assert "top=5" in sort_lines[0]


def test_plan_folds_offset_into_top_n(db):
    plan = plan_of(db, "SELECT id, v FROM t ORDER BY v LIMIT 5 OFFSET 3")
    sort_lines = [line for line in plan if "Sort" in line]
    assert "top=8" in sort_lines[0]  # offset + limit


def test_no_top_mark_without_limit(db):
    plan = plan_of(db, "SELECT id, v FROM t ORDER BY v")
    assert not any("top=" in line for line in plan)


def test_no_top_mark_without_order_by(db):
    plan = plan_of(db, "SELECT id, v FROM t LIMIT 5")
    assert not any("top=" in line for line in plan)


def test_no_top_mark_with_only_offset(db):
    plan = plan_of(db, "SELECT id, v FROM t ORDER BY v OFFSET 3")
    assert not any("top=" in line for line in plan)


def test_no_top_mark_with_fetch_with_ties(db):
    plan = plan_of(
        db, "SELECT id, v FROM t ORDER BY v FETCH FIRST 2 ROWS WITH TIES"
    )
    assert not any("top=" in line for line in plan)


# --- 结果正确性：下推路径 == 全排序切片 --------------------------------

@pytest.mark.parametrize(
    "sql,base",
    [
        ("SELECT id, v FROM t ORDER BY v LIMIT 5", "SELECT id, v FROM t ORDER BY v"),
        ("SELECT id, v FROM t ORDER BY v DESC LIMIT 5", "SELECT id, v FROM t ORDER BY v DESC"),
        ("SELECT id, v FROM t ORDER BY v NULLS FIRST LIMIT 6", "SELECT id, v FROM t ORDER BY v NULLS FIRST"),
        (
            "SELECT id, v FROM t ORDER BY v DESC NULLS LAST LIMIT 6",
            "SELECT id, v FROM t ORDER BY v DESC NULLS LAST",
        ),
        (
            "SELECT id, v, s FROM t ORDER BY v, s DESC LIMIT 8",
            "SELECT id, v, s FROM t ORDER BY v, s DESC",
        ),
        ("SELECT id, v FROM t ORDER BY v LIMIT 5 OFFSET 3", "SELECT id, v FROM t ORDER BY v"),
        ("SELECT id FROM t ORDER BY id LIMIT 4", "SELECT id FROM t ORDER BY id"),
    ],
)
def test_top_n_result_matches_full_sort(db, sql, base):
    got = rows_of(db, sql)
    full = rows_of(db, base)
    # 取 sql 里的 LIMIT / OFFSET
    import re

    off = re.search(r"OFFSET\s+(\d+)", sql)
    lim = re.search(r"LIMIT\s+(\d+)", sql)
    offset = int(off.group(1)) if off else 0
    limit = int(lim.group(1)) if lim else len(full)
    assert got == full[offset : offset + limit]


def test_fetch_with_ties_keeps_peer_rows_not_pushed_down(db):
    # 并列行必须全部保留；下推会截断，所以这里是反例护栏
    rows = rows_of(
        db, "SELECT id FROM t ORDER BY v FETCH FIRST 2 ROWS WITH TIES"
    )
    # 全排序里第 2 行的 v 值，其后所有同 v 行都要在结果里
    full = rows_of(db, "SELECT id, v FROM t ORDER BY v")
    boundary = full[1][1]
    expected = [rid for rid, v in full[:2]] + [
        rid for rid, v in full[2:] if v == boundary
    ]
    assert rows == [(rid,) for rid in expected]


# --- 稳定性 / 边界 ------------------------------------------------------

def test_top_n_stable_for_equal_keys(db):
    # 同键行的相对顺序必须与全排序一致（稳定排序语义）
    sql = "SELECT id, v FROM t ORDER BY v LIMIT 10"
    got = rows_of(db, sql)
    full = rows_of(db, "SELECT id, v FROM t ORDER BY v")
    assert got == full[:10]


def test_top_n_larger_than_row_count(db):
    # top_n >= 行数时退化成全排序，结果一致
    assert rows_of(db, "SELECT id FROM t ORDER BY id LIMIT 100") == rows_of(
        db, "SELECT id FROM t ORDER BY id"
    )


def test_top_n_limit_zero(db):
    assert rows_of(db, "SELECT id FROM t ORDER BY v LIMIT 0") == []
