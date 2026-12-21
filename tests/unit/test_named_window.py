"""SQL WINDOW 命名子句：命名定义、OVER w 引用、窗口继承与错误路径。

核心不变量：命名窗口写法与其等价的内联写法必须产生完全相同的结果——
因为绑定阶段把命名引用展开成完整 spec，两者最终落到同一个窗口 pass。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import NotSupportedError


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "named_window")
    yield database
    database.close()


def _setup(db: Database) -> None:
    # 两组：a 有 3 行（10/20/5），b 有 2 行（30/40）。
    db.execute_one("CREATE TABLE t (id INT, g TEXT, v INT)")
    db.execute_one(
        "INSERT INTO t VALUES (1,'a',10),(2,'a',20),(3,'b',30),(4,'a',5),(5,'b',40)"
    )


def _rows(db: Database, sql: str):
    return [tuple(r) for r in db.execute_one(sql).rows]


# -- 正向：命名写法 == 等价内联写法 --------------------------------------

def test_over_named_window_matches_inline(db):
    _setup(db)
    named = _rows(
        db,
        "SELECT id, ROW_NUMBER() OVER w AS rn "
        "FROM t WINDOW w AS (PARTITION BY g ORDER BY v)",
    )
    inline = _rows(
        db,
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn FROM t",
    )
    assert named == inline


def test_over_parenthesized_ref_matches_inline(db):
    """OVER (w ...) 以 w 为基础覆盖/追加子句。"""
    _setup(db)
    inherited = _rows(
        db,
        "SELECT id, ROW_NUMBER() OVER (w ORDER BY v) AS rn "
        "FROM t WINDOW w AS (PARTITION BY g)",
    )
    inline = _rows(
        db,
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn FROM t",
    )
    assert inherited == inline


def test_local_order_by_overrides_base(db):
    """本层 ORDER BY 覆盖基础窗口的 ORDER BY，而不是追加。"""
    _setup(db)
    overridden = _rows(
        db,
        "SELECT id, ROW_NUMBER() OVER (w ORDER BY v DESC) AS rn "
        "FROM t WINDOW w AS (PARTITION BY g ORDER BY v ASC)",
    )
    inline = _rows(
        db,
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC) AS rn FROM t",
    )
    assert overridden == inline


def test_window_chain(db):
    """命名窗口可以继承另一个命名窗口（w2 AS (w ORDER BY ...)）。"""
    _setup(db)
    chained = _rows(
        db,
        "SELECT id, ROW_NUMBER() OVER w2 AS rn "
        "FROM t WINDOW w AS (PARTITION BY g), w2 AS (w ORDER BY v)",
    )
    inline = _rows(
        db,
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn FROM t",
    )
    assert chained == inline


def test_multiple_named_windows_different_partitions(db):
    """多个命名窗口用于不同函数，各自独立。"""
    _setup(db)
    rows = _rows(
        db,
        "SELECT id, "
        "ROW_NUMBER() OVER by_g AS rn_g, "
        "ROW_NUMBER() OVER by_g_desc AS rn_d "
        "FROM t "
        "WINDOW by_g AS (PARTITION BY g ORDER BY v), "
        "       by_g_desc AS (PARTITION BY g ORDER BY v DESC)",
    )
    # a 组按 v 升序: id4=1,id1=2,id2=3；降序: id2=1,id1=2,id4=3
    # b 组按 v 升序: id3=1,id5=2；降序: id5=1,id3=2
    assert rows == [
        (1, 2, 2),
        (2, 3, 1),
        (3, 1, 2),
        (4, 1, 3),
        (5, 2, 1),
    ]


def test_named_window_with_aggregate_function(db):
    """命名窗口同样适用于窗口聚合（SUM）。"""
    _setup(db)
    named = _rows(
        db,
        "SELECT id, SUM(v) OVER w AS s "
        "FROM t WINDOW w AS (PARTITION BY g ORDER BY v)",
    )
    inline = _rows(
        db,
        "SELECT id, SUM(v) OVER (PARTITION BY g ORDER BY v) AS s FROM t",
    )
    assert named == inline
    # a 组累计: 5,15,35; b 组: 30,70
    assert named == [(1, 15), (2, 35), (3, 30), (4, 5), (5, 70)]


def test_named_window_shares_pass_with_inline(db):
    """同一 SELECT 里 OVER w 与等价内联应合并到同一趟（结果一致即证明）。"""
    _setup(db)
    rows = _rows(
        db,
        "SELECT id, "
        "ROW_NUMBER() OVER w AS rn1, "
        "ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn2 "
        "FROM t WINDOW w AS (PARTITION BY g ORDER BY v)",
    )
    assert all(r[1] == r[2] for r in rows)


# -- 错误路径 ------------------------------------------------------------

def test_undefined_named_window_rejected(db):
    _setup(db)
    with pytest.raises(NotSupportedError, match="未定义的命名窗口"):
        db.execute_one("SELECT ROW_NUMBER() OVER nope FROM t")


def test_cyclic_named_window_rejected(db):
    _setup(db)
    with pytest.raises(NotSupportedError, match="循环引用"):
        db.execute_one("SELECT ROW_NUMBER() OVER w FROM t WINDOW w AS (w)")


def test_duplicate_named_window_rejected(db):
    _setup(db)
    with pytest.raises(NotSupportedError, match="重复"):
        db.execute_one(
            "SELECT ROW_NUMBER() OVER w FROM t "
            "WINDOW w AS (PARTITION BY g), w AS (PARTITION BY v)"
        )


def test_indirect_cycle_rejected(db):
    _setup(db)
    with pytest.raises(NotSupportedError, match="循环引用"):
        db.execute_one(
            "SELECT ROW_NUMBER() OVER w1 FROM t "
            "WINDOW w1 AS (w2), w2 AS (w1)"
        )


# -- 作用域隔离 ----------------------------------------------------------

def test_named_window_scope_is_per_select(db):
    """子查询里的 WINDOW w 不应污染外层同名引用。"""
    _setup(db)
    # 外层用 OVER w，内层子查询也定义了 w；两者应各自解析自己的定义。
    rows = _rows(
        db,
        "SELECT id, ROW_NUMBER() OVER w AS rn FROM t "
        "WHERE id IN (SELECT id FROM t WINDOW w AS (PARTITION BY g)) "
        "WINDOW w AS (ORDER BY v)",
    )
    # 外层 w = ORDER BY v 全局：id4=1,id1=2,id2=3,id3=4,id5=5
    assert [r[1] for r in rows] == [2, 3, 4, 1, 5]
