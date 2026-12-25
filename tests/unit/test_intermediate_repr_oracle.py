"""中间结果等价表示 oracle：VIEW / CTE / 派生表三路差分。

文献依据：
- *Detecting DBMS Bugs by Constructing Equivalent Representations of
  Intermediate Query Results* (arXiv:2608.30385, 2026-08-31)：对同一中间
  查询 I 与同一引用查询 Q(x)，用 VIEW、CTE、临时表构造等价变体，三者必须
  产生相同的行集、行序与错误类型。本库无 TEMP TABLE，以 FROM 派生表替代。
- OraclePlate (doi:10.1145/3856360) 级联重写组合视角。

本 oracle 用 12 个中间查询 × 8 个引用查询共 96 组三路差分，并附负向对照
证明判据非空。首轮运行即抓到 CTE 含窗口函数时 Window.specs 与 binder
状态共享 list、被外层 bind_select 的 reset_aggregates() 清空的真实缺陷，
已修复并固化在 test_cte_window_specs_not_cleared_by_outer_bind。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database

INTERMEDIATES: list[tuple[str, str]] = [
    ("agg", "SELECT grp, COUNT(*) AS n, SUM(v) AS s FROM t GROUP BY grp"),
    ("distinct", "SELECT DISTINCT grp, v FROM t"),
    ("window", "SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) AS rn FROM t"),
    ("union", "SELECT id, v FROM t WHERE v > 0 UNION SELECT id, v FROM t WHERE grp = 'b'"),
    ("nulls", "SELECT id, grp, v FROM t WHERE v IS NOT NULL"),
    ("join", "SELECT t.id, t.grp, t.v, u.label FROM t JOIN u ON t.grp = u.grp"),
    ("having", "SELECT grp, COUNT(*) AS n FROM t GROUP BY grp HAVING COUNT(*) > 1"),
    ("limit", "SELECT id, grp, v FROM t ORDER BY id LIMIT 5"),
    ("order", "SELECT id, grp, v FROM t ORDER BY v DESC, id"),
    ("case", "SELECT id, CASE WHEN v IS NULL THEN -1 ELSE v END AS v2 FROM t"),
    ("coalesce", "SELECT id, COALESCE(v, 0) AS v0 FROM t"),
    ("subq", "SELECT id, grp, v FROM t WHERE id IN (SELECT id FROM u WHERE label = 'x')"),
]

# 引用查询与三路表示同义；若某个 I 缺少引用列，三路应同样报错。
REFERENCES: list[tuple[str, str]] = [
    ("filter", "SELECT * FROM {src} WHERE v > 2 ORDER BY id"),
    ("join", "SELECT s.id, s.grp, u.label FROM {src} AS s JOIN u ON s.grp = u.grp ORDER BY s.id"),
    ("agg", "SELECT grp, COUNT(*) AS c FROM {src} GROUP BY grp ORDER BY grp"),
    ("window", "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM {src} ORDER BY id"),
    ("order", "SELECT * FROM {src} ORDER BY id, grp"),
    ("distinct", "SELECT DISTINCT grp FROM {src} ORDER BY grp"),
    ("in_sub", "SELECT id FROM t WHERE id IN (SELECT id FROM {src}) ORDER BY id"),
    ("union", "SELECT id FROM {src} UNION SELECT id FROM u ORDER BY id"),
]


def _run(db: Database, sql: str):
    try:
        res = db.execute_one(sql)
        return ("ok", tuple(res.rows))
    except Exception as exc:
        return ("err", type(exc).__name__)


def _setup(tmp_path) -> Database:
    db = Database(tmp_path / "db")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, grp TEXT, v INT)")
    db.execute_one("CREATE TABLE u (id INT PRIMARY KEY, grp TEXT, label TEXT)")
    for row in [
        (1, "a", 10), (2, "a", 2), (3, "b", None), (4, "b", 7),
        (5, "c", 2), (6, "c", 10), (7, "a", None),
    ]:
        v = "NULL" if row[2] is None else str(row[2])
        db.execute_one(f"INSERT INTO t VALUES ({row[0]}, '{row[1]}', {v})")
    for row in [(1, "a", "x"), (2, "b", "y"), (3, "c", "x")]:
        db.execute_one(f"INSERT INTO u VALUES ({row[0]}, '{row[1]}', '{row[2]}')")
    return db


def test_view_cte_derived_table_equivalence(tmp_path):
    db = _setup(tmp_path)
    try:
        checked = 0
        for i_name, i_sql in INTERMEDIATES:
            view_name = f"iv_{i_name}"
            db.execute_one(f"CREATE VIEW {view_name} AS {i_sql}")
            for r_name, q_tmpl in REFERENCES:
                q_view = q_tmpl.format(src=view_name)
                q_cte = f"WITH {view_name} AS ({i_sql}) " + q_tmpl.format(src=view_name)
                q_derived = q_tmpl.format(src=f"({i_sql}) AS {view_name}")
                a, b, c = _run(db, q_view), _run(db, q_cte), _run(db, q_derived)
                assert a == b == c, (
                    f"{i_name}/{r_name} 三路表示不一致：\n"
                    f"VIEW: {a}\nCTE: {b}\nDERIVED: {c}"
                )
                checked += 1
            db.execute_one(f"DROP VIEW {view_name}")
        assert checked == len(INTERMEDIATES) * len(REFERENCES)

        # 负向对照 1：过期 VIEW 与 CTE 必须出现差异（证明差分不是同义反复）
        db.execute_one("CREATE VIEW stale AS SELECT id, v FROM t WHERE v > 5")
        q = "SELECT * FROM {src} ORDER BY id"
        a = _run(db, q.format(src="stale"))
        b = _run(db, "WITH stale AS (SELECT id, v FROM t) " + q.format(src="stale"))
        assert a[0] == b[0] == "ok" and a != b

        # 负向对照 2：CTE 显式列名清单重命名列，新名可见、旧名不可见
        ok = _run(db, "WITH c(wrong) AS (SELECT id FROM t) SELECT wrong FROM c ORDER BY wrong")
        bad = _run(db, "WITH c(wrong) AS (SELECT id FROM t) SELECT id FROM c")
        assert ok[0] == "ok" and bad[0] == "err"
    finally:
        db.close()


def test_cte_window_specs_not_cleared_by_outer_bind(tmp_path):
    """回归：CTE 里的窗口函数不得被外层 bind_select 的 reset_aggregates 清空。

    _build_window_node 曾把 binder 的 _window_passes 列表直接交给 Window.specs；
    外层查询绑定时 reset_aggregates() 原地 clear 该列表，使 CTE 的 Window 节点
    不再追加窗口列，而引用 rn 的 Project 仍按下标 3 取值，抛 IndexError。
    """
    db = _setup(tmp_path)
    try:
        sql = (
            "WITH iv AS (SELECT id, grp, "
            "ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) AS rn FROM t) "
            "SELECT s.id, s.grp, u.label FROM iv AS s "
            "JOIN u ON s.grp = u.grp ORDER BY s.id"
        )
        expected = db.execute_one(
            "SELECT t.id, t.grp, u.label FROM t JOIN u ON t.grp = u.grp ORDER BY t.id"
        ).rows
        assert tuple(db.execute_one(sql).rows) == tuple(expected)
    finally:
        db.close()
