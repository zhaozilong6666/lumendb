"""内连接优化集合论差分 oracle（ICDE 2026 / TQS 2026 创新映射）。

单一基表 ``t`` 的 join-key 谓词 R 把内连接结果集精确切成互补两块：
``R IS TRUE`` 与 ``R IS NOT TRUE``（显式三值逻辑，NULL 归入后者）。
任何把内连接改成按索引/哈希/重排计划执行的优化，都必须保持：

1. 多重集可加性：``bag(Q) == bag(Q ∧ R) + bag(Q ∧ ¬R)``；
2. 分区不交：两块没有相同行；
3. 左深连接顺序排列等价：合法重排下三表内连接结果一致；
4. 分区谓词必须实际改变计划（EXPLAIN 差异），确保优化器参与而非恒真检查。

含 NULL、重复键、孤儿外键、OR/EXISTS/LEFT JOIN+IS NOT NULL、GROUP BY、
DISTINCT 等形状。负向对照证明差分不是恒真。
"""

from __future__ import annotations

import itertools
import tempfile
from collections import Counter
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.errors import LumenError

T_ROWS = [
    (1, 1, 2, "abc1"), (2, 3, 2, "abc1"), (3, 3, None, "abc2"),
    (4, 3, 3, "ABCD"), (5, 5, 1, "abd"), (6, 8, 5, None),
    (7, None, 3, "abc9"), (8, 2, 1, "bcd"), (9, 4, 2, "ab"),
    (10, 7, 3, "abc1"), (11, 1, None, None), (12, 9, 2, "xyz"),
]
U_ROWS = [
    (1, 1, 1, "x"), (2, 1, 2, "y"), (3, 2, 1, None),
    (4, 3, 2, "z"), (5, 4, 3, "x"), (6, 5, 1, "y"),
    (7, 5, 2, "z"), (8, 8, 1, "x"), (9, 20, 9, "orphan"),
    (10, None, 1, "null_fk"), (11, 7, 3, "y"),
]
V_ROWS = [(1, 1, "one"), (2, 2, "two"), (3, 3, "three"), (4, None, "none")]

BASE_QUERIES = [
    ("两表内连接",
     "SELECT t.id, u.id FROM t JOIN u ON t.k = u.t_k ORDER BY t.id, u.id"),
    ("三表链内连接",
     "SELECT t.id, u.id, v.id FROM t JOIN u ON t.k = u.t_k "
     "JOIN v ON u.k = v.k ORDER BY t.id, u.id, v.id"),
    ("内连接后 GROUP BY",
     "SELECT t.k, COUNT(*), SUM(u.k) FROM t JOIN u ON t.k = u.t_k "
     "GROUP BY t.k ORDER BY t.k"),
    ("内连接后 DISTINCT",
     "SELECT DISTINCT t.k FROM t JOIN u ON t.k = u.t_k ORDER BY t.k"),
    ("LEFT JOIN 保留 NULL 键",
     "SELECT t.id, u.id FROM t LEFT JOIN u ON t.k = u.t_k ORDER BY t.id, u.id"),
    ("LEFT JOIN 加 IS NOT NULL 过滤",
     "SELECT t.id, u.id FROM t LEFT JOIN u ON t.k = u.t_k "
     "WHERE u.id IS NOT NULL ORDER BY t.id, u.id"),
    ("OR 混合谓词",
     "SELECT t.id, u.id FROM t JOIN u ON t.k = u.t_k "
     "WHERE t.b > 1 OR u.k IS NULL ORDER BY t.id, u.id"),
    ("EXISTS 子查询",
     "SELECT t.id, u.id FROM t JOIN u ON t.k = u.t_k "
     "WHERE EXISTS (SELECT 1 FROM v WHERE v.k = u.k) ORDER BY t.id, u.id"),
]

PARTITIONS = [
    ("<=3", "t.k <= 3"),
    ("<5", "t.k < 5"),
    ("IN(1,3,5,8)", "t.k IN (1, 3, 5, 8)"),
]


@pytest.fixture
def join_db():
    db = Database(Path(tempfile.mkdtemp()) / "setjoin")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, k INT, b INT, s TEXT)")
    db.execute_one("CREATE TABLE u (id INT PRIMARY KEY, t_k INT, k INT, s TEXT)")
    db.execute_one("CREATE TABLE v (id INT PRIMARY KEY, k INT, label TEXT)")
    for table, rows in (("t", T_ROWS), ("u", U_ROWS), ("v", V_ROWS)):
        for row in rows:
            vals = ", ".join(
                "NULL" if x is None else (f"'{x}'" if isinstance(x, str) else str(x))
                for x in row
            )
            db.execute_one(f"INSERT INTO {table} VALUES ({vals})")
    db.execute_one("CREATE INDEX ix_t_k ON t (k)")
    db.execute_one("CREATE INDEX ix_u_tk ON u (t_k)")
    db.execute_one("CREATE INDEX ix_v_k ON v (k)")
    db.execute_one("ANALYZE t")
    db.execute_one("ANALYZE u")
    db.execute_one("ANALYZE v")
    yield db
    db.close()


def _outcome(db: Database, sql: str):
    try:
        return ("ok", [tuple(r) for r in db.execute_one(sql).rows])
    except LumenError as exc:
        return ("err", type(exc).__name__, str(exc))


def inject(sql: str, predicate: str) -> str:
    """把谓词合取注入 WHERE（保留原有 WHERE 的括号优先级）。"""
    positions = [
        sql.find(kw)
        for kw in (" GROUP BY ", " ORDER BY ", " LIMIT ", " HAVING ")
    ]
    positions = [p for p in positions if p >= 0]
    end = min(positions) if positions else len(sql)
    w = sql.find(" WHERE ")
    if 0 <= w < end:
        body = sql[w + len(" WHERE ") : end].strip()
        return sql[:w] + f" WHERE ({body}) AND ({predicate}) " + sql[end:].lstrip()
    return sql[:end].rstrip() + " WHERE " + predicate + " " + sql[end:].lstrip()


@pytest.mark.parametrize(
    "shape,sql", BASE_QUERIES, ids=[c[0] for c in BASE_QUERIES]
)
@pytest.mark.parametrize(
    "part_name,pred", PARTITIONS, ids=[c[0] for c in PARTITIONS]
)
def test_partition_additivity(join_db, shape, sql, part_name, pred):
    full = _outcome(join_db, sql)
    pos = _outcome(join_db, inject(sql, f"({pred}) IS TRUE"))
    neg = _outcome(join_db, inject(sql, f"({pred}) IS NOT TRUE"))
    assert full[0] == pos[0] == neg[0] == "ok", (shape, part_name, full, pos, neg)
    bag = Counter(full[1])
    parts = Counter(pos[1]) + Counter(neg[1])
    assert bag == parts, (shape, part_name, bag - parts, parts - bag)
    assert not (set(pos[1]) & set(neg[1])), (shape, part_name)


def test_partition_predicate_changes_plan(join_db):
    """分区谓词必须改变执行计划，确保差分探针真的覆盖优化路径。"""
    sql = BASE_QUERIES[0][1]
    pos = inject(sql, "(t.k <= 3) IS TRUE")
    assert _outcome(join_db, "EXPLAIN " + sql) != _outcome(join_db, "EXPLAIN " + pos)


def test_join_order_permutations_equivalent(join_db):
    """合法左深连接顺序下，三表内连接结果多重集必须一致。"""
    conds = [
        ("t", "u", "t.k = u.t_k"),
        ("u", "v", "u.k = v.k"),
    ]
    results = set()
    checked = 0
    for perm in itertools.permutations(("t", "u", "v")):
        a, b, c = perm
        on1 = [c3 for (x, y, c3) in conds if {x, y} <= {a, b}]
        on2 = [c3 for (x, y, c3) in conds if {x, y} <= {a, b, c}]
        if not (on1 and on2):
            continue
        sql = (
            f"SELECT t.id, u.id, v.id FROM {a} JOIN {b} ON {' AND '.join(on1)} "
            f"JOIN {c} ON {' AND '.join(on2)} ORDER BY t.id, u.id, v.id"
        )
        res = _outcome(join_db, sql)
        assert res[0] == "ok", (sql, res)
        results.add(tuple(res[1]))
        checked += 1
    assert checked == 4
    assert len(results) == 1


def test_negative_control_3vl_complement_drops_null_keys(join_db):
    """负向对照：LEFT JOIN 保留 NULL join key 行，NOT (R) 会漏掉它们。"""
    sql = "SELECT t.id, u.id FROM t LEFT JOIN u ON t.k = u.t_k ORDER BY t.id, u.id"
    full = Counter(_outcome(join_db, sql)[1])
    pos = Counter(_outcome(join_db, inject(sql, "(t.k <= 3) IS TRUE"))[1])
    neg = Counter(_outcome(join_db, inject(sql, "NOT (t.k <= 3)"))[1])
    assert full != pos + neg


def test_negative_control_single_partition_insufficient(join_db):
    """负向对照：只取一个分区不足以复原全量结果。"""
    sql = BASE_QUERIES[0][1]
    full = Counter(_outcome(join_db, sql)[1])
    pos = Counter(_outcome(join_db, inject(sql, "(t.k <= 3) IS TRUE"))[1])
    assert full != pos
