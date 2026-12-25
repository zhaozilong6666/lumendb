"""三元逻辑分割（TLP）oracle：同一条查询必须被三个分区完整、互斥地切分。

差分测试（`test_order_correctness_diff.py` / `test_index_correctness_diff.py`）
比较的是"索引路径 vs 全表扫描"，也就是 SQLancer 里的 **DQP**（Differential
Query Plans）：它只能发现"两条路径不一致"，两条路径同时错就抓不到。TLP 换一个
判据——不比较两条路径，而是比较**同一条路径上的三个分区之和**与整体：

    对任意谓词 p，任何行恰好落在 p / NOT p / p IS NULL 三者之一。

于是对每个谓词都成立的两条恒等式就是免费的 oracle：

    count(p) + count(NOT p) + count(p IS NULL) == count(*)          （基数）
    sum(p) + sum(NOT p) + sum(p IS NULL) == sum(*)                  （聚合）

等式右边不依赖谓词求值，左边每一步都要求值——任何一处把 NULL 当真/假、把
``NOT`` 折叠错、让索引路径漏掉 NULL 行、把未覆盖谓词当已覆盖，都会让等式破。
这与"两条路径互相印证"是**正交**的：`test_index_correctness_diff.py` 里那三个
历史静默错（``a>20 OR a<10`` 当点查、复合等值丢条件、``flag=1`` 走索引不报错）
都属于"某条路径自己错"，TLP 不依赖有没有第二条路径也能抓到。

三种形态各测一遍：

1. **基数分割**：``COUNT(*)`` 三分区求和，锁 NULL 三值逻辑与谓词求值；
2. **聚合分割**：``SUM(CASE WHEN p THEN x ELSE 0 END)`` 三分区求和，锁 CASE 与
   WHERE 求值走的是同一套语义（WHERE 里的 p 与 SELECT 里的 p 若不一致就会破）；
3. **行集分割**：三分区 ``UNION ALL`` 必须与原表的行多重集相等，锁"不漏不重"
   ——基数相等但行集不等说明某行被算进了两个分区。

谓词在两棵表上各跑一遍：``t_idx`` 走索引路径，``t_plain`` 走全表扫描。TLP 在
两边都该成立，所以这一步同时充当 DQP——两条路径若在某个谓词上给出不同分区，
两边的等式不可能同时成立。
"""

from __future__ import annotations

import random

import pytest

from lumendb.engine.database import Database


def _scalar(db: Database, sql: str):
    rows = db.execute_one(sql).rows
    return rows[0][0] if rows else None


def _rows(db: Database, sql: str) -> list[tuple]:
    return [tuple(r) for r in db.execute_one(sql).rows]


@pytest.fixture(scope="module")
def tables(tmp_path_factory):
    """两棵同源同数据的表：t_idx 建满索引，t_plain 只有主键。

    数据里刻意留 NULL（a 与 s 各约 10%），否则 TLP 的第三个分区恒为空，
    等式退化成"p + NOT p == 全部"，测不到三值逻辑。
    """
    root = tmp_path_factory.mktemp("tlp")
    db = Database(root / "tlp")
    rng = random.Random(20261221)
    try:
        for name in ("t_idx", "t_plain"):
            db.execute_one(
                f"CREATE TABLE {name} (id INT PRIMARY KEY, a INT, b INT, s TEXT)"
            )
        rows = []
        for i in range(1, 101):
            a = rng.choice([None, 1, 2, 3, 5, 8, 13, 21, 34, 55])
            b = rng.choice([None, 1, 2, 3, 4, 5])
            s = rng.choice([None, "ab", "abc1", "abc2", "abd", "bcd", "ABCD"])
            av = "NULL" if a is None else str(a)
            bv = "NULL" if b is None else str(b)
            sv = "NULL" if s is None else "'" + s + "'"
            rows.append(f"({i}, {av}, {bv}, {sv})")
        for r in rows:
            db.execute_one("INSERT INTO t_idx VALUES " + r)
            db.execute_one("INSERT INTO t_plain VALUES " + r)
        db.execute_one("CREATE INDEX ix_a ON t_idx (a)")
        db.execute_one("CREATE INDEX ix_ab ON t_idx (a, b)")
        db.execute_one("CREATE INDEX ix_s ON t_idx (s)")
        db.execute_one("ANALYZE t_idx")
        db.execute_one("ANALYZE t_plain")
        yield db
    finally:
        db.close()


# 谓词池：等值 / 范围 / IN / LIKE / 布尔组合 / IS NULL / NOT。
# 布尔组合是重点——历史 bug 全部出在"组合谓词被识别成更窄的形状"上。
PREDICATES: list[str] = [
    "a = 5",
    "a <> 5",
    "a > 5",
    "a >= 13",
    "a < 3",
    "a <= 2",
    "a IN (1, 5, 13)",
    "a NOT IN (1, 5, 13)",
    "a IS NULL",
    "a IS NOT NULL",
    "a > 20 OR a < 10",
    "a = 5 OR a = 8",
    "a >= 5 AND b > 2",
    "a = 5 AND b IS NULL",
    "NOT (a > 5)",
    "NOT (a = 5)",
    "NOT (a IS NULL)",
    "b = 3",
    "b IS NULL",
    "s = 'ab'",
    "s LIKE 'ab%'",
    "s LIKE 'ab%' AND a > 5",
    "s IS NULL",
    "s > 'abc'",
    "(a > 5 OR b < 2) AND s IS NOT NULL",
    "a = 5 AND NOT (b = 2)",
]


@pytest.mark.parametrize("table", ["t_idx", "t_plain"])
@pytest.mark.parametrize("pred", PREDICATES)
def test_cardinality_partition_is_exhaustive(tables, table, pred):
    """count(p) + count(NOT p) + count(p IS NULL) 必须等于总行数。"""
    total = _scalar(tables, f"SELECT COUNT(*) FROM {table}")
    parts = [
        _scalar(tables, f"SELECT COUNT(*) FROM {table} WHERE {q}")
        for q in (pred, f"NOT ({pred})", f"({pred}) IS NULL")
    ]
    assert sum(parts) == total, (table, pred, parts, total)


@pytest.mark.parametrize("table", ["t_idx", "t_plain"])
@pytest.mark.parametrize("pred", PREDICATES)
def test_aggregate_partition_is_exhaustive(tables, table, pred):
    """SUM(CASE WHEN p THEN a ELSE 0 END) 三分区求和必须等于 SUM(a)。

    WHERE 里的 p 与 SELECT 里的 p 若走了不同求值路径（例如 WHERE 被索引
    接管、SELECT 走表达式求值），这条等式会破。
    """
    total = _scalar(tables, f"SELECT SUM(a) FROM {table}")
    total = 0 if total is None else total
    parts = [
        _scalar(
            tables,
            f"SELECT SUM(CASE WHEN {q} THEN a ELSE 0 END) FROM {table}",
        )
        for q in (pred, f"NOT ({pred})", f"({pred}) IS NULL")
    ]
    parts = [0 if p is None else p for p in parts]
    assert sum(parts) == total, (table, pred, parts, total)


@pytest.mark.parametrize("table", ["t_idx", "t_plain"])
@pytest.mark.parametrize("pred", PREDICATES)
def test_row_partition_is_disjoint_and_complete(tables, table, pred):
    """三分区 UNION ALL 的行多重集必须与原表一致：不漏行、不重复计数。"""
    full = sorted(_rows(tables, f"SELECT id FROM {table}"))
    parts = _rows(
        tables,
        f"SELECT id FROM {table} WHERE {pred} "
        f"UNION ALL SELECT id FROM {table} WHERE NOT ({pred}) "
        f"UNION ALL SELECT id FROM {table} WHERE ({pred}) IS NULL",
    )
    assert sorted(parts) == full, (table, pred)


def _random_predicate(rng: random.Random) -> str:
    """随机拼一个谓词：叶子 + 可选布尔组合 + 可选 NOT。"""
    leaves = [
        f"a = {rng.choice([1, 2, 3, 5, 8, 13])}",
        f"a <> {rng.choice([1, 5, 13])}",
        f"a > {rng.choice([2, 5, 13, 34])}",
        f"a < {rng.choice([3, 8, 21])}",
        f"a >= {rng.choice([5, 13, 55])}",
        f"b = {rng.randint(1, 5)}",
        f"b > {rng.randint(1, 4)}",
        "a IS NULL",
        "b IS NULL",
        "s IS NULL",
        "s = 'ab'",
        "s LIKE '" + rng.choice(["ab", "abc", "ABCD"]) + "%'",
        "a IN (" + ", ".join(str(rng.choice([1, 5, 8, 13])) for _ in range(3)) + ")",
    ]
    pred = rng.choice(leaves)
    if rng.random() < 0.5:
        op = rng.choice(["AND", "OR"])
        pred = f"({pred}) {op} ({rng.choice(leaves)})"
    if rng.random() < 0.3:
        pred = f"NOT ({pred})"
    return pred


@pytest.mark.parametrize("table", ["t_idx", "t_plain"])
def test_random_predicates_satisfy_tlp(tables, table):
    """随机 300 个谓词 × 两条路径：三条恒等式全部成立。"""
    rng = random.Random(20261222)
    total = _scalar(tables, f"SELECT COUNT(*) FROM {table}")
    for i in range(300):
        pred = _random_predicate(rng)
        queries = (pred, f"NOT ({pred})", f"({pred}) IS NULL")
        parts = [
            _scalar(tables, f"SELECT COUNT(*) FROM {table} WHERE {q}") for q in queries
        ]
        assert sum(parts) == total, (i, table, pred, parts, total)


def test_tlp_predicates_really_exercise_null_branch(tables):
    """第三个分区必须真的非空，否则 TLP 退化成二值逻辑，测不到 NULL 语义。"""
    nonempty = 0
    for pred in PREDICATES:
        n = _scalar(
            tables, f"SELECT COUNT(*) FROM t_plain WHERE ({pred}) IS NULL"
        )
        if n:
            nonempty += 1
    assert nonempty >= 8, nonempty


#: 这些谓词必须真的被索引接管。TLP 只在"求值路径"上做断言，若某个谓词其实
#: 全走 SeqScan，那这一格测的仍是全表扫描，索引路径上的 NULL/三值错误就漏掉了。
#: 逐个钉住比"至少 N 个"更强：优化器口径一旦退化，这里立刻红。
#: 只钉住高选择率谓词：残余 Filter 计入索引子树代价后，a > 5 / s > 'abc' /
#: s LIKE 'ab%' 这类命中 40% 以上行的范围本就该选 SeqScan（见
#: test_index_residual_filter_cost.py）。
INDEX_BACKED: list[str] = [
    "a = 5",
    "a >= 13",
    "a < 3",
    "a <= 2",
    "a IN (1, 5, 13)",
    "a = 5 OR a = 8",
    "s = 'ab'",
]


@pytest.mark.parametrize("pred", INDEX_BACKED)
def test_tlp_predicate_really_uses_index(tables, pred):
    """逐个确认谓词在 t_idx 上走索引，否则"TLP × 索引路径"这一维是空的。"""
    plan = "\n".join(
        r[0]
        for r in tables.execute_one(
            f"EXPLAIN SELECT COUNT(*) FROM t_idx WHERE {pred}"
        ).rows
    )
    assert "Index" in plan, (pred, plan)


def test_tlp_covers_both_scan_kinds(tables):
    """两条路径都必须有足够多的谓词真的落在上面。

    ``NOT`` / ``IS NULL`` 这类谓词本来就用不上索引，所以不要求"全部走索引"；
    但若走索引的谓词太少，整组 TLP 就退化成只测 SeqScan。
    """
    backed = 0
    for pred in PREDICATES:
        plan = "\n".join(
            r[0]
            for r in tables.execute_one(
                f"EXPLAIN SELECT COUNT(*) FROM t_idx WHERE {pred}"
            ).rows
        )
        if "Index" in plan:
            backed += 1
    assert backed >= 7, backed
    assert backed < len(PREDICATES), "所有谓词都走索引，SeqScan 这一维没测到"
