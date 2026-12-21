"""排序/分页/去重/聚合路径差分：有索引表 vs 只主键表必须给出同一顺序。

索引路径接管 ``ORDER BY``（省掉 Sort）之后，"结果对不对"不再只由 WHERE 决定，
还取决于索引节点承诺的顺序是否真的满足要求。这条链路上任何一环判断错
（方向接反、只覆盖前缀却当全覆盖、把 NULL 挤到别处、LIMIT 截断点不同），
都会给出"行数对、顺序错"的静默结果。

比较判据（两条，缺一不可）：

1. **顺序**：排序键投影出的元组序列必须逐项相等。并列键上"哪一行在前"在
   SQL 里本就无定义，所以不比较整行，只比较键序列——这让"同序"成为可判定
   的要求，又不必给每条语句硬塞 ``id`` 破并（破并键不在索引里，会把"省掉
   Sort"这条路径整个屏蔽掉，测试就退化成只测 Sort 了）。
2. **内容**：按 ``id`` 排序后的 id 序列必须相等，保证不漏行也不多行。

带 ``LIMIT``/``OFFSET`` 的形状另用逐行比较，因为截断点必须落在同一行上，
这要求排序是全序的——所以这些形状显式带 ``id`` 破并，也必然补 Sort，
测的是"补 Sort 后分页正确"，不是顺序能力。
"""

from __future__ import annotations

import random

import pytest

from lumendb.engine.database import Database


def _rows(db: Database, sql: str) -> list[tuple]:
    return [tuple(r) for r in db.execute_one(sql).rows]


def _plan(db: Database, sql: str) -> str:
    return "\n".join(r[0] for r in db.execute_one("EXPLAIN " + sql).rows)


def _keyed(rows: list[tuple], idxs: tuple[int, ...]) -> list[tuple]:
    return [tuple(r[i] for i in idxs) for r in rows]


def _ids(rows: list[tuple]) -> list[int]:
    return sorted(r[0] for r in rows)


@pytest.fixture(scope="module")
def pair(tmp_path_factory):
    """t_idx 建满索引；t_plain 只有主键 id。

    数据刻意造出大量并列键（a 只有 10 个取值、b 只有 7 个），否则"顺序"这条
    性质几乎不可能被违反，差分也就测不出东西。
    """
    root = tmp_path_factory.mktemp("order_diff")
    db = Database(root / "diff")
    rng = random.Random(20261219)
    try:
        db.execute_one("CREATE TABLE t_idx (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
        db.execute_one("CREATE TABLE t_plain (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
        rows = []
        for i in range(1, 121):
            a = rng.choice([None, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89])
            b = rng.randint(1, 7)
            s = rng.choice([None, "ab", "abc1", "abc2", "abc9", "abd", "bcd", "ABCD", "abc"])
            av = "NULL" if a is None else str(a)
            sv = "NULL" if s is None else "'" + s + "'"
            rows.append(f"({i}, {av}, {b}, {sv})")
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


# (语句模板, 排序键在 select list 中的下标)。排序键不含 id，这样索引才可能
# 真的接管顺序；id 恒在第 0 列，用于比较行集合。
ORDERED_SHAPES: list[tuple[str, tuple[int, ...]]] = [
    # 等值 lookup：索引交付 (a)，ORDER BY a 可省 Sort；ORDER BY b 必须补 Sort
    ("SELECT id, a, b FROM {t} WHERE a = 5 ORDER BY a", (1,)),
    ("SELECT id, a, b FROM {t} WHERE a = 5 ORDER BY b", (2,)),
    ("SELECT id, a, b FROM {t} WHERE a = 5 ORDER BY b DESC", (2,)),
    ("SELECT id, a, b FROM {t} WHERE a = 5 ORDER BY a, b", (1, 2)),
    ("SELECT id, a, b FROM {t} WHERE a = 5 ORDER BY a, b DESC", (1, 2)),
    # 复合前缀范围：ix_ab 交付 (a,b)
    ("SELECT id, a, b FROM {t} WHERE a = 5 AND b > 2 ORDER BY a, b", (1, 2)),
    ("SELECT id, a, b FROM {t} WHERE a = 5 AND b > 2 ORDER BY b", (2,)),
    ("SELECT id, a, b FROM {t} WHERE a = 5 AND b > 2 ORDER BY a, b DESC", (1, 2)),
    # IN 点查：内存点查后按点查键排序，降序走 reverse 分支
    ("SELECT id, a FROM {t} WHERE a IN (5, 8, 13) ORDER BY a", (1,)),
    ("SELECT id, a FROM {t} WHERE a IN (5, 8, 13) ORDER BY a DESC", (1,)),
    ("SELECT id, a, b FROM {t} WHERE a IN (5, 8, 13) ORDER BY b", (2,)),
    # LIKE 前缀：字符串索引序 = 字节序，大小写敏感
    ("SELECT id, s FROM {t} WHERE s LIKE 'ab%' ORDER BY s", (1,)),
    ("SELECT id, s FROM {t} WHERE s LIKE 'ab%' ORDER BY s DESC", (1,)),
    ("SELECT id, s FROM {t} WHERE s LIKE 'ABCD%' ORDER BY s", (1,)),
    # 范围：选择性够强时才走索引
    ("SELECT id, a FROM {t} WHERE a >= 55 ORDER BY a", (1,)),
    ("SELECT id, a FROM {t} WHERE a < 3 ORDER BY a", (1,)),
    # DISTINCT：流式去重必须保持剩余行相对顺序
    ("SELECT DISTINCT s FROM {t} WHERE s LIKE 'ab%' ORDER BY s", (0,)),
    ("SELECT DISTINCT a FROM {t} WHERE a IN (5, 8, 13) ORDER BY a", (0,)),
    # 窗口：追加列后行序必须保持
    (
        "SELECT id, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) "
        "FROM {t} WHERE a = 5 ORDER BY a",
        (0,),
    ),
    # 子查询 / UNION：CTE 与集合运算不转发顺序能力，必须补 Sort
    ("SELECT id, a FROM (SELECT id, a FROM {t} WHERE a = 5) q ORDER BY a", (1,)),
    (
        "SELECT id, a FROM {t} WHERE a = 5 "
        "UNION ALL SELECT id, a FROM {t} WHERE a = 8 ORDER BY a",
        (1,),
    ),
]

# 带分页的形状：显式 id 破并保证全序，判据是逐行相等。
PAGED_SHAPES: list[str] = [
    "SELECT id, a FROM {t} WHERE a IN (5, 8, 13) ORDER BY a, id LIMIT 5",
    "SELECT id, a FROM {t} WHERE a IN (5, 8, 13) ORDER BY a, id LIMIT 5 OFFSET 3",
    "SELECT id, a FROM {t} WHERE a IN (5, 8, 13) ORDER BY a DESC, id LIMIT 7",
    "SELECT id, a, b FROM {t} WHERE a = 5 ORDER BY b, id LIMIT 4 OFFSET 2",
    "SELECT id, s FROM {t} WHERE s LIKE 'ab%' ORDER BY s, id LIMIT 6",
]


@pytest.mark.parametrize("shape,key_idx", ORDERED_SHAPES)
def test_order_shape_matches_full_scan(pair, shape, key_idx):
    """同一语句在两条路径上必须给出同一顺序、同一行集合。"""
    sql_idx = shape.format(t="t_idx")
    sql_plain = shape.format(t="t_plain")
    got = _rows(pair, sql_idx)
    expected = _rows(pair, sql_plain)
    plan = _plan(pair, sql_idx).replace("\n", " | ")
    assert _keyed(got, key_idx) == _keyed(expected, key_idx), (
        "顺序不一致",
        shape,
        "plan=" + plan,
        _keyed(got, key_idx)[:8],
        _keyed(expected, key_idx)[:8],
    )
    assert _ids(got) == _ids(expected), ("行集合不一致", shape, "plan=" + plan)


@pytest.mark.parametrize("shape", PAGED_SHAPES)
def test_paged_shape_matches_full_scan(pair, shape):
    """带 LIMIT/OFFSET 的形状：截断点必须落在同一行上。"""
    sql_idx = shape.format(t="t_idx")
    sql_plain = shape.format(t="t_plain")
    got = _rows(pair, sql_idx)
    expected = _rows(pair, sql_plain)
    assert got == expected, (shape, _plan(pair, sql_idx).replace("\n", " | "), got, expected)


def test_shapes_actually_elide_sort(pair):
    """差分必须真的覆盖到"索引接管顺序"，否则整组测试形同虚设。"""
    elided = []
    for shape, _key_idx in ORDERED_SHAPES:
        sql = shape.format(t="t_idx")
        if not _plan(pair, sql).lstrip().startswith("Sort"):
            elided.append(shape)
    assert len(elided) >= 8, elided


def test_elided_sort_plans_are_index_backed(pair):
    """省掉 Sort 的计划必须真有一个带 [order=N] 的索引节点在下面。

    否则"省 Sort"可能是因为计划里根本没有排序需求（形状写错了），差分也就
    测不到顺序能力。
    """
    checked = 0
    for shape, _key_idx in ORDERED_SHAPES:
        sql = shape.format(t="t_idx")
        plan = _plan(pair, sql)
        if plan.lstrip().startswith("Sort"):
            continue
        assert "[order=" in plan, (shape, plan)
        checked += 1
    assert checked >= 8, checked


@pytest.mark.parametrize(
    "pred",
    [
        "a IS NULL OR a >= 1",
        "a = 5 OR a IS NULL",
        "a IS NULL OR b = 2",
        "b >= 1",
    ],
)
def test_order_by_keeps_sort_when_nulls_survive(pair, pred):
    """谓词仍可能留下 NULL 行时，不能把 ``ORDER BY a`` 交给索引。

    索引只存非 NULL 键，按索引序交付会把 NULL 挤到末尾，而 Sort 的默认语义
    是 ASC 时 NULL 最后、DESC 时 NULL 最前——两者在 DESC 上正好相反。这里
    锁住"结果里有 NULL 就不许省 Sort"。
    """
    sql = f"SELECT id, a FROM t_idx WHERE {pred} ORDER BY a"
    got = _rows(pair, sql)
    expected = _rows(pair, f"SELECT id, a FROM t_plain WHERE {pred} ORDER BY a")
    assert any(r[1] is None for r in got), "该谓词没有留下 NULL 行，用例失效"
    assert _keyed(got, (1,)) == _keyed(expected, (1,))
    assert _ids(got) == _ids(expected)
    assert _plan(pair, sql).lstrip().startswith("Sort"), _plan(pair, sql)


def _random_order_query(rng: random.Random, table: str) -> tuple[str, tuple[int, ...]]:
    """随机拼一条带排序的查询：随机谓词 + 随机排序键（不含 id，允许省 Sort）。"""
    nums = [1, 2, 3, 5, 8, 13, 21, 34, 55, 89]
    preds = [
        f"a = {rng.choice(nums)}",
        f"a IN ({', '.join(str(rng.choice(nums)) for _ in range(rng.randint(2, 4)))})",
        f"a = {rng.choice(nums)} AND b > {rng.randint(1, 6)}",
        f"a >= {rng.choice([34, 55, 89])}",
        f"a <= {rng.choice([1, 2, 3])}",
        "s LIKE '" + rng.choice(["ab", "abc", "ABCD"]) + "%'",
        f"b >= {rng.randint(5, 7)}",
    ]
    key_cols = rng.sample(["a", "b", "s"], rng.randint(1, 2))
    keys = [c + (" DESC" if rng.random() < 0.4 else "") for c in key_cols]
    select = "id, a, b, s"
    positions = {"id": 0, "a": 1, "b": 2, "s": 3}
    key_idx = tuple(positions[c] for c in key_cols)
    sql = f"SELECT {select} FROM {table} WHERE {rng.choice(preds)} ORDER BY {', '.join(keys)}"
    return sql, key_idx


def test_random_order_queries_match_full_scan(pair):
    """随机排序查询差分：顺序与行集合都必须一致。"""
    rng = random.Random(20261220)
    elided = 0
    for i in range(300):
        sql_idx, key_idx = _random_order_query(rng, "t_idx")
        sql_plain = sql_idx.replace("t_idx", "t_plain")
        got = _rows(pair, sql_idx)
        expected = _rows(pair, sql_plain)
        plan = _plan(pair, sql_idx).replace("\n", " | ")
        assert _keyed(got, key_idx) == _keyed(expected, key_idx), (
            i,
            sql_idx,
            "plan=" + plan,
            _keyed(got, key_idx)[:8],
            _keyed(expected, key_idx)[:8],
        )
        assert _ids(got) == _ids(expected), (i, sql_idx, "plan=" + plan)
        if not plan.startswith("Sort"):
            elided += 1
    # 随机样本里也该有相当比例真的走了"索引接管顺序"，否则这轮随机没测到东西
    assert elided >= 20, elided
