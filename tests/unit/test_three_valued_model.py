"""三值逻辑参照求值器：用 Python 独立实现 SQL 的 TRUE/FALSE/NULL 语义做判据。

**为什么 TLP 抓不到 AND/OR 把 NULL 当假。**

`test_tlp_oracle.py` 的三条恒等式只断言"三个分区互斥且完备"。把 ``AND`` 里的
``None`` 折成 ``False`` 之后，原先落在 ``p IS NULL`` 的行会整体搬到
``NOT p`` 分区——**划分仍然完备**，等式照旧成立。实测：那条变异在 TLP 的
170 项用例上全绿。差分（DQP）同样抓不到，因为它比的是两条路径，两条路径共用
同一个 ``_and`` 实现，一起错。

所以需要一个**不依赖引擎自身求值**的判据：把谓词在 Python 里按 SQL 三值逻辑
重算一遍，再拿行集合去比对。这就是 model-based oracle，代价是每个谓词要写一
份参照实现——换来的是"引擎的三值语义错了会立刻红"。

三层判据（逐层更严）：

1. ``WHERE p`` 的行集 == 参照求值为 TRUE 的行集；
2. ``WHERE NOT p`` 的行集 == 参照求值为 FALSE 的行集；
3. ``WHERE p IS NULL`` 的行集 == 参照求值为 NULL 的行集。

第 3 条是 TLP 缺的那一刀：它把"NULL 桶里应该有谁"钉在了外部定义上，而不是
"三个桶加起来对就行"。
"""

from __future__ import annotations

import operator
import random

import pytest

from lumendb.engine.database import Database

# 三值逻辑里，任何一个操作数是 NULL，比较结果就是 NULL（UNKNOWN）。
# 这里统一用 None 表示 UNKNOWN。


def _cmp(op, x, y):
    if x is None or y is None:
        return None
    return op(x, y)


def _and(x, y):
    if x is False or y is False:
        return False
    if x is None or y is None:
        return None
    return True


def _or(x, y):
    if x is True or y is True:
        return True
    if x is None or y is None:
        return None
    return False


def _not(x):
    return None if x is None else (not x)


def _is_null(x):
    return x is None


def _in_list(x, values):
    """SQL 的 IN 是 ``x = v1 OR x = v2 ...``，按 OR 的三值真值表求值。

    不能用 Python 的 ``in``：列表里有 NULL 时，未命中的行结果必须是 UNKNOWN
    而不是 FALSE——否则 ``NOT IN`` 会把它们错误地选出来。
    """
    if x is None:
        return None
    saw_null = False
    for v in values:
        if v is None:
            saw_null = True
            continue
        if v == x:
            return True
    return None if saw_null else False


def _not_in_list(x, values):
    return _not(_in_list(x, values))


def _like_prefix(s, prefix):
    if s is None:
        return None
    return s.startswith(prefix)


# (SQL 谓词, 参照实现)。参照实现拿 (a, b, s) 三列原值，返回 True/False/None。
# 每条都要能造出 NULL：数据里 a/b/s 各留了 NULL，组合谓词才会走到第三个分区。
MODEL_PREDICATES: list[tuple[str, object]] = [
    ("a = 5", lambda a, b, s: _cmp(operator.eq, a, 5)),
    ("a <> 5", lambda a, b, s: _cmp(operator.ne, a, 5)),
    ("a > 5", lambda a, b, s: _cmp(operator.gt, a, 5)),
    ("a >= 13", lambda a, b, s: _cmp(operator.ge, a, 13)),
    ("a < 3", lambda a, b, s: _cmp(operator.lt, a, 3)),
    ("a <= 2", lambda a, b, s: _cmp(operator.le, a, 2)),
    ("a IN (1, 5, 13)", lambda a, b, s: _in_list(a, (1, 5, 13))),
    # IN / NOT IN 的 NULL 语义：列表里只要有一个 NULL，未命中的行就是 UNKNOWN。
    # 这两条是把 ``any(x == v)`` 那种"Python 布尔"实现钉死的判据——用布尔实现时
    # ``NOT IN`` 会把未命中的行错误地选出来。
    ("a IN (1, 5, NULL)", lambda a, b, s: _in_list(a, (1, 5, None))),
    ("a NOT IN (1, 5, NULL)", lambda a, b, s: _not_in_list(a, (1, 5, None))),
    ("a NOT IN (1, 5)", lambda a, b, s: _not_in_list(a, (1, 5))),
    ("a IS NULL", lambda a, b, s: _is_null(a)),
    ("a IS NOT NULL", lambda a, b, s: _not(_is_null(a))),
    ("a > 20 OR a < 10", lambda a, b, s: _or(_cmp(operator.gt, a, 20), _cmp(operator.lt, a, 10))),
    ("a = 5 OR a = 8", lambda a, b, s: _or(_cmp(operator.eq, a, 5), _cmp(operator.eq, a, 8))),
    ("a >= 5 AND b > 2", lambda a, b, s: _and(_cmp(operator.ge, a, 5), _cmp(operator.gt, b, 2))),
    ("a = 5 AND b IS NULL", lambda a, b, s: _and(_cmp(operator.eq, a, 5), _is_null(b))),
    ("b = 3", lambda a, b, s: _cmp(operator.eq, b, 3)),
    ("b IS NULL", lambda a, b, s: _is_null(b)),
    ("s = 'ab'", lambda a, b, s: _cmp(operator.eq, s, "ab")),
    ("s LIKE 'ab%'", lambda a, b, s: _like_prefix(s, "ab")),
    ("s IS NULL", lambda a, b, s: _is_null(s)),
    ("s > 'abc'", lambda a, b, s: _cmp(operator.gt, s, "abc")),
    # 嵌套组合：三值逻辑最容易在这里走错（NULL AND FALSE 必须是 FALSE，
    # NULL OR TRUE 必须是 TRUE，只有 NULL AND TRUE / NULL OR FALSE 才是 NULL）。
    (
        "a > 5 OR b < 2",
        lambda a, b, s: _or(_cmp(operator.gt, a, 5), _cmp(operator.lt, b, 2)),
    ),
    (
        "(a > 5 OR b < 2) AND s IS NOT NULL",
        lambda a, b, s: _and(
            _or(_cmp(operator.gt, a, 5), _cmp(operator.lt, b, 2)),
            _not(_is_null(s)),
        ),
    ),
    (
        "a = 5 AND NOT (b = 2)",
        lambda a, b, s: _and(_cmp(operator.eq, a, 5), _not(_cmp(operator.eq, b, 2))),
    ),
    (
        "NOT (a > 5 AND b > 2)",
        lambda a, b, s: _not(_and(_cmp(operator.gt, a, 5), _cmp(operator.gt, b, 2))),
    ),
    (
        "a IS NULL OR b = 2",
        lambda a, b, s: _or(_is_null(a), _cmp(operator.eq, b, 2)),
    ),
    (
        "s LIKE 'ab%' AND a > 5",
        lambda a, b, s: _and(_like_prefix(s, "ab"), _cmp(operator.gt, a, 5)),
    ),
]


@pytest.fixture(scope="module")
def data(tmp_path_factory):
    """两棵同源表：t_idx 有索引（走索引求值），t_plain 只有主键（走顺序扫描）。"""
    root = tmp_path_factory.mktemp("tvf")
    db = Database(root / "tvf")
    rng = random.Random(20261223)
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
            rows.append((i, a, b, s, f"({i}, {av}, {bv}, {sv})"))
        for _id, _a, _b, _s, lit in rows:
            db.execute_one("INSERT INTO t_idx VALUES " + lit)
            db.execute_one("INSERT INTO t_plain VALUES " + lit)
        db.execute_one("CREATE INDEX ix_a ON t_idx (a)")
        db.execute_one("CREATE INDEX ix_ab ON t_idx (a, b)")
        db.execute_one("CREATE INDEX ix_s ON t_idx (s)")
        db.execute_one("ANALYZE t_idx")
        db.execute_one("ANALYZE t_plain")
        yield db, [(r[0], r[1], r[2], r[3]) for r in rows]
    finally:
        db.close()


def _ids(db: Database, sql: str) -> list[int]:
    return sorted(tuple(r)[0] for r in db.execute_one(sql).rows)


def _expected(rows, fn, want):
    out = []
    for rid, a, b, s in rows:
        if fn(a, b, s) is want:
            out.append(rid)
    return sorted(out)


@pytest.mark.parametrize("table", ["t_idx", "t_plain"])
@pytest.mark.parametrize("pred,fn", MODEL_PREDICATES)
def test_true_branch_matches_model(data, table, pred, fn):
    """``WHERE p`` 的行集必须等于参照求值为 TRUE 的行集。"""
    db, rows = data
    got = _ids(db, f"SELECT id FROM {table} WHERE {pred}")
    assert got == _expected(rows, fn, True), (table, pred)


@pytest.mark.parametrize("table", ["t_idx", "t_plain"])
@pytest.mark.parametrize("pred,fn", MODEL_PREDICATES)
def test_false_branch_matches_model(data, table, pred, fn):
    """``WHERE NOT p`` 的行集必须等于参照求值为 FALSE 的行集。

    把 ``AND``/``OR``/``NOT`` 里的 NULL 折成 FALSE 时，这一条和下面那条会同时
    变红——TLP 的"三分区求和"不会。
    """
    db, rows = data
    got = _ids(db, f"SELECT id FROM {table} WHERE NOT ({pred})")
    assert got == _expected(rows, fn, False), (table, pred)


@pytest.mark.parametrize("table", ["t_idx", "t_plain"])
@pytest.mark.parametrize("pred,fn", MODEL_PREDICATES)
def test_null_branch_matches_model(data, table, pred, fn):
    """``WHERE p IS NULL`` 的行集必须等于参照求值为 NULL 的行集。

    这是 TLP 缺的那一刀：把"NULL 桶里该有谁"钉在外部定义上。
    """
    db, rows = data
    got = _ids(db, f"SELECT id FROM {table} WHERE ({pred}) IS NULL")
    assert got == _expected(rows, fn, None), (table, pred)


@pytest.mark.parametrize("table", ["t_idx", "t_plain"])
@pytest.mark.parametrize("pred,fn", MODEL_PREDICATES)
def test_is_true_selects_exactly_the_true_rows(data, table, pred, fn):
    """``WHERE p IS TRUE`` 的行集必须等于参照求值为 TRUE 的行集。

    与 ``WHERE p`` 的区别在**永不返回 NULL**：``NULL IS TRUE`` 是 FALSE 而不是
    NULL，所以这条判据把"哪些行确定匹配"钉死，不允许三值逻辑漏到外层。
    ``WHERE p`` 本身在 NULL 行上是"不匹配"，两者结果应一致——但走的是不同的
    求值契约，任何一处把 NULL 折成 TRUE 或反之，这一条与 ``test_true_branch``
    会分叉。
    """
    db, rows = data
    got = _ids(db, f"SELECT id FROM {table} WHERE ({pred}) IS TRUE")
    assert got == _expected(rows, fn, True), (table, pred)


@pytest.mark.parametrize("table", ["t_idx", "t_plain"])
@pytest.mark.parametrize("pred,fn", MODEL_PREDICATES)
def test_is_false_selects_exactly_the_false_rows(data, table, pred, fn):
    """``WHERE p IS FALSE`` 的行集必须等于参照求值为 FALSE 的行集。

    这一条与 ``WHERE NOT p`` 的关键差别：``NOT NULL`` 仍是 NULL，所以
    ``WHERE NOT p`` **不会**选出 NULL 行；而 ``NULL IS FALSE`` 是 FALSE，
    也不会选出 NULL 行。两者在 NULL 上恰好一致，但在"把 NULL 当假"的实现里
    ``WHERE NOT p`` 会多出 NULL 行——这正是历史上 ``a > 20 OR a < 10`` 那类
    静默错的行集形状。
    """
    db, rows = data
    got = _ids(db, f"SELECT id FROM {table} WHERE ({pred}) IS FALSE")
    assert got == _expected(rows, fn, False), (table, pred)


@pytest.mark.parametrize("table", ["t_idx", "t_plain"])
@pytest.mark.parametrize("pred,fn", MODEL_PREDICATES)
def test_is_unknown_selects_exactly_the_null_rows(data, table, pred, fn):
    """``WHERE p IS UNKNOWN`` 与 ``WHERE p IS NULL`` 必须给出同一行集。

    ``IS UNKNOWN`` 是 ``IS NULL`` 在布尔语境下的同义词（PostgreSQL 语义）。
    两条独立写法对同一个参照定义，任何一条被单独改坏都会分叉。
    """
    db, rows = data
    got = _ids(db, f"SELECT id FROM {table} WHERE ({pred}) IS UNKNOWN")
    assert got == _expected(rows, fn, None), (table, pred)


def test_is_truth_never_yields_null(data):
    """``p IS [NOT] TRUE/FALSE/UNKNOWN`` 必须是确定的两值，永不返回 NULL。

    这是它作为 oracle 参照形式的前提：``SUM(count)`` 里的 count 若可能是
    NULL，聚合就吞掉行，参照值偏小，判据失效。
    """
    db, rows = data
    for pred, _fn in MODEL_PREDICATES:
        for form in ("IS TRUE", "IS FALSE", "IS UNKNOWN", "IS NOT TRUE"):
            nulls = db.execute_one(
                f"SELECT COUNT(*) FROM t_idx WHERE (({pred}) {form}) IS NULL"
            ).rows[0][0]
            assert nulls == 0, (pred, form)


@pytest.mark.parametrize("table", ["t_idx", "t_plain"])
@pytest.mark.parametrize("pred,fn", MODEL_PREDICATES)
def test_case_when_agrees_with_model(data, table, pred, fn):
    """``SUM(CASE WHEN p THEN 1 ELSE 0 END)`` 必须只数 TRUE 行。

    WHERE 与 SELECT 是两条求值路径（前者可被索引接管，后者走表达式求值），
    两者对 NULL 的处理必须一致。
    """
    db, rows = data
    got = tuple(db.execute_one(
        f"SELECT SUM(CASE WHEN {pred} THEN 1 ELSE 0 END) FROM {table}"
    ).rows)[0][0]
    got = 0 if got is None else got
    assert got == len(_expected(rows, fn, True)), (table, pred)


#: 这些谓词**结构上**只可能是 TRUE/FALSE：``IS [NOT] NULL`` 永远给出确定的
#: 布尔值，是 SQL 里少有的"保证二值"的谓词。它们仍然要跑（行集必须与参照一致），
#: 但第三分支必然为空，不能算作"没测到三值逻辑"。
TWO_VALUED: set[str] = {
    "a IS NULL",
    "a IS NOT NULL",
    "b IS NULL",
    "s IS NULL",
}

#: 列表里带 NULL 时，``IN`` / ``NOT IN`` 各有一格**结构上**必然为空，因为未命中的
#: 行是 UNKNOWN（``x = NULL`` 是 NULL），而不是 FALSE：
#:
#: - ``x IN (..., NULL)``：命中 → TRUE，未命中 → UNKNOWN，**没有 FALSE**
#: - ``x NOT IN (..., NULL)``：命中 → FALSE，未命中 → UNKNOWN，**没有 TRUE**
#:
#: 这些谓词仍然必须跑（另外两格的行集要对得上参照），但空格是语义，不是漏测。
NULL_LIST_IN: dict[str, bool] = {
    "a IN (1, 5, NULL)": False,
    "a NOT IN (1, 5, NULL)": True,
}


def test_model_predicates_cover_all_three_branches(data):
    """每条谓词的三个分支都得非空，否则这一格没测到三值逻辑。

    ``IS NULL`` 家族结构上二值，豁免；除此之外每条谓词都必须真的造出
    TRUE/FALSE/NULL 三种结果，否则"参照求值"这一层是空转的。
    """
    _db, rows = data
    thin = []
    for pred, fn in MODEL_PREDICATES:
        counts = {want: len(_expected(rows, fn, want)) for want in (True, False, None)}
        if pred in NULL_LIST_IN:
            empty = NULL_LIST_IN[pred]
            assert not counts[empty], (pred, counts)
            assert counts[not empty] and counts[None], (pred, counts)
            continue
        if pred in TWO_VALUED:
            assert not counts[None], (pred, counts)
            assert counts[True] and counts[False], (pred, counts)
            continue
        if not all(counts.values()):
            thin.append((pred, counts))
    assert not thin, thin


def test_model_predicates_cover_both_scan_kinds(data):
    """索引路径与顺序扫描路径都要有谓词落在上面。"""
    db, _rows = data
    backed = 0
    for pred, _fn in MODEL_PREDICATES:
        plan = "\n".join(
            r[0]
            for r in db.execute_one(
                f"EXPLAIN SELECT id FROM t_idx WHERE {pred}"
            ).rows
        )
        if "Index" in plan:
            backed += 1
    assert 0 < backed < len(MODEL_PREDICATES), backed
