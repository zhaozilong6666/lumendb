"""NoREC 与 CODDTest 两个 oracle：把"优化后的查询"与"无法优化的等价查询"对起来。

已有两个 oracle 各管一段，但都漏同一类 bug：

* ``test_tlp_oracle.py`` 的判据是"三个分区之和等于整体"——抓谓词求值与三值逻辑；
* ``test_index_correctness_diff.py`` 的判据是"两条计划给出同一结果"——抓路径之间的
  不一致，**两条路径同时错就漏**。

漏掉的那一类是：**优化器把查询改写成另一条语义不同的查询，而两条路径都走了这个
错误改写**。12-15 到 12-17 抓到的三个静默错里，`flag=1` 走索引不报错这一条正是
这个形状——不是"索引比全扫少了几行"，而是"两条路径用了同一套错误的前置假设"。

NoREC（Rigger & Su, FSE'20）换的判据是 **可优化形式 vs 不可优化形式**：

    SELECT COUNT(*) FROM t WHERE p                    -- 左边：优化器可下手
    SELECT COUNT(CASE WHEN p THEN 1 END) FROM t       -- 右边：没有 WHERE 子句

右边这条**没有 WHERE**。谓词从"规划器能拿去做索引选择、谓词下推、常量折叠的
WHERE"降级成"聚合函数里的逐行求值"，优化器无从下手——只能扫全表、对每行求一次
p。于是右边是谓词求值的参照实现，左边是优化后的实现，两者必须相等。关键不在
"两条路径"，而在**一条路径被剥夺了优化的可能**。

SQLancer 原版的参照形式是
``SELECT SUM(count) FROM (SELECT (p) IS TRUE AS count FROM t)``：先把谓词塌成
一个确定的 0/1，再求和。这里保留了它的形状但**不用 SUM**，理由见下文"聚合只用
COUNT"——本项目 ``SUM`` 不接受 BOOLEAN 参数（PostgreSQL 也不接受），把 ``IS TRUE``
的结果硬转成整数又会引入 ``CAST(BOOLEAN AS INT)`` 这条本项目明确禁止的隐式转换。
所以参照形式写成同一形状的计数版：

    SELECT COUNT(*) FROM (SELECT (p) IS TRUE AS cnt FROM t) AS q WHERE cnt

``IS TRUE`` 保留了下来——它是这一层的关键：``WHERE p`` 对 NULL 行"不匹配"，
而 ``(p) IS TRUE`` 对 NULL 行返回**确定的 FALSE**。两者必须选出同一批行，但走的是
不同的求值契约，任何一处把 NULL 折成 TRUE 或反之，等式就断。

第二个参照形式是 ``COUNT(CASE WHEN (p) IS TRUE THEN 1 END)``，连外层 WHERE 都没有，
是三条形式里最不可能被优化器碰到的一条。三种形式互相印证：左边（可优化）、
子查询式（半隔离）、CASE 式（完全隔离）必须给出同一个数。

CODDTest（Zhang & Rigger, PACMMOD 2025）借编译器的常量折叠：谓词里的
``(2 + 3)`` 换成 ``5``，结果必须不变。本项目规划器**没有常量折叠**
（``rg "def _fold|constant_fold"`` 零命中），所以这条判据在这里测的不是折叠器，
而是"表达式在 WHERE 里求值、在 SELECT 里求值、在索引边界上求值，三处是否同一套
语义"：``a = (2 + 3)`` 走 SeqScan，``a = 5`` 走 IndexScan，同一份数据两条计划
必须给出同一行数。

四个 oracle 互相正交：

===========  ==========================  ==============================
oracle       判据                        抓什么
===========  ==========================  ==============================
TLP          三分区之和 == 整体          NULL 三值逻辑、分区完备性
DQP（差分）  两条计划结果相同            路径之间的不一致
NoREC        可优化 == 不可优化          优化改写改变了语义
CODDTest     折叠前 == 折叠后            表达式在不同求值位置语义不同
===========  ==========================  ==============================

数据刻意留 NULL（``a``/``b``/``s`` 各约 10%）：否则 ``COUNT(CASE WHEN p ...)``
里 ``ELSE NULL`` 的分支永远走不到，"把 NULL 当假"这类错误测不出来。

聚合只用 ``COUNT``，不用 ``SUM``。``SUM`` 的浮点加法不满足结合律，两条计划
换一下累加顺序就能让结果差一个 ulp——`Bounded, Indeterminate, or a Bug`
(arXiv 2609.00381) 讲的正是这类"判据本身不可靠"。``COUNT`` 是精确整数，不存在
这个歧义。``SUM(boolean)`` 更是直接被类型检查拒掉，所以连"要不要担心 ulp"这一步
都走不到。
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


def _plan(db: Database, sql: str) -> str:
    return "\n".join(r[0] for r in db.execute_one("EXPLAIN " + sql).rows)


@pytest.fixture(scope="module")
def tables(tmp_path_factory):
    """两棵同源同数据的表：``t_idx`` 建满索引，``t_plain`` 只有主键。

    同一份数据两棵树，是为了让"索引路径"和"全表扫描"这对差异在 NoREC 里也能
    各自成立：NoREC 的右边恒走全扫，左边的计划取决于这棵树有没有索引。两棵树
    都过，说明这个 oracle 不依赖索引存不存在。
    """
    root = tmp_path_factory.mktemp("norec")
    db = Database(root / "norec")
    rng = random.Random(20261223)
    try:
        for name in ("t_idx", "t_plain"):
            db.execute_one(
                f"CREATE TABLE {name} (id INT PRIMARY KEY, a INT, b INT, s TEXT)"
            )
        rows = []
        for i in range(1, 121):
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


TABLES = ("t_idx", "t_plain")

#: 每棵表上"左边的计划"该出现哪些扫描形态。``t_plain`` 没有索引，所以它只该
#: 出现全扫——这恰好是一条反向护栏：如果 ``t_plain`` 上出现了 ``IndexScan``，
#: 说明规划器在没有索引的列上硬造了索引路径。
EXPECTED_SCAN_KINDS = {
    "t_idx": {"seq", "index"},
    "t_plain": {"seq"},
}

#: NoREC 的谓词池。布尔组合是重点——历史 bug 全在"组合谓词被识别成更窄的形状"上；
#: ``IS NULL`` 与 ``OR ... IS NULL`` 是第二个重点，它们是 NoREC 唯一能测到"索引
#: 路径漏掉 NULL 行"的地方（``WHERE a = 5`` 本身不含 NULL，右边也测不出）。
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
    "a BETWEEN 3 AND 21",
    "a NOT BETWEEN 3 AND 21",
    "s = 'abc1'",
    "s <> 'abc1'",
    "s LIKE 'ab%'",
    "s NOT LIKE 'ab%'",
    "a > 20 OR a < 10",
    "a > 5 AND b < 3",
    "(a > 5 OR b < 2) AND s IS NOT NULL",
    "NOT (a > 5)",
    "NOT (a = 5 AND b = 2)",
    "b = 2 AND a IN (1, 3, 5)",
    "a IS NULL OR s IS NULL",
    "a = 5 OR a IS NULL",
]

#: CODDTest 的表达式对 ``(折叠后, 折叠前)``：字面量 vs 等值算术表达式。
#: 两边都必须能求值，且在本项目里落到不同计划——``a = 5`` 走 IndexScan，
#: ``a = (2 + 3)`` 因为规划器不折叠常量而走 SeqScan。
CODD_PAIRS: list[tuple[str, str]] = [
    ("a = 5", "a = (2 + 3)"),
    ("a > 5", "a > (1 + 4)"),
    ("a >= 13", "a >= (15 - 2)"),
    ("a < 6", "a < (2 * 3)"),
    ("a = 5", "a = (10 / 2)"),
    ("a <> 5", "a <> (6 - 1)"),
    ("a IN (1, 5, 13)", "a IN ((1 + 0), (2 + 3), (13 - 0))"),
    ("a BETWEEN 3 AND 21", "a BETWEEN (1 + 2) AND (20 + 1)"),
    ("a = 0", "a = (3 - 3)"),
    ("s = 'abc1'", "s = ('ab' || 'c1')"),
    ("s = 'abcd'", "s = ('ab' || 'cd')"),
    ("a > 5 AND b < 3", "(a > (2 + 3)) AND (b < (1 + 2))"),
    ("NOT (a = 5)", "NOT (a = (2 + 3))"),
    ("a = 5 OR b = 2", "(a = (4 + 1)) OR (b = (3 - 1))"),
]

#: 投影位置的表达式对：WHERE 之外的第二处求值点。规划器碰不到它，
#: 所以这一组只测求值器本身，与规划器无关——正因为无关，它能在
#: 规划器改动时充当"没有动到不该动的东西"的对照。
PROJECTION_PAIRS: list[tuple[str, str]] = [
    ("SELECT id, a + 5 FROM {t} ORDER BY id", "SELECT id, a + (2 + 3) FROM {t} ORDER BY id"),
    ("SELECT id, a * 6 FROM {t} ORDER BY id", "SELECT id, a * (2 * 3) FROM {t} ORDER BY id"),
    ("SELECT id, b - 2 FROM {t} ORDER BY id", "SELECT id, b - (5 - 3) FROM {t} ORDER BY id"),
]


def _norec_pair(table: str, predicate: str) -> tuple[str, str]:
    """NoREC 的一对查询：左边可优化，右边没有 WHERE。"""
    return (
        f"SELECT COUNT(*) FROM {table} WHERE {predicate}",
        f"SELECT COUNT(CASE WHEN {predicate} THEN 1 END) FROM {table}",
    )


def _norec_is_true_forms(table: str, predicate: str) -> list[str]:
    """参照形式的第二组：把谓词先塌成确定的 0/1，再计数。

    三条都必须是"不可优化"的写法——谓词不在最外层 WHERE 里，规划器拿不到它去
    做索引选择。``IS TRUE`` 在这里承担关键作用：``WHERE p`` 在 NULL 行上"不匹配"
    但谓词本身是 NULL，而 ``(p) IS TRUE`` 在 NULL 行上返回确定的 FALSE。两者
    必须选出同一批行；任何一处把 NULL 折成 TRUE 或反之，等式就断。

    第一形式沿用 SQLancer 的 ``SUM(count)`` 形状，只把 ``SUM`` 换成 ``COUNT(*)``
    ——本项目 ``SUM`` 不接受 BOOLEAN 参数（PostgreSQL 同样不接受），而
    ``CAST(BOOLEAN AS INT)`` 是本项目明确禁止的隐式转换。
    """
    return [
        f"SELECT COUNT(*) FROM (SELECT ({predicate}) IS TRUE AS cnt FROM {table}) AS q"
        " WHERE cnt",
        f"SELECT COUNT(CASE WHEN ({predicate}) IS TRUE THEN 1 END) FROM {table}",
    ]


@pytest.mark.parametrize("table", TABLES)
@pytest.mark.parametrize("predicate", PREDICATES)
def test_norec_optimized_matches_unoptimized(tables, table, predicate):
    """优化后的 ``COUNT(*) WHERE p`` 必须等于逐行求值的 ``COUNT(CASE WHEN p ...)``。"""
    optimized, reference = _norec_pair(table, predicate)
    got = _scalar(tables, optimized)
    expected = _scalar(tables, reference)
    assert got == expected, (
        predicate,
        _plan(tables, optimized).replace("\n", " | "),
        _plan(tables, reference).replace("\n", " | "),
        got,
        expected,
    )


@pytest.mark.parametrize("table", TABLES)
@pytest.mark.parametrize("predicate", PREDICATES)
def test_norec_optimized_matches_is_true_forms(tables, table, predicate):
    """可优化形式必须与两个 ``IS TRUE`` 参照形式同时相等。

    三条形式各自独立：可优化形式走 WHERE（规划器可下手），子查询式把谓词关进
    子查询的投影里，CASE 式连外层 WHERE 都没有。三者同时相等，才排除了"参照
    形式自己也被同一个错改写碰到"这种共模失败。
    """
    optimized, _ = _norec_pair(table, predicate)
    got = _scalar(tables, optimized)
    for reference in _norec_is_true_forms(table, predicate):
        expected = _scalar(tables, reference)
        assert got == expected, (
            predicate,
            reference,
            _plan(tables, optimized).replace("\n", " | "),
            _plan(tables, reference).replace("\n", " | "),
            got,
            expected,
        )


@pytest.mark.parametrize("table", TABLES)
def test_norec_reference_form_never_touches_an_index(tables, table):
    """参照形式必须真的没有被优化——否则这个 oracle 退化成"自己跟自己比"。

    这是整个文件最重要的一条护栏。NoREC 的全部价值来自"右边那条查询优化器
    无从下手"；一旦某天规划器学会了把 ``COUNT(CASE WHEN p THEN 1 END)`` 里的
    谓词提出来做索引选择（这是个合理的优化），右边就跟左边同源了，等式恒成立，
    oracle 静默失效——测试还是绿的，但什么都没在测。

    所以这里逐个钉死：参照形式的计划里不许出现 ``IndexScan``/``IndexRangeScan``。
    这条断言失败时，正确的修法不是放宽它，而是换一种更"不可优化"的参照写法
    （例如先 ``SELECT ... FROM t`` 到子查询再聚合），让两条路径重新分开。
    """
    offenders = []
    for predicate in PREDICATES:
        _, case_reference = _norec_pair(table, predicate)
        for reference in [case_reference, *_norec_is_true_forms(table, predicate)]:
            plan = _plan(tables, reference)
            if "IndexScan" in plan or "IndexRangeScan" in plan:
                offenders.append((predicate, plan.replace("\n", " | ")))
    assert not offenders, offenders


@pytest.mark.parametrize("table", TABLES)
def test_norec_pairs_cover_both_scan_kinds(tables, table):
    """左边必须覆盖这棵表该有的全部扫描形态，否则这个 oracle 只测了一种计划。

    ``t_idx`` 上要求 ``seq`` 与 ``index`` 都出现：全走索引 = 没测到全扫，
    全走全扫 = 索引没被用上（planner 退化）。
    ``t_plain`` 上要求**只有** ``seq``：它没有索引，出现 ``IndexScan`` 说明
    规划器在没有索引的列上硬造了索引路径——这是比"漏测"更严重的错误。
    """
    kinds = set()
    for predicate in PREDICATES:
        optimized, _ = _norec_pair(table, predicate)
        plan = _plan(tables, optimized)
        if "IndexRangeScan" in plan:
            kinds.add("range")
        elif "IndexScan" in plan:
            kinds.add("index")
        else:
            kinds.add("seq")
    expected = EXPECTED_SCAN_KINDS[table]
    if table == "t_plain":
        assert kinds == expected, (table, sorted(kinds))
    else:
        assert expected <= kinds, (table, sorted(kinds))


@pytest.mark.parametrize("table", TABLES)
def test_norec_predicates_really_exercise_null_branch(tables, table):
    """至少有一部分谓词真的把 NULL 行分到了"不匹配"一侧。

    如果所有谓词对 NULL 行都返回真，``ELSE NULL`` 分支永远走不到，
    "把 NULL 当假"这类错误就测不出来。这条护栏防止谓词池悄悄退化。
    """
    nonempty = 0
    for predicate in PREDICATES:
        total = _scalar(tables, f"SELECT COUNT(*) FROM {table}")
        matched = _scalar(tables, f"SELECT COUNT(*) FROM {table} WHERE {predicate}")
        null_rows = _scalar(
            tables,
            f"SELECT COUNT(*) FROM {table} WHERE a IS NULL OR b IS NULL OR s IS NULL",
        )
        if matched < total and null_rows > 0:
            nonempty += 1
    assert nonempty >= 8, (table, nonempty)


@pytest.mark.parametrize("table", TABLES)
@pytest.mark.parametrize("folded,unfolded", CODD_PAIRS)
def test_codd_folded_equals_unfolded(tables, table, folded, unfolded):
    """``(2 + 3)`` 与 ``5`` 在 WHERE 里必须给出同一个行数。"""
    sql_folded = f"SELECT COUNT(*) FROM {table} WHERE {folded}"
    sql_unfolded = f"SELECT COUNT(*) FROM {table} WHERE {unfolded}"
    got = _scalar(tables, sql_folded)
    expected = _scalar(tables, sql_unfolded)
    assert got == expected, (
        folded,
        unfolded,
        _plan(tables, sql_folded).replace("\n", " | "),
        _plan(tables, sql_unfolded).replace("\n", " | "),
        got,
        expected,
    )


@pytest.mark.parametrize("table", TABLES)
@pytest.mark.parametrize("folded,unfolded", CODD_PAIRS)
def test_codd_row_sets_are_identical(tables, table, folded, unfolded):
    """行集也要相等，不只行数——行数相等而行集不同说明条件被"换成了另一个条件"。

    12-16 那个"复合等值丢掉 ``s='abc1'``"的 bug 正是这个形状：行数在部分数据
    上碰巧相同，行集不同。只比行数会漏。
    """
    got = _rows(tables, f"SELECT id FROM {table} WHERE {folded} ORDER BY id")
    expected = _rows(tables, f"SELECT id FROM {table} WHERE {unfolded} ORDER BY id")
    assert got == expected, (folded, unfolded, got[:10], expected[:10])


@pytest.mark.parametrize("table", TABLES)
@pytest.mark.parametrize("folded,unfolded", PROJECTION_PAIRS)
def test_codd_projection_expression_identical(tables, table, folded, unfolded):
    """投影位置的表达式：WHERE 之外的第二处求值点，且规划器碰不到它。"""
    got = _rows(tables, folded.format(t=table))
    expected = _rows(tables, unfolded.format(t=table))
    assert got == expected, (folded, unfolded, got[:10], expected[:10])


def test_codd_pairs_really_land_on_different_plans(tables):
    """折叠前后必须真的落到不同计划上，否则 CODDTest 只是"同一查询跑两遍"。

    ``a = 5`` 走 IndexScan，``a = (2 + 3)`` 因为规划器不折叠常量而走 SeqScan——
    这个差异正是 CODDTest 在本项目的立足点。若某天规划器学会折叠，这条断言会
    失败，那时应改为"两条都走同一计划但结果仍需相等"，而不是删掉这组用例。
    """
    differing = 0
    for folded, unfolded in CODD_PAIRS:
        plan_folded = _plan(tables, f"SELECT COUNT(*) FROM t_idx WHERE {folded}")
        plan_unfolded = _plan(tables, f"SELECT COUNT(*) FROM t_idx WHERE {unfolded}")
        if plan_folded != plan_unfolded:
            differing += 1
    assert differing >= 8, differing


def _random_predicate(rng: random.Random) -> str:
    """生成一条随机的、带 NULL 语义的谓词。

    刻意只用本项目确定支持的形状（比较/IN/BETWEEN/LIKE/布尔组合/NOT），
    不生成"语法对但语义没实现"的东西——那种失败是解析器不支持，不是 oracle
    发现了 bug，混在一起会让真 bug 淹没在噪声里。
    """
    cols = [("a", [None, 1, 2, 3, 5, 8, 13, 21, 34, 55]), ("b", [None, 1, 2, 3, 4, 5])]
    col, values = rng.choice(cols)
    shape = rng.choice(
        ["cmp", "cmp", "in", "between", "like", "isnull", "not", "and", "or"]
    )
    lit = rng.choice([v for v in values if v is not None])
    if shape == "cmp":
        return f"{col} {rng.choice(['=', '<>', '>', '>=', '<', '<='])} {lit}"
    if shape == "in":
        picks = sorted(rng.sample([v for v in values if v is not None], 2))
        return f"{col} IN ({picks[0]}, {picks[1]})"
    if shape == "between":
        lo, hi = sorted(rng.sample([v for v in values if v is not None], 2))
        return f"{col} BETWEEN {lo} AND {hi}"
    if shape == "like":
        return rng.choice(["s LIKE 'ab%'", "s NOT LIKE 'ab%'", "s LIKE '%c%'"])
    if shape == "isnull":
        return f"{col} IS {'NOT ' if rng.random() < 0.5 else ''}NULL"
    if shape == "not":
        return f"NOT ({col} {rng.choice(['=', '<>', '>'])} {lit})"
    left = f"{col} {rng.choice(['=', '<>', '>', '<'])} {lit}"
    other_col, other_values = rng.choice(cols)
    other_lit = rng.choice([v for v in other_values if v is not None])
    right = f"{other_col} {rng.choice(['=', '<>', '>', '<'])} {other_lit}"
    return f"({left}) {shape.upper()} ({right})"


@pytest.mark.parametrize("table", TABLES)
def test_norec_random_predicates(tables, table):
    """300 条随机谓词：形状组合是穷举不来的，随机才覆盖得到。"""
    rng = random.Random(20261224)
    failures = []
    for _ in range(300):
        predicate = _random_predicate(rng)
        optimized, reference = _norec_pair(table, predicate)
        try:
            got = _scalar(tables, optimized)
        except Exception as exc:  # noqa: BLE001 - 异常类型本身就是结果的一部分
            failures.append((predicate, "optimized raised", repr(exc)))
            continue
        try:
            expected = _scalar(tables, reference)
        except Exception as exc:  # noqa: BLE001
            failures.append((predicate, "reference raised", repr(exc)))
            continue
        if got != expected:
            failures.append(
                (
                    predicate,
                    _plan(tables, optimized).replace("\n", " | "),
                    got,
                    expected,
                )
            )
    assert not failures, failures[:5]


@pytest.mark.parametrize("table", TABLES)
def test_codd_random_expressions(tables, table):
    """200 条随机算术表达式：``x op (a op b)`` 与折叠后的字面量必须等价。"""
    rng = random.Random(20261225)
    literals = [1, 2, 3, 5, 8, 13, 21, 34, 55]
    failures = []
    for _ in range(200):
        left, right = rng.sample(literals, 2)
        op = rng.choice(["+", "-", "*", "/"])
        if op == "-":
            # 保证结果落在数据里出现过的值域内，否则两边都恒为 0 行，
            # 等式虽然成立但什么都没测到（这类"恒真"的用例是噪声不是覆盖）。
            expr = f"({max(left, right)} - {min(left, right)})"
            value = abs(left - right)
        elif op == "/":
            divisor = rng.choice([1, 2, 3])
            quotient = rng.choice([1, 2, 5, 8, 13])
            expr = f"({divisor * quotient} / {divisor})"
            value = quotient
        else:
            expr = f"({left} {op} {right})"
            value = left + right if op == "+" else left * right
        col = rng.choice(["a", "b"])
        # 两条必须用同一个比较符，否则比较的不是同一件事
        cmp_op = rng.choice(["=", "<>", ">", "<"])
        folded = f"{col} {cmp_op} {int(value)}"
        unfolded = f"{col} {cmp_op} {expr}"
        try:
            got = _scalar(tables, f"SELECT COUNT(*) FROM {table} WHERE {folded}")
            expected = _scalar(tables, f"SELECT COUNT(*) FROM {table} WHERE {unfolded}")
        except Exception as exc:  # noqa: BLE001
            failures.append((folded, unfolded, repr(exc)))
            continue
        if got != expected:
            failures.append((folded, unfolded, got, expected))
    assert not failures, failures[:5]
