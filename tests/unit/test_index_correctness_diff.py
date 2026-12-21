"""索引路径正确性差分：有索引表 vs 只主键表的查询结果必须逐行一致。

planner 为每条 WHERE 形状选择不同索引路径（等值 lookup / IN 点查 / OR 等值 /
复合等值 / 复合前缀范围 / LIKE 前缀 / 同列多范围合并）。这些路径一旦"接受"
了某个谓词却执行得不够严，就会静默漏行或多行——上一轮的 OR 非等值误判就是
这样抓到的。这里用随机数据 + 谓词矩阵做差分：同一份数据放进两张表，一张建
满索引，一张只有主键（必然全表扫描 + Filter），同一谓词的结果必须相同。

行序在索引路径与全表扫描下可能不同，结果统一按 tuple 排序后比较。
"""

from __future__ import annotations

import random

import pytest

from lumendb.engine.database import Database


def _rows(db: Database, sql: str) -> list[tuple]:
    return sorted(tuple(r) for r in db.execute_one(sql).rows)


@pytest.fixture(scope="module")
def pair(tmp_path_factory):
    """t_idx 建满索引；t_plain 只有主键 id，a/b/s 上无二级索引。"""
    root = tmp_path_factory.mktemp("index_diff")
    db = Database(root / "diff")
    rng = random.Random(20261217)
    try:
        db.execute_one("CREATE TABLE t_idx (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
        db.execute_one("CREATE TABLE t_plain (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
        rows = []
        for i in range(1, 151):
            a = rng.choice([None, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89])
            b = rng.randint(1, 7)
            s = rng.choice(
                [None, "ab", "abc1", "abc2", "abc9", "abd", "bcd", "ABCD", "abc"]
            )
            if a is None:
                av = "NULL"
            else:
                av = str(a)
            if s is None:
                sv = "NULL"
            else:
                sv = "'" + s + "'"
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


# 每条谓词模板用 {t} 占位表名；同一模板分别跑有索引/无索引表。
PREDICATES = [
    # 等值 lookup
    "a = 5",
    "a = 999",
    "a = 5 AND b = 3",          # 复合等值
    "a = 5 AND b > 3",          # 复合前缀范围
    "a IS NULL",
    # IN 点查（含重复值、NULL）
    "a IN (5, 8, 13)",
    "a IN (5, 5, 8)",
    "a IN (1, 2, 3, 5, 8, 13, 21, 34, 55, 89)",
    # OR 等值链
    "a = 5 OR a = 8",
    "a = 5 OR a = 8 OR a = 13",
    "a = 5 OR b = 3",           # 异列 OR，应退回
    # OR 非等值（上一轮误判的回归）
    "a > 50 OR a < 5",
    "a >= 21 AND a <= 55",
    "a > 5 OR a < 5",
    # 同列范围合并
    "a > 2 AND a < 30",
    "a >= 5 AND a <= 8 AND a > 5",
    "a > 2 AND a < 30 AND b = 3",  # 混异列，范围部分退守
    "a > 30 AND a < 5",            # 矛盾区间
    # LIKE 前缀
    "s LIKE 'abc%'",
    "s LIKE 'ab%'",
    "s LIKE 'ABCD%'",
    "s LIKE '%bc'",                # 中间通配，退回
    "s LIKE 'abc_'",               # 单字符通配，退回
    # 边界：BETWEEN / NOT / 混入
    "a BETWEEN 5 AND 21",
    "a NOT BETWEEN 5 AND 21",
    "a <> 5",
    "a = 5 AND s LIKE 'abc%'",
    # 更大/更刁钻的边界
    "a IN (1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233)",
    "a = 1 OR a = 2 OR a = 3 OR a = 5",
    "(a = 5 OR a = 8) AND b = 3",
    "a >= 1 AND a <= 100 AND b > 3",
    "s LIKE 'ab%' AND a = 5",
    "s LIKE 'ABCD%'",              # 大小写敏感，不应命中小写 abc 组
    "a > -1",                       # 负数边界（全部非 NULL 行）
    "a <> 5 AND a <> 8",
    "a > 2 AND a < 30 AND a <> 5",
    # 复合索引 (a,b) 之外的第三等值列：lookup 不挂 Filter，必须不漏该条件
    "a = 1 AND b = 2 AND s = 'abc1'",
    "a = 5 AND b = 3 AND s = 'bcd'",
]


def test_diff_exercises_index_paths(pair):
    """差分矩阵必须真的触发 IndexScan 与 IndexRangeScan，否则形同虚设。"""
    seen = set()
    for pred in PREDICATES:
        plan = "\n".join(
            row[0]
            for row in pair.execute_one(
                "EXPLAIN SELECT id FROM t_idx WHERE " + pred
            ).rows
        )
        if "IndexScan t_idx" in plan:
            seen.add("IndexScan")
        if "IndexRangeScan t_idx" in plan:
            seen.add("IndexRangeScan")
    assert {"IndexScan", "IndexRangeScan"} <= seen, seen


@pytest.mark.parametrize("pred", PREDICATES)
def test_index_path_matches_full_scan(pair, pred):
    sql_idx = f"SELECT id FROM t_idx WHERE {pred}"
    sql_plain = f"SELECT id FROM t_plain WHERE {pred}"
    got = _rows(pair, sql_idx)
    expected = _rows(pair, sql_plain)
    assert got == expected, (pred, got[:5], expected[:5])


def _random_predicate(rng: random.Random) -> str:
    """随机生成一个语义明确的 WHERE 谓词（数值列比较 / IN / 字符串 LIKE）。"""
    nums = [1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 0, 999]
    cmp_ops = ["=", "<>", ">", ">=", "<", "<="]

    def leaf() -> str:
        kind = rng.randrange(7)
        if kind == 0:
            return f"a {rng.choice(cmp_ops)} {rng.choice(nums)}"
        if kind == 1:
            return f"b {rng.choice(cmp_ops)} {rng.choice(nums)}"
        if kind == 2:
            vals = rng.sample(nums, rng.randint(1, 4))
            return f"a IN ({', '.join(map(str, vals))})"
        if kind == 3:
            vals = rng.sample(nums, rng.randint(1, 3))
            return f"b IN ({', '.join(map(str, vals))})"
        if kind == 4:
            return "s LIKE '" + rng.choice(["ab", "abc", "abcd", "b", "A", "xyz"]) + "%'"
        if kind == 5:
            return f"a = {rng.choice(nums)} AND b {rng.choice(cmp_ops)} {rng.choice(nums)}"
        return f"a {rng.choice(cmp_ops)} {rng.choice(nums)} AND a {rng.choice(cmp_ops)} {rng.choice(nums)}"

    n = rng.randint(1, 3)
    pred = leaf()
    for _ in range(n - 1):
        pred += " " + rng.choice(["AND", "OR"]) + " " + leaf()
    return pred


def test_random_predicates_match_full_scan(pair):
    """随机谓词差分：索引路径与全表扫描结果必须逐行一致。"""
    rng = random.Random(20261218)
    for i in range(400):
        pred = _random_predicate(rng)
        got = _rows(pair, "SELECT id FROM t_idx WHERE " + pred)
        expected = _rows(pair, "SELECT id FROM t_plain WHERE " + pred)
        assert got == expected, (i, pred, got[:5], expected[:5])


def test_type_mismatch_is_not_masked_by_index(tmp_path):
    """lookup 分支不调用 compile，必须自己挡住类型不符的字面量。

    否则 ``flag = 1`` 在 BOOLEAN 列上走索引会成功返回行，而全表扫描路径的
    ``_binary`` 会抛 TypeMismatchError——同一谓词因是否走索引而语义不同。
    """
    db = Database(tmp_path / "type_diff")
    try:
        db.execute_one("CREATE TABLE t_idx (id INT PRIMARY KEY, flag BOOLEAN)")
        db.execute_one("CREATE TABLE t_plain (id INT PRIMARY KEY, flag BOOLEAN)")
        for i, v in enumerate([True, False, True]):
            db.execute_one(f"INSERT INTO t_idx VALUES ({i}, {v})")
            db.execute_one(f"INSERT INTO t_plain VALUES ({i}, {v})")
        db.execute_one("CREATE INDEX ix_flag ON t_idx (flag)")

        from lumendb.errors import TypeMismatchError

        with pytest.raises(TypeMismatchError):
            db.execute_one("SELECT id FROM t_idx WHERE flag = 1")
        with pytest.raises(TypeMismatchError):
            db.execute_one("SELECT id FROM t_plain WHERE flag = 1")
        # 类型正确的查询不受影响
        assert _rows(db, "SELECT id FROM t_idx WHERE flag = TRUE") == [(0,), (2,)]

        # IN/BETWEEN 的宽松类型处理是 SQL 层既有语义（BOOLEAN 当 0/1 比较），
        # 索引路径与全表扫描必须一致——都能返回行，而不是一方报错。
        for pred in ["flag IN (1)", "flag BETWEEN 0 AND 1"]:
            with_idx = _rows(db, "SELECT id FROM t_idx WHERE " + pred)
            with_scan = _rows(db, "SELECT id FROM t_plain WHERE " + pred)
            assert with_idx == with_scan, (pred, with_idx, with_scan)
    finally:
        db.close()


# ---------------------------------------------------------------------------
# bitemporal 有效时间谓词 × 索引路径差分
#
# ``FOR VALID_TIME AS OF`` 编译成普通谓词（valid_from <= t AND valid_to > t），
# 由外层 Filter 复核；索引识别器只看用户原始 WHERE。若索引命中后的 Filter
# 漏掉有效时间谓词（只复核残余 WHERE），索引表就会多返回"索引命中但不在有效
# 区间"的行，而全表扫描表正确——差分必然抓到。这正是 lookup 家族补残余 Filter
# 那条不变量在有效时间维度上的延伸。
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def bitemporal_pair(tmp_path_factory):
    """bt_idx 建满索引；bt_plain 只有主键。两表带有效时间列且数据相同。"""
    root = tmp_path_factory.mktemp("bitemporal_index_diff")
    db = Database(root / "diff")
    rng = random.Random(20261221)
    try:
        for t in ("bt_idx", "bt_plain"):
            db.execute_one(
                f"CREATE TABLE {t} (id INT PRIMARY KEY, a INT, b INT, s TEXT, "
                "valid_from BIGINT, valid_to BIGINT)"
            )
        rows = []
        for i in range(1, 151):
            a = rng.choice([None, 1, 2, 3, 5, 8, 13, 21, 34])
            b = rng.randint(1, 5)
            s = rng.choice([None, "ab", "abc1", "abc2", "bcd", "ABCD"])
            vf = rng.choice([0, 1_000_000, 1_500_000, 2_000_000])
            vt = vf + rng.choice([500_000, 1_000_000, 2_000_000])

            def lit(v):
                if v is None:
                    return "NULL"
                return "'" + v + "'" if isinstance(v, str) else str(v)

            rows.append(f"({i}, {lit(a)}, {b}, {lit(s)}, {vf}, {vt})")
        for r in rows:
            db.execute_one("INSERT INTO bt_idx VALUES " + r)
            db.execute_one("INSERT INTO bt_plain VALUES " + r)
        db.execute_one("CREATE INDEX ix_a ON bt_idx (a)")
        db.execute_one("CREATE INDEX ix_ab ON bt_idx (a, b)")
        db.execute_one("CREATE INDEX ix_s ON bt_idx (s)")
        db.execute_one("ANALYZE bt_idx")
        db.execute_one("ANALYZE bt_plain")
        yield db
    finally:
        db.close()


VALID_TIMES = [
    "1970-01-01 00:00:00.5",
    "1970-01-01 00:00:01.2",
    "1970-01-01 00:00:01.8",
    "1970-01-01 00:00:02.5",
    "1970-01-01 00:00:04",
]

# 覆盖 lookup / IN / 复合等值 / 复合前缀范围 / OR 等值 / LIKE / range，
# 外加"只有有效时间谓词"这一无索引基线。
BITEMPORAL_PREDICATES = [
    "",
    "a = 5",
    "a IN (5, 8, 13)",
    "a = 5 AND b = 3",
    "a > 2 AND a < 30",
    "a = 5 OR a = 8",
    "s LIKE 'abc%'",
    "a = 1 AND b = 2 AND s = 'abc1'",
]


def test_bitemporal_diff_exercises_index(bitemporal_pair):
    """护栏：带有效时间的查询必须真的走索引，否则差分形同虚设。"""
    seen = set()
    for pred in BITEMPORAL_PREDICATES:
        if not pred:
            continue
        plan = "\n".join(
            row[0]
            for row in bitemporal_pair.execute_one(
                "EXPLAIN SELECT id FROM bt_idx FOR VALID_TIME AS OF "
                "'1970-01-01 00:00:01.2' WHERE " + pred
            ).rows
        )
        if "IndexScan bt_idx" in plan:
            seen.add("IndexScan")
        if "IndexRangeScan bt_idx" in plan:
            seen.add("IndexRangeScan")
    assert {"IndexScan", "IndexRangeScan"} <= seen, seen


@pytest.mark.parametrize("tm", VALID_TIMES)
@pytest.mark.parametrize("pred", BITEMPORAL_PREDICATES)
def test_bitemporal_index_matches_full_scan(bitemporal_pair, tm, pred):
    """有效时间 × WHERE 谓词矩阵：索引路径与全表扫描逐行一致。"""
    where = (" WHERE " + pred) if pred else ""
    sql_idx = f"SELECT id FROM bt_idx FOR VALID_TIME AS OF '{tm}'{where}"
    sql_plain = f"SELECT id FROM bt_plain FOR VALID_TIME AS OF '{tm}'{where}"
    got = _rows(bitemporal_pair, sql_idx)
    expected = _rows(bitemporal_pair, sql_plain)
    assert got == expected, (tm, pred, got[:5], expected[:5])


def test_bitemporal_error_propagates_through_index(bitemporal_pair):
    """有效时间列缺失时，索引路径与否都必须同样报错，不能被索引掩盖。

    ``a = 5`` 会命中 ix_a；若索引路径跳过有效时间谓词的编译，错误就会被
    静默吞掉。两表都必须因缺 valid_from 列而报 BinderError。
    """
    from lumendb.errors import BinderError

    db = bitemporal_pair
    db.execute_one("CREATE TABLE no_vt_idx (id INT PRIMARY KEY, a INT)")
    db.execute_one("CREATE TABLE no_vt_plain (id INT PRIMARY KEY, a INT)")
    for i, a in enumerate([1, 2, 3, 5, 8] * 4, 1):
        db.execute_one(f"INSERT INTO no_vt_idx VALUES ({i}, {a})")
        db.execute_one(f"INSERT INTO no_vt_plain VALUES ({i}, {a})")
    db.execute_one("CREATE INDEX ix_nv_a ON no_vt_idx (a)")
    db.execute_one("ANALYZE no_vt_idx")
    for t in ("no_vt_idx", "no_vt_plain"):
        with pytest.raises(BinderError):
            db.execute_one(
                f"SELECT id FROM {t} FOR VALID_TIME AS OF '1970-01-01 00:00:01' "
                "WHERE a = 5"
            )
