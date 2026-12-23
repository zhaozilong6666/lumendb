"""随机查询差分 oracle：Python 参照模型 vs 规划器，守住"优化改写不改语义"。

与已有 oracle 的分工：

* ``test_order_correctness_diff`` 比的是"有索引表 vs 无索引表"，两条路径
  共用同一个 binder；若 binder 对某一形状两边都推错，它抓不到。
* 本文件直接把查询语义在 Python 里按 SQL 三值逻辑重算一遍，再与 LumenDB
  结果逐项对照。覆盖 WHERE（含 NULL、OR、IN、LIKE、BETWEEN）× ORDER BY /
  DISTINCT / GROUP BY / LIMIT 的组合，固定种子可复现，约 600 组、秒级。

判据：无 GROUP BY 时按 id 排序后的全行集合必须相同；带 ORDER BY 时排序键
序列也必须相同；带 LIMIT/OFFSET 时显式追加 ``id`` 破并，逐行比较。
"""

from __future__ import annotations

import random

import pytest

from lumendb.engine.database import Database


INT_VALUES = [None, 1, 2, 3, 5, 8, 13, 21, 34, 55]
STR_VALUES = [None, "ab", "abc1", "abc2", "abc9", "abd", "bcd", "ABCD"]


def _sql_and_or_not(parts, op: str):
    sqls = [p[0] for p in parts]
    fns = [p[1] for p in parts]
    if op == "AND":
        def _and(r):
            vals = [f(r) for f in fns]
            return (
                False
                if any(v is False for v in vals)
                else None
                if any(v is None for v in vals)
                else True
            )
        return "(" + " AND ".join(sqls) + ")", _and
    if op == "OR":
        def _or(r):
            vals = [f(r) for f in fns]
            return (
                True
                if any(v is True for v in vals)
                else None
                if any(v is None for v in vals)
                else False
            )
        return "(" + " OR ".join(sqls) + ")", _or
    f = fns[0]
    return "(NOT " + sqls[0] + ")", (lambda r: None if f(r) is None else not f(r))


def _atom(rng: random.Random):
    """生成一个原子谓词：(SQL 文本, 逐行求值函数)。"""
    col = rng.choice(["a", "b", "s"])
    if col == "s":
        lit = rng.choice([v for v in STR_VALUES if v is not None])
        kind = rng.choice(["=", "<>", "LIKE", "IN", "IS NULL", "IS NOT NULL"])
        if kind == "IS NULL":
            return "s IS NULL", lambda r: True if r[3] is None else False
        if kind == "IS NOT NULL":
            return "s IS NOT NULL", lambda r: False if r[3] is None else True
        if kind == "LIKE":
            pattern = rng.choice(["abc%", "%bc%", "a%", "ABCD", "abc_"])
            import re

            rx = re.compile(
                "^" + re.escape(pattern).replace("%", ".*").replace("_", ".") + "$",
                re.DOTALL,
            )

            def _like(r):
                v = r[3]
                return None if v is None else rx.fullmatch(v) is not None

            return f"s LIKE '{pattern}'", _like
        if kind == "IN":
            lits = rng.sample([v for v in STR_VALUES if v is not None], 2)
            sql = "s IN (" + ", ".join(f"'{v}'" for v in lits) + ")"
            return sql, lambda r: None if r[3] is None else r[3] in lits
        sql = f"s {kind} '{lit}'"

        def _str_cmp(r):
            v = r[3]
            if v is None:
                return None
            return v == lit if kind == "=" else v != lit

        return sql, _str_cmp

    idx = 1 if col == "a" else 2
    lit = rng.choice([v for v in INT_VALUES if v is not None])
    kind = rng.choice(
        ["=", "<>", ">", "<", ">=", "<=", "BETWEEN", "IN", "IS NULL", "IS NOT NULL"]
    )
    if kind == "IS NULL":
        return f"{col} IS NULL", lambda r, i=idx: True if r[i] is None else False
    if kind == "IS NOT NULL":
        return f"{col} IS NOT NULL", lambda r, i=idx: False if r[i] is None else True
    if kind == "BETWEEN":
        lo, hi = sorted(rng.sample([v for v in INT_VALUES if v is not None], 2))
        return f"{col} BETWEEN {lo} AND {hi}", (
            lambda r, i=idx, lo=lo, hi=hi: (
                None if r[i] is None else lo <= r[i] <= hi
            )
        )
    if kind == "IN":
        lits = rng.sample([v for v in INT_VALUES if v is not None], 3)
        sql = f"{col} IN (" + ", ".join(map(str, lits)) + ")"
        return sql, lambda r, i=idx, s=set(lits): None if r[i] is None else r[i] in s

    ops = {
        "=": lambda v, k: v == k,
        "<>": lambda v, k: v != k,
        ">": lambda v, k: v > k,
        "<": lambda v, k: v < k,
        ">=": lambda v, k: v >= k,
        "<=": lambda v, k: v <= k,
    }
    return f"{col} {kind} {lit}", (
        lambda r, i=idx, k=lit, f=ops[kind]: None if r[i] is None else f(r[i], k)
    )


def _where(rng: random.Random):
    """生成 WHERE 谓词：单原子、AND/OR 组合或 NOT。"""
    a = _atom(rng)
    if rng.random() < 0.35:
        return a
    b = _atom(rng)
    op = rng.choice(["AND", "OR", "NOT"])
    if op == "NOT":
        return _sql_and_or_not([a], "NOT")
    return _sql_and_or_not([a, b], op)


def _python_run(rows: list[tuple], spec: dict) -> list[tuple]:
    pred = spec["where"]
    filtered = [r for r in rows if pred(r) is True]
    if spec["group"] is not None:
        idx = spec["group"]
        groups: dict = {}
        for r in filtered:
            groups.setdefault(r[idx], []).append(r)
        result = []
        for k, grp in groups.items():
            vals = [r[1] for r in grp if r[1] is not None]
            result.append(
                (
                    k,
                    len(grp),
                    sum(vals) if vals else None,
                    min(vals) if vals else None,
                )
            )
        return sorted(result, key=lambda r: (r[0] is not None, r[0]))

    if spec["distinct"]:
        seen, uniq = set(), []
        for r in filtered:
            key = (r[1], r[2])
            if key not in seen:
                seen.add(key)
                uniq.append(r)
        uniq.sort(key=lambda r: ((r[1] is None, r[1] or 0), (r[2] is None, r[2] or 0)))
        return [(r[1], r[2]) for r in uniq]

    keys = spec["order"] + [(0, False)]
    # 默认 NULL 规则：ASC 最后 / DESC 最前，等价于 NULL 排位恒为 1 再按方向反转
    for idx, desc in reversed(keys):
        filtered.sort(
            key=lambda r, i=idx: (
                1 if r[i] is None else 0,
                r[i] if r[i] is not None else 0,
            ),
            reverse=desc,
        )
    if spec["limit"] is not None:
        off = spec["offset"]
        filtered = filtered[off : off + spec["limit"]]
    return filtered


def _sql_run(db: Database, spec: dict) -> list[tuple]:
    sql = spec["sql"]
    return [tuple(r) for r in db.execute_one(sql).rows]


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    root = tmp_path_factory.mktemp("fuzz_oracle")
    database = Database(root / "fuzz")
    rng = random.Random(20261223)
    try:
        database.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
        rows = []
        for i in range(1, 101):
            a = rng.choice(INT_VALUES)
            b = rng.choice([None, 1, 2, 3, 5])
            s = rng.choice(STR_VALUES)
            rows.append(
                f"({i}, {'NULL' if a is None else a}, "
                f"{'NULL' if b is None else b}, "
                f"{'NULL' if s is None else repr(s)})"
            )
        for r in rows:
            database.execute_one("INSERT INTO t VALUES " + r)
        database.execute_one("CREATE INDEX ix_a ON t (a)")
        database.execute_one("CREATE INDEX ix_ab ON t (a, b)")
        database.execute_one("CREATE INDEX ix_s ON t (s)")
        database.execute_one("ANALYZE t")
        yield database
    finally:
        database.close()


def test_fuzz_oracle_matches_reference(db: Database):
    """固定种子生成 600 组 WHERE × 形状查询，逐项对照 Python 参照模型。"""
    rng = random.Random(20261223)
    pairs = [(r[0], r[1], r[2], r[3]) for r in db.execute_one("SELECT * FROM t ORDER BY id").rows]
    failures = []
    for n in range(600):
        where_sql, where_fn = _where(rng)
        kind = rng.choice(["plain", "order", "order", "distinct", "group", "limit"])
        spec: dict = {"where": where_fn}
        if kind == "group":
            group = rng.choice([1, 2, 3])
            gcol = ("a", "b", "s")[group - 1]
            spec["group"] = group
            spec["order_keys"] = []
            spec["sql"] = (
                f"SELECT {gcol}, COUNT(*), SUM(a), MIN(a) FROM t "
                f"WHERE {where_sql} GROUP BY {gcol}"
            )
        elif kind == "distinct":
            spec["group"] = None
            spec["distinct"] = True
            spec["order"] = []
            spec["order_keys"] = []
            spec["limit"] = None
            spec["offset"] = 0
            spec["sql"] = (
                f"SELECT DISTINCT a, b FROM t WHERE {where_sql} ORDER BY a, b"
            )
        else:
            spec["group"] = None
            spec["distinct"] = False
            spec["limit"] = None
            spec["offset"] = 0
            spec["order_keys"] = []
            choice = rng.choice(
                [("a", 1), ("b", 2), ("s", 3), ("id", 0)]
            )
            if kind == "order":
                choice2 = rng.choice([("a", 1), ("b", 2), ("id", 0)])
                order_keys = [(choice[1], rng.choice([False, True])), (choice2[1], rng.choice([False, True]))]
                order_sql = ", ".join(
                    f"{('id', 'a', 'b', 's')[i]} {'DESC' if d else 'ASC'}"
                    for i, d in order_keys
                )
            else:
                order_keys = [(choice[1], rng.choice([False, True]))]
                order_sql = f"{choice[0]} {'DESC' if order_keys[0][1] else 'ASC'}"
            if kind == "limit":
                order_keys.append((0, False))
                order_sql += ", id ASC"
                spec["limit"] = rng.randint(1, 8)
                spec["offset"] = rng.randint(0, 5)
            spec["order_keys"] = order_keys
            spec["order"] = order_keys
            tail = f" ORDER BY {order_sql}"
            if spec["limit"] is not None:
                tail += f" LIMIT {spec['limit']} OFFSET {spec['offset']}"
            spec["sql"] = f"SELECT id, a, b, s FROM t WHERE {where_sql}{tail}"

        expected = _python_run(pairs, spec)
        got = _sql_run(db, spec)
        if spec["group"] is not None:
            # GROUP BY 无 ORDER BY 时行序未定义，按分组键归一化后比较
            norm = lambda rows: sorted(
                rows, key=lambda r: (r[0] is None, r[0] if r[0] is not None else 0)
            )
            got, expected = norm(got), norm(expected)
        elif spec["limit"] is None and spec["order_keys"]:
            # 并列键上的行序未定义：只比较排序键序列 + 按 id 排序后的内容集合
            canon = lambda r: tuple(
                (v is None, v if v is not None else 0)
                for i, _ in spec["order_keys"]
                for v in (r[i],)
            )
            key_seq = lambda rows: [canon(r) for r in rows]
            by_id = lambda rows: sorted(rows, key=lambda r: r[0])
            mismatch = key_seq(got) != key_seq(expected) or by_id(got) != by_id(expected)
            if mismatch:
                failures.append((n, spec["sql"], expected[:5], got[:5]))
            continue
        elif spec["limit"] is None and spec["distinct"]:
            c = lambda rows: sorted(
                rows, key=lambda r: tuple((v is None, v if v is not None else 0) for v in r)
            )
            got, expected = c(got), c(expected)
        elif spec["limit"] is None:
            got, expected = sorted(got, key=lambda r: r[0]), sorted(expected, key=lambda r: r[0])
        if got != expected:
            failures.append((n, spec["sql"], expected[:5], got[:5]))
        if len(failures) >= 5:
            break
    assert not failures, "差分 fuzz 不一致：\n" + "\n".join(
        f"#{n} {sql}\n  expected={e}\n  got={g}\n  only_expected={list(set(e) - set(g))[:3]}\n  only_got={list(set(g) - set(e))[:3]}"
        for n, sql, e, g in failures
    )
