"""覆盖反馈驱动的 SQL 语法规则模糊测试（SQUIRREL / Parser Knows Best 映射）。

与 ``test_query_fuzz_oracle``（固定模板 + 固定种子）不同，本 oracle 把查询
拆成一组可变异的语法规则选择（WHERE 原子、连接词、SELECT 形状、ORDER BY、
LIMIT），用 ``sys.settrace`` 采集 ``lumendb/plan/binder.py`` 的真实行覆盖作为
灰盒反馈：只有触发了新规划器代码行的变异才留作下一代种子。

同一条生成查询在「索引全开」与「索引路径全关」两个库上做计划差分，结果与
错误类型必须一致；因此本 oracle 同时验覆盖增长（能否触达新规则）与语义等价
（新规则有没有引入静默错结果）。

参考：Zhong et al., SQUIRREL (CCS'20)；Liang & Hu, Parser Knows Best
(arXiv:2503.03893) 的覆盖率引导语法规则遍历。
"""

from __future__ import annotations

import random
import sys

import pytest

from lumendb.engine.database import Database
from lumendb.plan import binder as binder_module
from lumendb.plan.binder import Binder

INDEX_PATHS = (
    "_try_index_lookup",
    "_try_index_in",
    "_try_composite_lookup",
    "_try_index_range",
    "_try_composite_range",
    "_try_index_like",
)

BINDER_FILE = binder_module.__file__

NUMS = [1, 2, 3, 5, 8, 13, 21, 34, 55, 3, 3.0]
STRS = ["ab", "abc1", "abc2", "abc9", "abd", "bcd", "ABCD"]
LIKES = ["abc%", "%bc%", "a%", "abc_", "ABCD"]
ORDS = ["id", "a DESC, id", "a ASC, b DESC, id", "b, id", "s DESC, id", "a, b, s, id"]
SHAPES = ["plain"] * 6 + ["distinct", "group", "group_having"]
TAILS = ["order"] * 4 + ["order_limit", "order_offset"]


def _disable_index_paths(binder: Binder, names=INDEX_PATHS) -> None:
    for name in names:
        setattr(binder, name, lambda *args, **kwargs: None)


def _atom(rng: random.Random) -> str:
    kind = rng.choice(
        ["a_eq"] * 4 + ["a_cmp"] * 3 + ["a_in"] * 3 + ["a_between"] * 2
        + ["a_null", "b_eq", "b_null", "s_eq", "s_like"] * 2
        + ["s_in", "s_null", "not_null"]
    )
    if kind == "a_eq":
        return f"a {rng.choice(['=', '<>'])} {rng.choice(NUMS)}"
    if kind == "a_cmp":
        return f"a {rng.choice(['>', '>=', '<', '<='])} {rng.choice(NUMS)}"
    if kind == "a_between":
        return f"a BETWEEN {rng.choice(NUMS)} AND {rng.choice(NUMS)}"
    if kind == "a_in":
        items = ", ".join(str(rng.choice(NUMS)) for _ in range(rng.randint(1, 3)))
        return f"a IN ({items})"
    if kind == "a_null":
        return "a IS NULL" if rng.random() < 0.5 else "a IS NOT NULL"
    if kind == "b_eq":
        return f"b {rng.choice(['=', '>', '<'])} {rng.choice(NUMS)}"
    if kind == "b_null":
        return "b IS NULL" if rng.random() < 0.5 else "b IS NOT NULL"
    if kind == "s_eq":
        return f"s {rng.choice(['=', '<>', '>', '<'])} '{rng.choice(STRS)}'"
    if kind == "s_like":
        return f"s LIKE '{rng.choice(LIKES)}'"
    if kind == "s_in":
        items = ", ".join(f"'{rng.choice(STRS)}'" for _ in range(rng.randint(1, 3)))
        return f"s IN ({items})"
    if kind == "s_null":
        return "s IS NULL" if rng.random() < 0.5 else "s IS NOT NULL"
    return f"NOT (a {rng.choice(['=', '>', '<'])} {rng.choice(NUMS)})"


def _individual(rng: random.Random) -> dict:
    return {
        "atoms": tuple(_atom(rng) for _ in range(rng.choice([1, 1, 1, 2, 2, 3]))),
        "conj": rng.choice(["AND", "AND", "AND", "OR"]),
        "negate": rng.random() < 0.05,
        "shape": rng.choice(SHAPES),
        "ord": rng.choice(ORDS),
        "tail": rng.choice(TAILS),
        "limit": rng.randint(1, 8),
        "offset": rng.randint(0, 4),
    }


def _mutate(rng: random.Random, parent: dict) -> dict:
    child = dict(parent)
    key = rng.choice(tuple(parent))
    if key == "atoms":
        atoms = list(parent["atoms"])
        op = rng.choice(["replace", "add", "drop", "swap"])
        if op == "replace" and atoms:
            atoms[rng.randrange(len(atoms))] = _atom(rng)
        elif op == "add" and len(atoms) < 3:
            atoms.append(_atom(rng))
        elif op == "drop" and len(atoms) > 1:
            atoms.pop(rng.randrange(len(atoms)))
        elif len(atoms) >= 2:
            i, j = rng.sample(range(len(atoms)), 2)
            atoms[i], atoms[j] = atoms[j], atoms[i]
        child["atoms"] = tuple(atoms)
    elif key == "limit":
        child["limit"] = rng.randint(1, 8)
    elif key == "offset":
        child["offset"] = rng.randint(0, 4)
    else:
        child[key] = rng.choice(
            {"conj": ["AND", "OR"], "negate": [True, False], "shape": SHAPES,
             "ord": ORDS, "tail": TAILS}[key]
        )
    return child


def _render(ind: dict) -> str:
    where = f" {ind['conj']} ".join(f"({a})" for a in ind["atoms"])
    if ind["negate"]:
        where = f"NOT ({where})"
    shape = ind["shape"]
    if shape == "distinct":
        select, tail = "DISTINCT a, b", f"ORDER BY a, b, id LIMIT {ind['limit']}"
    elif shape in ("group", "group_having"):
        select = "a, COUNT(*), SUM(b)"
        tail = "GROUP BY a"
        if shape == "group_having":
            tail += f" HAVING COUNT(*) > {ind['limit'] % 3}"
        tail += " ORDER BY a"
    else:
        select = "id, a, b, s"
        tail = f"ORDER BY {ind['ord']}"
        if ind["tail"] in ("order_limit", "order_offset"):
            tail += f" LIMIT {ind['limit']}"
        if ind["tail"] == "order_offset":
            tail += f" OFFSET {ind['offset']}"
    return f"SELECT {select} FROM t WHERE {where} {tail}"


def _covered_lines(db: Database, sql: str) -> set[int]:
    lines: set[int] = set()
    original = sys.gettrace()

    def _global(frame, event, arg):
        if event == "call" and frame.f_code.co_filename == BINDER_FILE:
            return _local
        return None

    def _local(frame, event, arg):
        if event == "line":
            lines.add(frame.f_lineno)
        return _local

    try:
        sys.settrace(_global)
        db.execute_one("EXPLAIN " + sql)
    finally:
        sys.settrace(original)
    return lines


def _run(db: Database, sql: str):
    try:
        return ("ok", [tuple(r) for r in db.execute_one(sql).rows])
    except Exception as exc:
        return ("err", type(exc).__name__, str(exc))


@pytest.fixture
def dbs(tmp_path):
    dbs = []
    for suffix in ("full", "seq"):
        db = Database(tmp_path / f"cov_{suffix}", checkpoint_wal_bytes=0)
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
        for i in range(1, 31):
            a = None if i % 13 == 0 else (i % 9) * 3
            b = None if i % 11 == 0 else i % 4
            s = None if i % 17 == 0 else ["ab", "abc1", "abc2", "abc9", "abd", "bcd"][i % 6]
            nulls = ", ".join("NULL" if v is None else repr(v) for v in (i, a, b, s))
            db.execute_one(f"INSERT INTO t VALUES ({nulls})")
        db.execute_one("CREATE INDEX ix_a ON t (a)")
        db.execute_one("CREATE INDEX ix_ab ON t (a, b)")
        db.execute_one("CREATE INDEX ix_s ON t (s)")
        db.execute_one("ANALYZE t")
        dbs.append(db)
    yield dbs
    for db in dbs:
        db.close()


def test_coverage_guided_generation_differential(dbs, monkeypatch):
    """灰盒覆盖反馈驱动语法规则变异；每个新查询都要过索引/顺序计划差分。"""
    db_full, db_seq = dbs
    _disable_index_paths(db_seq.executor.binder)
    original_new_binder = db_seq.executor._new_binder

    def _new_seq_binder():
        binder = original_new_binder()
        _disable_index_paths(binder)
        return binder

    monkeypatch.setattr(db_seq.executor, "_new_binder", _new_seq_binder)

    rng = random.Random(20261224)
    covered: set[int] = set()
    corpus: list[tuple[dict, int]] = []  # (个体, 首次覆盖时新增行数)
    failures: list[tuple[str, object, object]] = []
    plan_diffs = 0
    budget = 120

    def _evaluate(ind: dict) -> int:
        nonlocal plan_diffs
        sql = _render(ind)
        new_lines = _covered_lines(db_full, sql) - covered
        covered.update(new_lines)
        full_explain = _run(db_full, "EXPLAIN " + sql)
        seq_explain = _run(db_seq, "EXPLAIN " + sql)
        if full_explain != seq_explain:
            plan_diffs += 1
        left, right = _run(db_full, sql), _run(db_seq, sql)
        if left != right:
            failures.append((sql, left, right))
        return len(new_lines)

    # 高质量种子（Sedar 思路）：覆盖单点/范围/IN/复合/OR 等值/LIKE 索引入口
    default = {
        "conj": "AND", "negate": False, "shape": "plain", "ord": "id",
        "tail": "order", "limit": 4, "offset": 0,
    }
    seeds = [
        {**default, "atoms": ("a = 3",)},
        {**default, "atoms": ("a IN (1, 3, 5)",)},
        {**default, "atoms": ("a > 3", "a < 13")},
        {**default, "atoms": ("a = 3", "b = 2")},
        {**default, "conj": "OR", "atoms": ("a = 20", "a < 10")},
        {**default, "atoms": ("s LIKE 'abc%'",)},
        {**default, "atoms": ("a IN (1, NULL, 3)",)},
    ]
    for ind in seeds:
        sql = _render(ind)
        new_lines = _covered_lines(db_full, sql) - covered
        covered.update(new_lines)
        if _run(db_full, "EXPLAIN " + sql) != _run(db_seq, "EXPLAIN " + sql):
            plan_diffs += 1
        left, right = _run(db_full, sql), _run(db_seq, sql)
        if left != right:
            failures.append((sql, left, right))
        corpus.append((ind, len(new_lines)))

    # 再跑 12 条随机查询建立初始覆盖
    for _ in range(12):
        ind = _individual(rng)
        gained = _evaluate(ind)
        corpus.append((ind, gained))

    # 覆盖率引导：优先变异带来新行的种子，保留稀有覆盖个体
    for _ in range(budget - 12):
        weights = [max(1, gained) for _, gained in corpus]
        parent = rng.choices(corpus, weights=weights, k=1)[0][0]
        child = _mutate(rng, parent)
        gained = _evaluate(child)
        if gained > 0:
            corpus.append((child, gained))
            if len(corpus) > 24:
                corpus.sort(key=lambda item: item[1], reverse=True)
                corpus.pop()

    assert plan_diffs >= 20, f"覆盖引导差分失去区分度：仅 {plan_diffs} 条计划不同"
    assert not failures, "覆盖引导生成的查询出现索引/顺序语义分歧：\n" + "\n".join(
        f"{sql}\n  full={left}\n  seq={right}" for sql, left, right in failures[:5]
    )

    # 对照：同样预算的无反馈随机生成，验证引导确实触达更多规划器代码行
    rng2 = random.Random(20261224)
    baseline: set[int] = set()
    for _ in range(budget):
        baseline.update(_covered_lines(db_full, _render(_individual(rng2))))
    assert len(covered) > len(baseline), (
        f"覆盖反馈未带来增益：guided={len(covered)}, unguided={len(baseline)}"
    )
