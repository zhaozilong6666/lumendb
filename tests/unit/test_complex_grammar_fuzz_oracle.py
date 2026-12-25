"""覆盖反馈驱动的复杂语法规则模糊：JOIN / 窗口 / 子查询。

现有 `test_coverage_guided_fuzz_oracle.py` 的语法规则集中在单表 WHERE/聚合/
ORDER BY，文献地图里列出的下一个增量是把覆盖反馈扩展到 JOIN、窗口与子查询。
本 oracle 把三者做成可变异的语法规则基因，用 `sys.settrace` 采集
`lumendb/plan/binder.py` 与 `lumendb/plan/nodes.py` 的真实行覆盖作为灰盒反馈，
优先保留带来新规划器代码行的变异；每条生成查询同时做「索引全开」与「索引路径
全关」计划差分，要求结果行集/行序/错误类型逐条一致。

参考：Zhong et al., SQUIRREL (CCS'20)；Liang & Hu, Parser Knows Best
(arXiv:2503.03893)；docs/literature.md 结果正确性行的可执行增量。
"""

from __future__ import annotations

import random
import sys

import pytest

from lumendb.engine.database import Database
from lumendb.plan import binder as binder_module
from lumendb.plan import nodes as nodes_module
from tests.unit.test_coverage_guided_fuzz_oracle import (
    _disable_index_paths,
    _run,
)

COVERED_FILES = (binder_module.__file__, nodes_module.__file__)

ATOMS = [
    "t.a = 3", "t.a > 3", "t.a IS NULL", "t.b < 2", "t.b IS NOT NULL",
    "t.s = 'abc1'", "t.s LIKE 'ab%'", "t.a IN (1, 3, 9)",
]
SUBS = [
    "none",
    "t.a IN (SELECT u.k FROM u WHERE u.k IS NOT NULL)",
    "EXISTS (SELECT 1 FROM u WHERE u.t_id = t.id)",
    "t.a > (SELECT MIN(k) FROM u)",
]
JOINS = ["none", "inner", "left"]
WINDOWS = [
    "none",
    "ROW_NUMBER() OVER (PARTITION BY t.a ORDER BY t.id)",
    "RANK() OVER (ORDER BY t.b)",
    "SUM(t.b) OVER (PARTITION BY t.a ORDER BY t.id)",
    "COUNT(*) OVER (ORDER BY t.id)",
]
SHAPES = ["plain", "distinct", "group"]
ORDS = ["t.id", "t.a, t.id", "t.b DESC, t.id"]


def _individual(rng: random.Random) -> dict:
    return {
        "atom": rng.choice(ATOMS),
        "sub": rng.choice(SUBS),
        "join": rng.choice(JOINS),
        "win": rng.choice(WINDOWS),
        "shape": rng.choice(SHAPES),
        "ord": rng.choice(ORDS),
        "limit": rng.randint(1, 8),
    }


def _mutate(rng: random.Random, parent: dict) -> dict:
    child = dict(parent)
    key = rng.choice(tuple(parent))
    if key == "limit":
        child["limit"] = rng.randint(1, 8)
    elif key == "join":
        child["join"] = rng.choice(JOINS)
    else:
        child[key] = rng.choice(
            {"atom": ATOMS, "sub": SUBS, "win": WINDOWS,
             "shape": SHAPES, "ord": ORDS}[key]
        )
    return child


def _render(ind: dict) -> str:
    from_clause = "FROM t"
    if ind["join"] == "inner":
        from_clause = "FROM t JOIN u ON t.id = u.t_id"
    elif ind["join"] == "left":
        from_clause = "FROM t LEFT JOIN u ON t.id = u.t_id"

    where = ind["atom"]
    if ind["sub"] != "none":
        where += " AND " + ind["sub"]

    shape = ind["shape"]
    if shape == "group":
        select = "t.a, COUNT(*), SUM(t.b)"
        tail = "GROUP BY t.a ORDER BY t.a"
    elif shape == "distinct":
        select = "DISTINCT t.a, t.b"
        tail = f"ORDER BY {ind['ord']}"
    else:
        select = "t.id, t.a, t.b"
        if ind["win"] != "none":
            select += ", " + ind["win"] + " AS win"
        tail = f"ORDER BY {ind['ord']}"
    return f"SELECT {select} {from_clause} WHERE {where} {tail} LIMIT {ind['limit']}"


def _covered_lines(db: Database, sql: str) -> set[tuple[str, int]]:
    lines: set[tuple[str, int]] = set()
    original = sys.gettrace()

    def _global(frame, event, arg):
        if event == "call" and frame.f_code.co_filename in COVERED_FILES:
            return _local
        return None

    def _local(frame, event, arg):
        if event == "line":
            lines.add((frame.f_code.co_filename, frame.f_lineno))
        return _local

    try:
        sys.settrace(_global)
        db.execute_one("EXPLAIN " + sql)
    finally:
        sys.settrace(original)
    return lines


@pytest.fixture
def dbs(tmp_path):
    dbs = []
    for suffix in ("full", "seq"):
        db = Database(tmp_path / f"complex_{suffix}", checkpoint_wal_bytes=0)
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
        db.execute_one("CREATE TABLE u (id INT PRIMARY KEY, t_id INT, k INT)")
        for i in range(1, 21):
            a = None if i % 11 == 0 else (i % 5) * 3
            b = None if i % 7 == 0 else i % 4
            s = None if i % 13 == 0 else ["ab", "abc1", "abc2", "bcd"][i % 4]
            nulls = ", ".join("NULL" if v is None else repr(v) for v in (i, a, b, s))
            db.execute_one(f"INSERT INTO t VALUES ({nulls})")
            k = None if i % 9 == 0 else (i % 6) * 3
            db.execute_one(f"INSERT INTO u VALUES ({i}, {max(1, i - 1)}, {k if k is not None else 'NULL'})")
        db.execute_one("CREATE INDEX ix_t_a ON t (a)")
        db.execute_one("CREATE INDEX ix_t_ab ON t (a, b)")
        db.execute_one("CREATE INDEX ix_t_s ON t (s)")
        db.execute_one("CREATE INDEX ix_u_t ON u (t_id)")
        db.execute_one("ANALYZE t")
        db.execute_one("ANALYZE u")
        dbs.append(db)
    yield dbs
    for db in dbs:
        db.close()


def test_complex_grammar_coverage_guided_differential(dbs, monkeypatch):
    """JOIN/窗口/子查询语法规则灰盒引导变异，逐条过索引/顺序计划差分。"""
    db_full, db_seq = dbs
    _disable_index_paths(db_seq.executor.binder)
    original_new_binder = db_seq.executor._new_binder

    def _new_seq_binder():
        binder = original_new_binder()
        _disable_index_paths(binder)
        return binder

    monkeypatch.setattr(db_seq.executor, "_new_binder", _new_seq_binder)

    rng = random.Random(20261225)
    covered: set[tuple[str, int]] = set()
    corpus: list[tuple[dict, int]] = []
    failures: list[tuple[str, object, object]] = []
    plan_diffs = 0
    budget = 80

    def _evaluate(ind: dict) -> int:
        nonlocal plan_diffs
        sql = _render(ind)
        new_lines = _covered_lines(db_full, sql) - covered
        covered.update(new_lines)
        if _run(db_full, "EXPLAIN " + sql) != _run(db_seq, "EXPLAIN " + sql):
            plan_diffs += 1
        left, right = _run(db_full, sql), _run(db_seq, sql)
        if left != right:
            failures.append((sql, left, right))
        return len(new_lines)

    def _gain(ind: dict) -> int:
        return len(_covered_lines(db_full, _render(ind)) - covered)

    # 覆盖 3 类 JOIN × 窗口/子查询的骨架种子
    seeds = [
        {"atom": "t.a = 3", "sub": "none", "join": "none", "win": "none",
         "shape": "plain", "ord": "t.id", "limit": 8},
        {"atom": "t.a > 3", "sub": "none", "join": "inner", "win": "none",
         "shape": "plain", "ord": "t.id", "limit": 8},
        {"atom": "t.b < 2", "sub": "none", "join": "left", "win": "none",
         "shape": "plain", "ord": "t.id", "limit": 8},
        {"atom": "t.a = 3", "sub": "none", "join": "none",
         "win": "ROW_NUMBER() OVER (PARTITION BY t.a ORDER BY t.id)",
         "shape": "plain", "ord": "t.id", "limit": 8},
        {"atom": "t.a IS NULL", "sub": "EXISTS (SELECT 1 FROM u WHERE u.t_id = t.id)",
         "join": "none", "win": "none", "shape": "plain", "ord": "t.id", "limit": 8},
    ]
    for ind in seeds:
        corpus.append((ind, _evaluate(ind)))
    for _ in range(12):
        ind = _individual(rng)
        corpus.append((ind, _evaluate(ind)))
    # 灰盒选择：每轮从权重语料里变异 6 个候选，挑新增规划器代码行最多的一个
    # 做计划差分；候选的覆盖探测不改 covered，只有被选中的个体才计入。
    for _ in range(budget - len(corpus)):
        weights = [max(1, gained) for _, gained in corpus]
        candidates = [_mutate(rng, rng.choices(corpus, weights=weights, k=1)[0][0])
                      for _ in range(6)]
        best = max(candidates, key=lambda ind: (_gain(ind), rng.random()))
        gained = _evaluate(best)
        corpus.append((best, gained))
        if len(corpus) > 32:
            corpus.sort(key=lambda item: item[1], reverse=True)
            corpus.pop()

    assert plan_diffs >= 10, f"复杂语法差分失去区分度：仅 {plan_diffs} 条计划不同"
    assert not failures, "复杂语法生成查询出现索引/顺序语义分歧：\n" + "\n".join(
        f"{sql}\n  full={left}\n  seq={right}" for sql, left, right in failures[:5]
    )

    rng2 = random.Random(20261225)
    baseline: set[tuple[str, int]] = set()
    for _ in range(budget):
        baseline.update(_covered_lines(db_full, _render(_individual(rng2))))
    assert len(covered) > len(baseline), (
        f"覆盖反馈未带来增益：guided={len(covered)}, unguided={len(baseline)}"
    )
