"""OraclePlate 式级联重写 + JIR 式连接蕴含 oracle。

文献依据：
- Guo et al., *OraclePlate: Detecting Logic Bugs in DBMSs via Cascaded
  Rewriting-Based Test Oracle Composition*, PACMMOD / SIGMOD 2027,
  doi:10.1145/3856360 —— 单一等价重写可能各自通过，但级联组合会暴露
  规则交互引发的静默逻辑错。
- Xiang, Zhong, Rigger, *Detecting Join Bugs in Database Engines via Join
  Implication Reasoning*, PACMMOD / SIGMOD 2026, doi:10.1145/3802036 ——
  用连接查询间的逻辑蕴含（结果多重集包含）检查连接实现。

本 oracle 把多表等价类重写（INNER JOIN 交换、ON↔WHERE 谓词上提、
DISTINCT↔GROUP BY 去重、IN 子查询↔EXISTS、三值 De Morgan）做成可组合
规则，随机级联 2–3 步后要求每一步结果（行集/行序/错误类型）与基查询
完全一致；同时生成加严谓词的派生查询，断言其结果多重集被基查询包含。
"""

from __future__ import annotations

import random
from collections import Counter
from dataclasses import dataclass, replace

import pytest

from lumendb.engine.database import Database
from tests.unit.test_coverage_guided_fuzz_oracle import _run


@dataclass(frozen=True)
class Query:
    join: str = "inner"          # inner | left
    on_extra: str = ""           # 附加 ON 谓词（已带表前缀）
    where_extra: str = ""        # 附加 WHERE 谓词
    sub: str = "none"            # none | in | exists | demorgan
    dedup: str = "none"          # none | distinct | group
    order: str = "t.id, u.id"
    limit: int = 12


def render(q: Query) -> str:
    if q.join == "inner":
        from_sql = "FROM t JOIN u ON t.id = u.t_id"
    else:
        from_sql = "FROM t LEFT JOIN u ON t.id = u.t_id"
    if q.on_extra:
        from_sql += " AND " + q.on_extra

    where = []
    if q.where_extra:
        where.append(q.where_extra)
    if q.sub == "in":
        where.append("t.a IN (SELECT u2.k FROM u u2 WHERE u2.k > 0)")
    elif q.sub == "exists":
        where.append("EXISTS (SELECT 1 FROM u u2 WHERE u2.k > 0 AND u2.k = t.a)")
    elif q.sub == "demorgan":
        where.append("NOT (t.a > 3 OR t.b < 2)")
    elif q.sub == "demorgan_expanded":
        where.append("(t.a <= 3 AND t.b >= 2)")
    where_sql = " WHERE " + " AND ".join(where) if where else ""

    if q.dedup == "distinct":
        select = "DISTINCT t.a, t.b"
        tail = "ORDER BY t.a, t.b"
    elif q.dedup == "group":
        select = "t.a, t.b"
        tail = "GROUP BY t.a, t.b ORDER BY t.a, t.b"
    else:
        select = "t.id, t.a, t.b, u.id, u.k"
        tail = f"ORDER BY {q.order}"
    return f"SELECT {select} {from_sql}{where_sql} {tail} LIMIT {q.limit}"


# -- 等价重写规则 ----------------------------------------------------------

def r_pullup(q: Query) -> Query | None:
    """INNER JOIN：ON 上的单表附加谓词可上提到 WHERE。"""
    if q.join == "inner" and q.on_extra and not q.where_extra:
        return replace(q, on_extra="", where_extra=q.on_extra)
    return None


def r_pushdown(q: Query) -> Query | None:
    """INNER JOIN：WHERE 上的单表附加谓词可下推到 ON。"""
    if q.join == "inner" and q.where_extra and not q.on_extra and q.sub == "none":
        return replace(q, on_extra=q.where_extra, where_extra="")
    return None


def r_dedup(q: Query) -> Query | None:
    """DISTINCT 与 GROUP BY（空组不存在的去重投影）等价。"""
    if q.dedup == "distinct":
        return replace(q, dedup="group")
    if q.dedup == "group":
        return replace(q, dedup="distinct")
    return None


def r_in_exists(q: Query) -> Query | None:
    """IN 子查询与相关 EXISTS 等价（右表 k>0 已排除 NULL）。"""
    if q.sub == "in":
        return replace(q, sub="exists")
    if q.sub == "exists":
        return replace(q, sub="in")
    return None


def r_demorgan(q: Query) -> Query | None:
    """三值逻辑 De Morgan：NOT (A OR B) ≡ NOT A AND NOT B。"""
    if q.sub == "demorgan":
        return replace(q, sub="demorgan_expanded")
    if q.sub == "demorgan_expanded":
        return replace(q, sub="demorgan")
    return None


RULES = (r_pullup, r_pushdown, r_dedup, r_in_exists, r_demorgan)


@pytest.fixture
def db(tmp_path):
    db = Database(tmp_path / "cascade", checkpoint_wal_bytes=0)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
    db.execute_one("CREATE TABLE u (id INT PRIMARY KEY, t_id INT, k INT, s2 TEXT)")
    for i in range(1, 21):
        a = None if i % 9 == 0 else (i % 5) * 3
        b = None if i % 7 == 0 else i % 4
        s = None if i % 13 == 0 else ["ab", "abc1", "abc2", "bcd"][i % 4]
        vals = ", ".join("NULL" if v is None else repr(v) for v in (i, a, b, s))
        db.execute_one(f"INSERT INTO t VALUES ({vals})")
    for i in range(1, 31):
        t_id = ((i - 1) % 20) + 1
        k = None if i % 11 == 0 else (i % 6) * 3
        vals = ", ".join("NULL" if v is None else repr(v) for v in (i, t_id, k, f"u{i}"))
        db.execute_one(f"INSERT INTO u VALUES ({vals})")
    db.execute_one("CREATE INDEX ix_t_a ON t (a)")
    db.execute_one("CREATE INDEX ix_u_t ON u (t_id)")
    db.execute_one("ANALYZE t")
    db.execute_one("ANALYZE u")
    yield db
    db.close()


def _outcome(db, sql):
    return _run(db, sql)


def test_cascaded_rewrite_equivalence(db):
    rng = random.Random(20261225)
    bases = [
        Query(join="inner", on_extra="t.b >= 1", sub="none", dedup="none"),
        Query(join="inner", where_extra="t.b >= 1", sub="none", dedup="distinct"),
        Query(join="inner", sub="in", dedup="none"),
        Query(join="inner", sub="exists", dedup="distinct"),
        Query(join="inner", sub="demorgan", dedup="group"),
        Query(join="left", where_extra="t.b >= 1", sub="none", dedup="none"),
    ]
    failures = []
    plan_diffs = 0
    checked = 0
    for base in bases:
        for _ in range(12):
            q = base
            chain = []
            for _ in range(3):
                applicable = [r for r in RULES if r(q) is not None]
                if not applicable:
                    break
                rule = rng.choice(applicable)
                nxt = rule(q)
                if nxt == q:
                    continue
                q = nxt
                chain.append(q)
            if not chain:
                continue
            expected = _outcome(db, render(base))
            base_plan = _outcome(db, "EXPLAIN " + render(base))
            for step in chain:
                sql = render(step)
                got = _outcome(db, sql)
                if _outcome(db, "EXPLAIN " + sql) != base_plan:
                    plan_diffs += 1
                checked += 1
                if got != expected:
                    failures.append((render(base), sql, expected, got))
    assert checked >= 60, f"级联重写样本不足：{checked}"
    assert plan_diffs >= 5, f"重写未触发不同计划：{plan_diffs}"
    assert not failures, "级联重写出现语义分歧：\n" + "\n".join(
        f"base={b}\n  rewrote={s}\n  expected={e}\n  got={g}"
        for b, s, e, g in failures[:5]
    )


def test_join_implication_multiset_containment(db):
    """JIR：加严谓词后的连接结果多重集必须被基查询包含。"""
    bases = [
        Query(join="inner", sub="none", dedup="none"),
        Query(join="inner", where_extra="t.b >= 1", sub="none", dedup="none"),
        Query(join="left", sub="none", dedup="none"),
        Query(join="inner", sub="in", dedup="none"),
        Query(join="inner", sub="demorgan", dedup="none"),
    ]
    tighter = ["t.b >= 2", "u.k > 0", "t.a IS NOT NULL", "t.id <= 10"]
    checked = 0
    for base in bases:
        # 蕴含断言针对完整结果；带 LIMIT 时加严谓词会让窗口右移，不具包含关系。
        base = replace(base, limit=1000)
        sup = _outcome(db, render(base))
        assert sup[0] == "ok", f"基查询报错：{render(base)} -> {sup}"
        for clause in tighter:
            sub = replace(base, where_extra=(
                f"({base.where_extra}) AND ({clause})" if base.where_extra else clause
            ), limit=1000)
            got = _outcome(db, render(sub))
            assert got[0] == "ok", f"加严查询报错：{render(sub)} -> {got}"
            assert Counter(got[1]) <= Counter(sup[1]), (
                f"连接蕴含违背：\nbase={render(base)}\nsub={render(sub)}"
            )
            checked += 1
    assert checked == 20
