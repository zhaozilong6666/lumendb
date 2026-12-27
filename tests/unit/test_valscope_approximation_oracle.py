"""ValScope 式值/集合语义近似变形 oracle（OSDI 2026 映射）。

参考 Lin et al., "Value-Semantics-Aware Metamorphic Testing for Detecting
Logical Bugs in DBMSs" (OSDI 2026) 与 ValScope-AE 的 26 条变异规则：
集合语义过近似 C1 ⊆ C2（C1 必须是 C2 的子多重集），值语义单调/标量界
（COUNT(DISTINCT) ≤ COUNT、MIN ≤ AVG ≤ MAX、SUM(k·c) = k·SUM(c)、
VAR ≤ STDDEV 当 x∈(0,1)）。附逆向包含与 UNION ALL 反向的负向对照。
"""
from __future__ import annotations

import tempfile
from collections import Counter
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.errors import LumenError

T_ROWS = [
    (1, 3, 2, "abc1"), (2, 5, 2, "abc2"), (3, 3, None, "ABCD"),
    (4, 8, 3, "abd"), (5, None, 1, "bcd"), (6, 2, 1, "ab"),
    (7, 5, 4, "abc1"), (8, 1, 5, None), (9, 3, 3, "xbc1"),
    (10, 7, 2, "abc9"), (11, 2, None, "bcd"), (12, 9, 1, "abc2"),
]
U_ROWS = [(1, 3, 2), (2, 5, 1), (3, 8, 3), (4, None, 1), (5, 2, 2), (6, 11, 0)]
SMALL_ROWS = [(i, v) for i, v in enumerate([0.1, 0.2, 0.4, 0.7, 0.9], 1)]


@pytest.fixture
def valscope_db():
    db = Database(Path(tempfile.mkdtemp()) / "valscope")
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
    db.execute_one("CREATE TABLE u (id INT PRIMARY KEY, a INT, b INT)")
    db.execute_one("CREATE TABLE small (id INT PRIMARY KEY, x DOUBLE)")
    for row in T_ROWS:
        db.execute_one("INSERT INTO t VALUES (" + ", ".join(
            "NULL" if x is None else (f"'{x}'" if isinstance(x, str) else str(x))
            for x in row) + ")")
    for row in U_ROWS:
        db.execute_one("INSERT INTO u VALUES (" + ", ".join(
            "NULL" if x is None else str(x) for x in row) + ")")
    for row in SMALL_ROWS:
        db.execute_one(f"INSERT INTO small VALUES ({row[0]}, {row[1]})")
    db.execute_one("CREATE INDEX ix_t_a ON t (a)")
    db.execute_one("ANALYZE t")
    db.execute_one("ANALYZE u")
    db.execute_one("ANALYZE small")
    yield db
    db.close()


def _outcome(db: Database, sql: str):
    try:
        return ("ok", [tuple(r) for r in db.execute_one(sql).rows])
    except LumenError as exc:
        return ("err", type(exc).__name__, str(exc))


# ValScope rule1~rule17 集合语义过近似：C1 结果必须是 C2 的子多重集。
SET_APPROXIMATIONS = [
    ("rule1 DISTINCT→plain",
     "SELECT DISTINCT a FROM t", "SELECT a FROM t"),
    ("rule5 WHERE cond→TRUE",
     "SELECT a FROM t WHERE a > 2", "SELECT a FROM t WHERE 1=1"),
    ("rule6 FALSE→WHERE cond",
     "SELECT a FROM t WHERE 1=0", "SELECT a FROM t WHERE a > 2"),
    ("rule8 a<b→a<=b",
     "SELECT a FROM t WHERE a < 5", "SELECT a FROM t WHERE a <= 5"),
    ("rule9 a=b→a>=b",
     "SELECT a FROM t WHERE a = 3", "SELECT a FROM t WHERE a >= 3"),
    ("rule10 a>b→a>=b",
     "SELECT a FROM t WHERE a > 3", "SELECT a FROM t WHERE a >= 3"),
    ("rule11 AND 消去一个合取项",
     "SELECT a FROM t WHERE a > 2 AND b < 4", "SELECT a FROM t WHERE a > 2"),
    ("rule7 LIKE 前导单字符→任意前缀",
     "SELECT a FROM t WHERE s LIKE '_bc%'", "SELECT a FROM t WHERE s LIKE '%bc%'"),
    ("rule2 UNION→UNION ALL",
     "SELECT a FROM t UNION SELECT a FROM u",
     "SELECT a FROM t UNION ALL SELECT a FROM u"),
    ("rule3 EXCEPT→左支",
     "SELECT a FROM t EXCEPT SELECT a FROM u", "SELECT a FROM t"),
    ("rule4 INTERSECT→UNION",
     "SELECT a FROM t INTERSECT SELECT a FROM u",
     "SELECT a FROM t UNION SELECT a FROM u"),
    ("rule17 INNER JOIN→LEFT JOIN",
     "SELECT t.id, u.id FROM t INNER JOIN u ON t.a = u.a",
     "SELECT t.id, u.id FROM t LEFT JOIN u ON t.a = u.a"),
    ("rule12 ON cond→ON TRUE",
     "SELECT t.id, u.id FROM t INNER JOIN u ON t.a = u.a",
     "SELECT t.id, u.id FROM t INNER JOIN u ON 1=1"),
    ("rule15 HAVING cond→HAVING TRUE",
     "SELECT a, COUNT(*) FROM t GROUP BY a HAVING COUNT(*) > 1",
     "SELECT a, COUNT(*) FROM t GROUP BY a HAVING 1=1"),
]


@pytest.mark.parametrize("label,c1,c2", SET_APPROXIMATIONS, ids=[x[0] for x in SET_APPROXIMATIONS])
def test_set_semantic_over_approximation(valscope_db, label, c1, c2):
    r1, r2 = _outcome(valscope_db, c1), _outcome(valscope_db, c2)
    assert r1[0] == r2[0] == "ok", (label, r1, r2)
    assert Counter(r1[1]) <= Counter(r2[1]), (label, r1, r2)


def test_value_semantic_aggregate_bounds(valscope_db):
    db = valscope_db
    r = _outcome(
        db,
        "SELECT a, COUNT(DISTINCT b), COUNT(b), MIN(b), AVG(b), MAX(b), "
        "SUM(b * 2), SUM(b), MIN(b) + 1 FROM t GROUP BY a ORDER BY a",
    )
    assert r[0] == "ok", r
    for a, cdist, call, lo, avg, hi, s2, s1, plus1 in r[1]:
        assert cdist <= call, a
        assert lo is not None and avg is not None and hi is not None
        assert lo <= avg <= hi, a
        assert lo <= plus1, a
        assert s2 == 2 * s1, a


def test_value_semantic_variance_stddev_bounds(valscope_db):
    db = valscope_db
    r = _outcome(db, "SELECT VARIANCE(x), STDDEV(x) FROM small")
    assert r[0] == "ok", r
    var, std = r[1][0]
    # x ∈ (0,1) ⇒ var < 1 ⇒ var <= sqrt(var) = std
    assert 0 < var < 1 and var <= std, r


def test_negative_control_reversed_set_approximation_detected(valscope_db):
    db = valscope_db
    r_strict = _outcome(db, "SELECT a FROM t WHERE a < 5")
    r_wide = _outcome(db, "SELECT a FROM t WHERE a <= 5")
    assert not (Counter(r_wide[1]) <= Counter(r_strict[1]))


def test_negative_control_reversed_union_all_detected(valscope_db):
    db = valscope_db
    u = _outcome(db, "SELECT a FROM t UNION SELECT a FROM u")
    ua = _outcome(db, "SELECT a FROM t UNION ALL SELECT a FROM u")
    assert not (Counter(ua[1]) <= Counter(u[1]))
