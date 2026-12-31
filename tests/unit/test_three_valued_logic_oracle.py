"""SQL 三值逻辑与类型强制独立参照求值器。

用 Python 按 SQL 标准独立实现 TRUE / FALSE / UNKNOWN 三值运算（AND / OR /
NOT / IN / NOT IN / BETWEEN / LIKE / IS NULL），对含 NULL 的测试集逐行对照
LumenDB 的 WHERE 结果；同时把索引路径关闭跑一遍，保证索引路径与顺序扫描
都符合参照模型。类型不兼容的表达式单列一组，要求两路一致抛
TypeMismatchError，而不是静默给出结果或漏报。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import TypeMismatchError

INDEX_PATHS = (
    "_try_index_lookup",
    "_try_index_in",
    "_try_composite_lookup",
    "_try_index_range",
    "_try_composite_range",
    "_try_index_like",
)


def _and3(x, y):
    if x is False or y is False:
        return False
    if x is None or y is None:
        return None
    return True


def _or3(x, y):
    if x is True or y is True:
        return True
    if x is None or y is None:
        return None
    return False


def _not3(x):
    return None if x is None else not x


def _cmp3(v, k, op):
    if v is None or k is None:
        return None
    return {"=": v == k, "<>": v != k, ">": v > k, "<": v < k}[op]


def _in3(v, items):
    """SQL ``IN``：命中列表任一项为 TRUE，否则若含 NULL 为 UNKNOWN，其余 FALSE。"""
    if any(v is not None and k is not None and v == k for k in items):
        return True
    return None if any(k is None for k in items) or v is None else False


def _between3(v, lo, hi):
    if v is None or lo is None or hi is None:
        return None
    return lo <= v <= hi


def _like3(v, prefix):
    if v is None:
        return None
    return v.startswith(prefix)


# 每个原子谓词：(SQL, 独立三值求值函数)，行格式为 (id, a, b, s)
ATOMS = [
    ("a = 3", lambda r: _cmp3(r[1], 3, "=")),
    ("a <> 3", lambda r: _cmp3(r[1], 3, "<>")),
    ("a > 2", lambda r: _cmp3(r[1], 2, ">")),
    ("a < 3", lambda r: _cmp3(r[1], 3, "<")),
    ("a = NULL", lambda r: None),
    ("a IS NULL", lambda r: r[1] is None),
    ("a IS NOT NULL", lambda r: r[1] is not None),
    ("a IN (1, NULL)", lambda r: _in3(r[1], (1, None))),
    ("a NOT IN (1, NULL)", lambda r: _not3(_in3(r[1], (1, None)))),
    ("a IN (1, 3)", lambda r: _in3(r[1], (1, 3))),
    ("a NOT IN (1, 3)", lambda r: _not3(_in3(r[1], (1, 3)))),
    ("a BETWEEN 1 AND 3", lambda r: _between3(r[1], 1, 3)),
    ("a BETWEEN NULL AND 3", lambda r: _between3(r[1], None, 3)),
    ("s LIKE 'abc%'", lambda r: _like3(r[3], "abc")),
    ("s IS NULL", lambda r: r[3] is None),
    ("a = 3.0", lambda r: _cmp3(r[1], 3.0, "=")),
    ("a = 1.0", lambda r: _cmp3(r[1], 1.0, "=")),
    ("s = 'abc1'", lambda r: _cmp3(r[3], "abc1", "=")),
    ("s > 'abc1'", lambda r: _cmp3(r[3], "abc1", ">")),
    ("COALESCE(a, 3) = 3", lambda r: _cmp3(r[1] if r[1] is not None else 3, 3, "=")),
    ("NULLIF(a, 3) IS NULL", lambda r: (None if r[1] == 3 else r[1]) is None),
]

TYPE_ERRORS = [
    "a = TRUE",
    "a = '3'",
    "a = b + 'x'",
    "CAST(3.5 AS BOOLEAN) = TRUE",
    "a > 'abc'",
]

ROWS = [
    (1, 1, 2, "abc1"),
    (2, 3, 2, "abc1"),
    (3, 3, None, "abc2"),
    (4, 3, 3, "ABCD"),
    (5, 5, 1, "abd"),
    (6, 8, 5, None),
    (7, 13, 3, "abc9"),
    (8, 21, None, "bcd"),
    (9, None, None, None),
    (10, None, 1, "abc1"),
    (11, 3, 1, "3"),
    (12, 1, None, "ABD"),
]


def _cases():
    cases = [(sql, fn) for sql, fn in ATOMS]
    cases += [("NOT (" + sql + ")", lambda r, f=fn: _not3(f(r))) for sql, fn in ATOMS]
    for i, (lsql, lfn) in enumerate(ATOMS):
        for rsql, rfn in ATOMS[i:]:
            cases.append(
                ("(" + lsql + ") AND (" + rsql + ")",
                 lambda r, a=lfn, b=rfn: _and3(a(r), b(r)))
            )
            cases.append(
                ("(" + lsql + ") OR (" + rsql + ")",
                 lambda r, a=lfn, b=rfn: _or3(a(r), b(r)))
            )
    return cases


@pytest.fixture(scope="module")
def dbs(tmp_path_factory):
    root = tmp_path_factory.mktemp("three_valued_oracle")
    dbs = []
    for suffix in ("index", "seq"):
        db = Database(root / suffix)
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
        for r in ROWS:
            vals = ", ".join("NULL" if v is None else repr(v) for v in r)
            db.execute_one("INSERT INTO t VALUES (" + vals + ")")
        db.execute_one("CREATE INDEX ix_a ON t (a)")
        db.execute_one("CREATE INDEX ix_ab ON t (a, b)")
        db.execute_one("CREATE INDEX ix_s ON t (s)")
        db.execute_one("ANALYZE t")
        dbs.append(db)
    yield dbs
    for db in dbs:
        db.close()


def _run(db: Database, sql: str):
    try:
        return ("ok", [tuple(r) for r in db.execute_one(sql).rows])
    except Exception as exc:
        return ("err", type(exc))


def test_three_valued_logic_matches_reference(dbs, monkeypatch):
    db_index, db_seq = dbs
    for name in INDEX_PATHS:
        setattr(db_seq.executor.binder, name, lambda *args, **kwargs: None)
    original_new_binder = db_seq.executor._new_binder

    def _new_seq_binder():
        binder = original_new_binder()
        for name in INDEX_PATHS:
            setattr(binder, name, lambda *args, **kwargs: None)
        return binder

    monkeypatch.setattr(db_seq.executor, "_new_binder", _new_seq_binder)

    failures = []
    for pred, fn in _cases():
        sql = "SELECT id FROM t WHERE " + pred + " ORDER BY id"
        expected = ("ok", [(r[0],) for r in ROWS if fn(r) is True])
        for label, db in (("index", db_index), ("seq", db_seq)):
            got = _run(db, sql)
            if got != expected:
                failures.append((label, sql, expected, got))
    assert not failures, "三值逻辑参照不一致：\n" + "\n".join(
        f"[{label}] {sql}\n  expected={e}\n  got={g}" for label, sql, e, g in failures[:10]
    )


def test_type_mismatch_is_consistent(dbs, monkeypatch):
    db_index, db_seq = dbs
    for name in INDEX_PATHS:
        setattr(db_seq.executor.binder, name, lambda *args, **kwargs: None)
    original_new_binder = db_seq.executor._new_binder

    def _new_seq_binder():
        binder = original_new_binder()
        for name in INDEX_PATHS:
            setattr(binder, name, lambda *args, **kwargs: None)
        return binder

    monkeypatch.setattr(db_seq.executor, "_new_binder", _new_seq_binder)

    for pred in TYPE_ERRORS:
        sql = "SELECT id FROM t WHERE " + pred
        for label, db in (("index", db_index), ("seq", db_seq)):
            status, value = _run(db, sql)
            assert status == "err" and value is TypeMismatchError, (
                f"[{label}] {sql} 应抛 TypeMismatchError，实际 {(status, value)}"
            )
