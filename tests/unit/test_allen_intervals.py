"""Allen 区间谓词（4-arg 半开区间，对齐 Stratum / SQL:2011）。

任一参数为 NULL 时按三值逻辑返回 NULL；四参数表示半开区间
[a_from, a_to) 与 [b_from, b_to)，谓词按 Stratum ``src/stratum/sql.clj``
的 ``translate-predicate`` 十个不等式/等式下限实现，与
``doc/temporal-design.md`` 的「Allen interval predicates」章节对齐。
"""

from __future__ import annotations

import random

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError, TypeMismatchError


ALLEN = {
    "OVERLAPS": lambda af, at, bf, bt: af < bt and bf < at,
    "EQUALS_PERIOD": lambda af, at, bf, bt: af == bf and at == bt,
    "CONTAINS_PERIOD": lambda af, at, bf, bt: af <= bf and at >= bt,
    "PRECEDES": lambda af, at, bf, bt: at <= bf,
    "STRICTLY_PRECEDES": lambda af, at, bf, bt: at < bf,
    "IMMEDIATELY_PRECEDES": lambda af, at, bf, bt: at == bf,
    "SUCCEEDS": lambda af, at, bf, bt: af >= bt,
    "STRICTLY_SUCCEEDS": lambda af, at, bf, bt: af > bt,
    "IMMEDIATELY_SUCCEEDS": lambda af, at, bf, bt: af == bt,
    "MEETS": lambda af, at, bf, bt: at == bf,
}


def _setup(tmp_path, cases):
    db = Database(tmp_path)
    db.execute("CREATE TABLE iv (id INT, af INT, at INT, bf INT, bt INT)")
    for i, (af, at, bf, bt) in enumerate(cases):
        db.execute(f"INSERT INTO iv VALUES ({i}, {af}, {at}, {bf}, {bt})")
    return db


# (a_from, a_to, b_from, b_to)：覆盖交叠、相接/相邻、包含、相等、空区间。
BOUNDARY_CASES = [
    (0, 10, 5, 15),   # 部分交叠
    (0, 10, 10, 20),  # 紧邻（meets）
    (0, 10, 11, 20),  # 严格 precedes
    (0, 10, 0, 10),   # 相等
    (0, 10, 2, 8),    # 包含
    (2, 8, 0, 10),    # 被包含
    (5, 5, 0, 10),    # 空区间 a
    (0, 10, 5, 5),    # 空区间 b
]


@pytest.mark.parametrize("name,ref", list(ALLEN.items()))
def test_allen_matches_reference_on_boundaries(tmp_path, name, ref):
    db = _setup(tmp_path, BOUNDARY_CASES)
    try:
        rows = db.execute(
            f"SELECT id, {name}(af, at, bf, bt) FROM iv ORDER BY id"
        )[0].rows
        expected = [(i, ref(*c)) for i, c in enumerate(BOUNDARY_CASES)]
        assert rows == expected
    finally:
        db.close()


def test_allen_in_where_filters(tmp_path):
    db = _setup(tmp_path, BOUNDARY_CASES)
    try:
        rows = db.execute("SELECT id FROM iv WHERE OVERLAPS(af, at, bf, bt) ORDER BY id")[0].rows
        assert rows == [(0,), (3,), (4,), (5,), (6,), (7,)]
        rows = db.execute("SELECT id FROM iv WHERE IMMEDIATELY_PRECEDES(af, at, bf, bt)")[0].rows
        assert rows == [(1,)]
    finally:
        db.close()


def test_allen_null_propagates(tmp_path):
    db = Database(tmp_path)
    db.execute("CREATE TABLE iv (id INT, af INT, at INT, bf INT, bt INT)")
    db.execute("INSERT INTO iv VALUES (1, 0, NULL, 5, 10)")
    db.execute("INSERT INTO iv VALUES (2, 0, 10, NULL, 10)")
    try:
        assert db.execute("SELECT OVERLAPS(af, at, bf, bt) FROM iv")[0].rows == [(None,), (None,)]
        assert db.execute("SELECT id FROM iv WHERE OVERLAPS(af, at, bf, bt)")[0].rows == []
        assert db.execute("SELECT MEETS(af, at, bf, bt) FROM iv")[0].rows == [(None,), (None,)]
    finally:
        db.close()


def test_allen_with_valid_time_columns(tmp_path):
    db = Database(tmp_path)
    db.execute("CREATE TABLE a (id INT, valid_from BIGINT, valid_to BIGINT)")
    db.execute("CREATE TABLE b (id INT, valid_from BIGINT, valid_to BIGINT)")
    db.execute("INSERT INTO a VALUES (1, 10, 20)")
    db.execute("INSERT INTO b VALUES (1, 15, 25)")
    db.execute("INSERT INTO b VALUES (1, 30, 40)")
    try:
        rows = db.execute(
            "SELECT a.id FROM a JOIN b ON a.id = b.id "
            "WHERE OVERLAPS(a.valid_from, a.valid_to, b.valid_from, b.valid_to)"
        )[0].rows
        assert rows == [(1,)]
    finally:
        db.close()


def test_allen_errors(tmp_path):
    db = _setup(tmp_path, [(0, 10, 5, 15)])
    try:
        with pytest.raises(TypeMismatchError, match="需要 4 个参数"):
            db.execute("SELECT OVERLAPS(af, at, bf) FROM iv")
        with pytest.raises(TypeMismatchError, match="需要数值参数"):
            db.execute("SELECT OVERLAPS(af, at, bf, 'x') FROM iv")
        with pytest.raises(TypeMismatchError, match="需要数值参数"):
            db.execute("SELECT CONTAINS_PERIOD('a', at, bf, bt) FROM iv")
    finally:
        db.close()


def test_allen_randomized_differential(tmp_path):
    """随机区间四元组 × 10 谓词，与朴素 Python 参照逐行比对。"""
    rng = random.Random(20261223)
    cases = []
    for _ in range(120):
        a0 = rng.randint(-10, 10)
        a1 = a0 + rng.randint(0, 10)
        b0 = rng.randint(-10, 10)
        b1 = b0 + rng.randint(0, 10)
        cases.append((a0, a1, b0, b1))
    db = _setup(tmp_path, cases)
    try:
        for name, ref in ALLEN.items():
            rows = db.execute(
                f"SELECT id, {name}(af, at, bf, bt) FROM iv ORDER BY id"
            )[0].rows
            assert rows == [(i, ref(*c)) for i, c in enumerate(cases)], name
    finally:
        db.close()
