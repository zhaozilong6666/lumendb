"""统计聚合函数（对齐 Stratum 的 STDDEV/VARIANCE/MEDIAN/PERCENTILE_CONT）。"""

from __future__ import annotations

import math
import random

import pytest

from lumendb.engine.database import Database
from lumendb.errors import TypeMismatchError


def _scalar(db, sql):
    result = db.execute(sql)[0]
    assert len(result.rows) == 1
    return result.rows[0][0]


def _setup(tmp_path, values):
    db = Database(tmp_path)
    db.execute("CREATE TABLE nums (id INT, grp TEXT, v BIGINT)")
    for i, item in enumerate(values):
        if isinstance(item, tuple):
            grp, val = item
        else:
            grp, val = "g", item
        val_sql = "NULL" if val is None else str(val)
        db.execute(f"INSERT INTO nums VALUES ({i}, '{grp}', {val_sql})")
    return db


def _ref_var(xs, sample):
    if len(xs) < (2 if sample else 1):
        return None
    mean = sum(xs) / len(xs)
    return sum((x - mean) ** 2 for x in xs) / (len(xs) - 1 if sample else len(xs))


def _ref_percentile_cont(xs, p):
    if not xs:
        return None
    ordered = sorted(xs)
    pos = p * (len(ordered) - 1)
    lo, hi = math.floor(pos), math.ceil(pos)
    return ordered[lo] if lo == hi else ordered[lo] + (pos - lo) * (ordered[hi] - ordered[lo])


def _ref_percentile_disc(xs, p):
    if not xs:
        return None
    return sorted(xs)[max(0, math.ceil(p * len(xs)) - 1)]


def test_variance_and_stddev_exact(tmp_path):
    # [2, 4, 4, 4, 5, 5, 7, 9]：均值 5，总体方差 4，样本方差 32/7。
    db = _setup(tmp_path, [2, 4, 4, 4, 5, 5, 7, 9])
    try:
        assert _scalar(db, "SELECT VAR_POP(v) FROM nums") == pytest.approx(4.0)
        assert _scalar(db, "SELECT VARIANCE(v) FROM nums") == pytest.approx(32 / 7)
        assert _scalar(db, "SELECT VAR_SAMP(v) FROM nums") == pytest.approx(32 / 7)
        assert _scalar(db, "SELECT STDDEV_POP(v) FROM nums") == pytest.approx(2.0)
        assert _scalar(db, "SELECT STDDEV(v) FROM nums") == pytest.approx(math.sqrt(32 / 7))
        assert _scalar(db, "SELECT STDDEV_SAMP(v) FROM nums") == pytest.approx(math.sqrt(32 / 7))
    finally:
        db.close()


def test_null_empty_and_single_row(tmp_path):
    db = _setup(tmp_path, [10, None, 20])
    try:
        assert _scalar(db, "SELECT VAR_SAMP(v) FROM nums") == pytest.approx(50.0)
        assert _scalar(db, "SELECT VAR_POP(v) FROM nums") == pytest.approx(25.0)
        assert _scalar(db, "SELECT VAR_SAMP(v) FROM nums WHERE v IS NULL") is None
        assert _scalar(db, "SELECT VAR_POP(v) FROM nums WHERE v IS NULL") is None
        assert _scalar(db, "SELECT VARIANCE(v) FROM nums WHERE v = 10") is None
        assert _scalar(db, "SELECT VAR_POP(v) FROM nums WHERE v = 10") == pytest.approx(0.0)
        assert _scalar(db, "SELECT MEDIAN(v) FROM nums WHERE v IS NULL") is None
        assert _scalar(db, "SELECT PERCENTILE_CONT(0.5, v) FROM nums WHERE v IS NULL") is None
    finally:
        db.close()


def test_median_and_percentiles(tmp_path):
    db = _setup(tmp_path, [1, 2, 3, 4])
    try:
        assert _scalar(db, "SELECT MEDIAN(v) FROM nums") == pytest.approx(2.5)
        assert _scalar(db, "SELECT PERCENTILE_CONT(0.5, v) FROM nums") == pytest.approx(2.5)
        assert _scalar(db, "SELECT PERCENTILE_CONT(0.0, v) FROM nums") == pytest.approx(1.0)
        assert _scalar(db, "SELECT PERCENTILE_CONT(1.0, v) FROM nums") == pytest.approx(4.0)
        assert _scalar(db, "SELECT PERCENTILE_CONT(0.25, v) FROM nums") == pytest.approx(1.75)
        assert _scalar(db, "SELECT PERCENTILE_DISC(0.25, v) FROM nums") == pytest.approx(1.0)
        assert _scalar(db, "SELECT PERCENTILE_DISC(0.5, v) FROM nums") == pytest.approx(2.0)
        assert _scalar(db, "SELECT PERCENTILE_DISC(1.0, v) FROM nums") == pytest.approx(4.0)
    finally:
        db.close()


def test_group_by_having_and_distinct(tmp_path):
    db = _setup(tmp_path, [("a", 1), ("a", 1), ("a", 3), ("b", 10), ("b", 20), (None, 5)])
    try:
        rows = db.execute(
            "SELECT grp, MEDIAN(v), STDDEV_POP(v) FROM nums "
            "GROUP BY grp HAVING STDDEV_POP(v) > 0 ORDER BY grp"
        )[0].rows
        assert len(rows) == 2
        assert rows[0][0] == "a" and rows[0][1] == pytest.approx(1.0)
        assert rows[0][2] == pytest.approx(math.sqrt(8 / 9))
        assert rows[1][0] == "b" and rows[1][1] == pytest.approx(15.0)
        assert rows[1][2] == pytest.approx(5.0)
        # DISTINCT 去重：[1, 3] → 总体方差 1，而不是 [1, 1, 3] 的 8/9。
        assert _scalar(db, "SELECT VAR_POP(DISTINCT v) FROM nums WHERE grp = 'a'") == pytest.approx(1.0)
    finally:
        db.close()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT STDDEV() FROM nums",
        "SELECT MEDIAN(v, 1) FROM nums",
        "SELECT PERCENTILE_CONT(0.5) FROM nums",
        "SELECT PERCENTILE_DISC(0.5, v, 1) FROM nums",
        "SELECT STDDEV(grp) FROM nums",
        "SELECT PERCENTILE_CONT('x', v) FROM nums",
        "SELECT PERCENTILE_CONT(1.5, v) FROM nums",
        "SELECT PERCENTILE_CONT(-0.1, v) FROM nums",
    ],
)
def test_invalid_arguments(tmp_path, sql):
    db = _setup(tmp_path, [1, 2, 3])
    try:
        with pytest.raises(TypeMismatchError):
            db.execute(sql)
    finally:
        db.close()


@pytest.mark.parametrize("seed", [11, 29, 47])
def test_stat_aggregates_differential(tmp_path, seed):
    rng = random.Random(seed)
    values = [None if rng.random() < 0.15 else rng.randint(-50, 50) for _ in range(40)]
    db = _setup(tmp_path, values)
    xs = [float(v) for v in values if v is not None]
    try:
        for name, ref in [
            ("VAR_POP", _ref_var(xs, False)),
            ("VAR_SAMP", _ref_var(xs, True)),
            ("STDDEV_POP", None if _ref_var(xs, False) is None else math.sqrt(_ref_var(xs, False))),
            ("STDDEV_SAMP", None if _ref_var(xs, True) is None else math.sqrt(_ref_var(xs, True))),
            ("MEDIAN", _ref_percentile_cont(xs, 0.5)),
        ]:
            assert _scalar(db, f"SELECT {name}(v) FROM nums") == pytest.approx(ref)
        for p in (0.0, 0.1, 0.33, 0.5, 0.75, 1.0):
            assert _scalar(db, f"SELECT PERCENTILE_CONT({p}, v) FROM nums") == pytest.approx(
                _ref_percentile_cont(xs, p)
            )
            assert _scalar(db, f"SELECT PERCENTILE_DISC({p}, v) FROM nums") == pytest.approx(
                _ref_percentile_disc(xs, p)
            )
    finally:
        db.close()
