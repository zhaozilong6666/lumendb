"""双时态正交性 oracle（SQL:2011 / 双时态基准映射）。"""
from __future__ import annotations

import tempfile
from datetime import datetime, timezone
from pathlib import Path

import pytest

from lumendb.engine.database import Database
from lumendb.errors import LumenError

SECONDS = 1_000_000


def _ts(us: int) -> str:
    return (
        datetime.fromtimestamp(us / SECONDS, tz=timezone.utc)
        .isoformat(sep=" ", timespec="microseconds")
        .replace("+00:00", "Z")
    )


def _lit(v):
    if v is None:
        return "NULL"
    return f"'{v}'" if isinstance(v, str) else str(v)


def _insert(db: Database, table: str, row):
    db.execute_one(
        f"INSERT INTO {table} VALUES ({', '.join(_lit(x) for x in row)})"
    )


INITIAL = [
    (1, 1, "v1", 1 * SECONDS, 3 * SECONDS),
    (2, 2, "v2", 2 * SECONDS, 5 * SECONDS),
    (3, 3, "v3", 0, 4 * SECONDS),
    (4, None, "v4", 1 * SECONDS, 2 * SECONDS),
    (5, 5, "v5", 3 * SECONDS, 6 * SECONDS),
    (6, 1, "v6", 0, 1 * SECONDS),
    (7, 7, "v7", 4 * SECONDS, 7 * SECONDS),
    (8, 2, "v8", 2 * SECONDS, 3 * SECONDS),
]


def _commit_lsn(db: Database) -> int:
    return db.txns.commit_log()[-1][1]


@pytest.fixture
def bitemporal_db():
    db = Database(Path(tempfile.mkdtemp()) / "bitemporal")
    snapshots: dict[int, dict[int, tuple]] = {}
    for table in ("bt_plain", "bt_idx"):
        db.execute_one(
            f"CREATE TABLE {table} (id INT PRIMARY KEY, a INT, v TEXT, "
            "valid_from BIGINT, valid_to BIGINT)"
        )
        for row in INITIAL:
            _insert(db, table, row)
        if table == "bt_idx":
            db.execute_one("CREATE INDEX ix_a ON bt_idx (a)")
            db.execute_one("CREATE INDEX ix_vf ON bt_idx (valid_from)")
            db.execute_one("ANALYZE bt_idx")
        db.execute_one("ANALYZE bt_plain")
    snapshots[_commit_lsn(db)] = {r[0]: r for r in INITIAL}

    # S1: 回溯修正 id=1 的有效区间（事务时间新版本，有效时间旧区间）
    for table in ("bt_plain", "bt_idx"):
        db.execute_one(
            f"UPDATE {table} SET v = 'v1_correction', valid_from = 500000, "
            "valid_to = 3500000 WHERE id = 1"
        )
    s1 = _commit_lsn(db)
    st = dict(snapshots[max(snapshots)])
    st[1] = (1, 1, "v1_correction", 500000, 3500000)
    snapshots[s1] = st

    # S2: 回溯修正 id=2 的 a 与上界
    for table in ("bt_plain", "bt_idx"):
        db.execute_one(
            f"UPDATE {table} SET a = 9, valid_to = 6000000 WHERE id = 2"
        )
    s2 = _commit_lsn(db)
    st = dict(snapshots[max(snapshots)])
    st[2] = (2, 9, "v2", 2 * SECONDS, 6000000)
    snapshots[s2] = st

    # S3: 删除 id=3，插入历史区间 id=9
    for table in ("bt_plain", "bt_idx"):
        db.execute_one(f"DELETE FROM {table} WHERE id = 3")
        _insert(db, table, (9, 3, "v9", 1500000, 4500000))
    s3 = _commit_lsn(db)
    st = dict(snapshots[max(snapshots)])
    del st[3]
    st[9] = (9, 3, "v9", 1500000, 4500000)
    snapshots[s3] = st

    # S4: 第二次回溯修正 id=1
    for table in ("bt_plain", "bt_idx"):
        db.execute_one(
            f"UPDATE {table} SET valid_to = 2500000 WHERE id = 1"
        )
    s4 = _commit_lsn(db)
    st = dict(snapshots[max(snapshots)])
    st[1] = (1, 1, "v1_correction", 500000, 2500000)
    snapshots[s4] = st

    yield db, snapshots
    db.close()


VALID_TIMES = [500_000, 1_000_000, 1_500_000, 2_000_000, 2_500_000,
               3_000_000, 3_500_000, 4_000_000, 5_000_000, 6_500_000]


def _rows(db: Database, sql: str):
    try:
        return ("ok", [tuple(r) for r in db.execute_one(sql).rows])
    except LumenError as exc:
        return ("err", type(exc).__name__, str(exc))


def _expected(snapshot: dict[int, tuple], v_us: int):
    return [
        (r[0], r[1], r[2])
        for r in snapshot.values()
        if r[3] <= v_us < r[4]
    ]


@pytest.mark.parametrize("v_us", VALID_TIMES, ids=[str(x) for x in VALID_TIMES])
def test_dual_axis_matches_independent_model(bitemporal_db, v_us):
    db, snapshots = bitemporal_db
    for s, snap in snapshots.items():
        expected = _expected(snap, v_us)
        for table in ("bt_plain", "bt_idx"):
            q1 = (
                f"SELECT id, a, v FROM {table} AS OF SYSTEM TIME LSN {s} "
                f"FOR VALID_TIME AS OF '{_ts(v_us)}' ORDER BY id"
            )
            q2 = (
                f"SELECT id, a, v FROM {table} FOR VALID_TIME AS OF '{_ts(v_us)}' "
                f"AS OF SYSTEM TIME LSN {s} ORDER BY id"
            )
            q3 = (
                f"SELECT id, a, v FROM {table} AS OF SYSTEM TIME LSN {s} "
                f"WHERE valid_from <= {v_us} AND valid_to > {v_us} ORDER BY id"
            )
            assert _rows(db, q1) == ("ok", expected), (s, v_us, q1)
            assert _rows(db, q2) == ("ok", expected), (s, v_us, q2)
            assert _rows(db, q3) == ("ok", expected), (s, v_us, q3)


@pytest.mark.parametrize("s_idx", [0, 1, 2, 3, 4])
def test_valid_time_window_additivity(bitemporal_db, s_idx):
    db, snapshots = bitemporal_db
    s, snap = sorted(snapshots.items())[s_idx]
    bounds = [0, 1 * SECONDS, 2 * SECONDS, 4 * SECONDS, 8 * SECONDS]
    for low, mid, high in zip(bounds, bounds[1:], bounds[2:]):
        full = _rows(
            db, f"SELECT id, a, v FROM bt_idx AS OF SYSTEM TIME LSN {s} "
                f"FOR VALID_TIME FROM '{_ts(low)}' TO '{_ts(high)}' ORDER BY id"
        )
        left = _rows(
            db, f"SELECT id, a, v FROM bt_idx AS OF SYSTEM TIME LSN {s} "
                f"FOR VALID_TIME FROM '{_ts(low)}' TO '{_ts(mid)}' ORDER BY id"
        )
        right = _rows(
            db, f"SELECT id, a, v FROM bt_idx AS OF SYSTEM TIME LSN {s} "
                f"FOR VALID_TIME FROM '{_ts(mid)}' TO '{_ts(high)}' ORDER BY id"
        )
        assert full[0] == left[0] == right[0] == "ok"
        # 窗口读返回「与窗口相交的行」而非按有效时间切分的行，因此是集合并
        # 而非多重集相加：跨窗口边界仍有效的行会在两个子窗口都出现。
        assert set(full[1]) == set(left[1]) | set(right[1]), (s, low, mid, high)
        assert set(left[1]) <= set(full[1]) and set(right[1]) <= set(full[1])
        assert len(set(full[1])) == len(full[1])


def test_negative_control_wrong_half_open_boundary(bitemporal_db):
    db, snapshots = bitemporal_db
    s = sorted(snapshots)[0]
    # 边界 2s：valid_to = 2s 的行必须被排除，>= 会误含。
    sql = (
        f"SELECT id FROM bt_plain AS OF SYSTEM TIME LSN {s} "
        f"WHERE valid_from <= {2 * SECONDS} AND valid_to >= {2 * SECONDS} "
        "ORDER BY id"
    )
    expected = _rows(
        db, f"SELECT id FROM bt_plain AS OF SYSTEM TIME LSN {s} "
            f"FOR VALID_TIME AS OF '{_ts(2 * SECONDS)}' ORDER BY id"
    )
    assert _rows(db, sql) != expected


def test_point_slice_subset_and_between_closed_upper_bound(bitemporal_db):
    db, snapshots = bitemporal_db
    s, snap = sorted(snapshots.items())[0]
    low, mid, high = 1 * SECONDS, 2 * SECONDS, 3 * SECONDS
    point = _rows(
        db, f"SELECT id, a, v FROM bt_idx AS OF SYSTEM TIME LSN {s} "
            f"FOR VALID_TIME AS OF '{_ts(mid)}' ORDER BY id"
    )
    window = _rows(
        db, f"SELECT id, a, v FROM bt_idx AS OF SYSTEM TIME LSN {s} "
            f"FOR VALID_TIME FROM '{_ts(low)}' TO '{_ts(high)}' ORDER BY id"
    )
    assert point[0] == window[0] == "ok"
    assert set(point[1]) <= set(window[1])

    # BETWEEN 把查询窗口上界放宽为 valid_from <= high，比 FROM..TO 多出的行
    # 恰好是 valid_from == high 且 valid_to > low 的行（零长有效区间端点）。
    closed = _rows(
        db, f"SELECT id, a, v FROM bt_idx AS OF SYSTEM TIME LSN {s} "
            f"FOR VALID_TIME BETWEEN '{_ts(low)}' AND '{_ts(high)}' ORDER BY id"
    )
    assert closed[0] == "ok"
    expected_extra = {
        (r[0], r[1], r[2])
        for r in snap.values()
        if r[3] == high and r[4] > low
    }
    assert set(closed[1]) - set(window[1]) == expected_extra
    assert set(closed[1]) == set(window[1]) | expected_extra


@pytest.mark.parametrize("s_idx", [0, 1, 2, 3, 4])
def test_full_valid_window_matches_system_snapshot(bitemporal_db, s_idx):
    db, snapshots = bitemporal_db
    s, snap = sorted(snapshots.items())[s_idx]
    all_rows = sorted((r[0], r[1], r[2]) for r in snap.values())
    got = _rows(
        db,
        f"SELECT id, a, v FROM bt_idx AS OF SYSTEM TIME LSN {s} "
        "FOR VALID_TIME FROM START_OF_TIME TO END_OF_TIME ORDER BY id",
    )
    assert got == ("ok", all_rows)
