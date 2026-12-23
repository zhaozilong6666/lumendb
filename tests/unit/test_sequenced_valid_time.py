"""``FOR VALID_TIME FROM t1 TO t2``：有效时间窗口与 sequenced 连接对齐。

理论锚点：Dignös/Böhlen/Gamper「Temporal alignment」(SIGMOD 2012) 的
snapshot reducibility / timestamp propagation，以及 Hu et al.「Computing
Complex Temporal Join Queries Efficiently」(SIGMOD 2022) 的多表有效区间相交
语义。LumenDB 已有 tuple 级 ``valid_from``/``valid_to`` 与 ``AS OF`` 单点读，
但缺少面向区间的 sequenced 连接：各表各自与查询窗口相交，并不足以推出多行
的有效区间彼此相交。本文件钉住：

1. 窗口读的左闭右开相交条件 ``valid_from < t2 AND valid_to > t1``；
2. 显式 JOIN / 逗号连接 / 多表链上的 pairwise 区间对齐（INNER 与 LEFT）；
3. 与 ``AS OF`` 单点读的一致性（点切片 ⊆ 区间窗）；
4. 错误路径（倒置区间、子句互斥、非字面量、缺列）；
5. 常量扰动差分：随机区间数据 + 随机窗口，与朴素三向交参照逐行比对。
"""

from __future__ import annotations

import random
from datetime import datetime, timezone

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError, NotSupportedError


def _ts(us: int) -> str:
    return (
        datetime.fromtimestamp(us / 1_000_000, tz=timezone.utc)
        .isoformat(sep=" ", timespec="microseconds")
        .replace("+00:00", "Z")
    )


def _setup(tmp_path):
    db = Database(tmp_path)
    db.execute(
        "CREATE TABLE a (id INT, valid_from BIGINT, valid_to BIGINT, va TEXT)"
    )
    db.execute(
        "CREATE TABLE b (id INT, valid_from BIGINT, valid_to BIGINT, vb TEXT)"
    )
    # a: id=1 两段不连续；id=2 覆盖全程
    db.execute("INSERT INTO a VALUES (1, 1000000, 2000000, 'a1')")
    db.execute("INSERT INTO a VALUES (1, 6000000, 9000000, 'a2')")
    db.execute("INSERT INTO a VALUES (2, 0, 10000000, 'a3')")
    # b: id=1 区间与 a1 交、与 a2 不交；id=2 覆盖全程
    db.execute("INSERT INTO b VALUES (1, 1500000, 3000000, 'b1')")
    db.execute("INSERT INTO b VALUES (1, 4000000, 5000000, 'b2')")
    db.execute("INSERT INTO b VALUES (2, 0, 10000000, 'b3')")
    return db


def _window(low: int, high: int) -> str:
    return f"FOR VALID_TIME FROM '{_ts(low)}' TO '{_ts(high)}'"


def test_window_half_open_bounds(tmp_path):
    db = _setup(tmp_path)
    try:
        # [1.0s, 2.0s)：下界含 a1(1.0,2.0) 与 a3；上界 2.0s 不含 a1 的 valid_to
        rows = db.execute(
            f"SELECT va FROM a {_window(1_000_000, 2_000_000)} ORDER BY va"
        )[0].rows
        assert rows == [("a1",), ("a3",)]
        # [2.0s, 3.0s)：a1 已过期，a3 仍有效
        rows = db.execute(
            f"SELECT va FROM a {_window(2_000_000, 3_000_000)} ORDER BY va"
        )[0].rows
        assert rows == [("a3",)]
        # 空交（窗口整体在历史之前）返回 0 行
        rows = db.execute(
            f"SELECT va FROM a {_window(-3_000_000, -1_000_000)}"
        )[0].rows
        assert rows == []
    finally:
        db.close()


def test_sequenced_inner_join_alignment(tmp_path):
    db = _setup(tmp_path)
    try:
        # 各表都与 [0, 10s) 相交；但 a2[6,9) 与 b2[4,5) 不交，必须排除。
        # 没有对齐时它们会被错误地作为同 id 的匹配输出。
        q = (
            f"SELECT a.va, b.vb FROM a {_window(0, 10_000_000)} "
            f"JOIN b {_window(0, 10_000_000)} ON a.id = b.id "
            "ORDER BY a.va, b.vb"
        )
        assert db.execute(q)[0].rows == [("a1", "b1"), ("a3", "b3")]
        # 逗号连接同样对齐
        q2 = (
            f"SELECT a.va, b.vb FROM a {_window(0, 10_000_000)}, "
            f"b {_window(0, 10_000_000)} WHERE a.id = b.id "
            "ORDER BY a.va, b.vb"
        )
        assert db.execute(q2)[0].rows == [("a1", "b1"), ("a3", "b3")]
    finally:
        db.close()


def test_sequenced_left_join_keeps_unmatched_left(tmp_path):
    db = _setup(tmp_path)
    try:
        # 对齐谓词必须在 ON 而非 WHERE：a2 找不到有效区间重叠的 b，
        # 仍应保留左行（右列为 NULL），不能把 LEFT JOIN 退化成 INNER。
        q = (
            f"SELECT a.va, b.vb FROM a {_window(0, 10_000_000)} "
            f"LEFT JOIN b {_window(0, 10_000_000)} ON a.id = b.id "
            "ORDER BY a.va"
        )
        assert db.execute(q)[0].rows == [
            ("a1", "b1"),
            ("a2", None),
            ("a3", "b3"),
        ]
    finally:
        db.close()


def test_sequenced_three_way_join_helly(tmp_path):
    db = _setup(tmp_path)
    try:
        db.execute(
            "CREATE TABLE c (id INT, valid_from BIGINT, valid_to BIGINT, vc TEXT)"
        )
        # c1[2.5s, 7s) 与 a1[1,2) 不交、与 b1[1.5,3) 交、与 a2[6,9) 交；
        # 一维 Helly 性质要求 (a1,b1,c1) 与 (a2,b2,c1) 都不得输出。
        db.execute("INSERT INTO c VALUES (1, 2500000, 7000000, 'c1')")
        q = (
            f"SELECT a.va, b.vb, c.vc FROM a {_window(0, 10_000_000)} "
            f"JOIN b {_window(0, 10_000_000)} ON a.id = b.id "
            f"JOIN c {_window(0, 10_000_000)} ON b.id = c.id "
            "ORDER BY a.va, b.vb, c.vc"
        )
        assert db.execute(q)[0].rows == []
    finally:
        db.close()


def test_as_of_is_point_slice_of_window(tmp_path):
    db = _setup(tmp_path)
    try:
        window = _window(1_000_000, 10_000_000)
        sliced = db.execute(
            f"SELECT a.va, b.vb FROM a FOR VALID_TIME AS OF '{_ts(1_800_000)}' "
            f"JOIN b FOR VALID_TIME AS OF '{_ts(1_800_000)}' "
            "ON a.id = b.id ORDER BY a.va, b.vb"
        )[0].rows
        assert sliced == [("a1", "b1"), ("a3", "b3")]
        widened = db.execute(
            f"SELECT a.va, b.vb FROM a {window} "
            f"JOIN b {window} ON a.id = b.id "
            "ORDER BY a.va, b.vb"
        )[0].rows
        assert set(sliced) <= set(widened)
    finally:
        db.close()


def test_valid_time_window_errors(tmp_path):
    db = _setup(tmp_path)
    try:
        with pytest.raises(NotSupportedError, match="起点必须早于"):
            db.execute(f"SELECT * FROM a {_window(5_000_000, 5_000_000)}")
        with pytest.raises(NotSupportedError, match="不能同时给出|多个 FOR VALID_TIME"):
            db.execute(
                f"SELECT * FROM a FOR VALID_TIME AS OF '{_ts(2_000_000)}' "
                f"{_window(0, 10_000_000)}"
            )
        with pytest.raises(BinderError, match="无法解析|时间字面量"):
            db.execute("SELECT * FROM a FOR VALID_TIME FROM 'bad' TO '2026-01-01'")
        db.execute("CREATE TABLE plain (id INT, v TEXT)")
        db.execute("INSERT INTO plain VALUES (1, 'x')")
        with pytest.raises(Exception, match="valid_from"):
            db.execute(f"SELECT * FROM plain {_window(0, 10_000_000)}")
    finally:
        db.close()


def test_sequenced_join_differential_random(tmp_path):
    """常量扰动差分：随机数据与窗口，对齐语义 vs 朴素三向交参照。"""
    rng = random.Random(20261223)
    db = Database(tmp_path)
    try:
        db.execute(
            "CREATE TABLE a (id INT, valid_from BIGINT, valid_to BIGINT, va TEXT)"
        )
        db.execute(
            "CREATE TABLE b (id INT, valid_from BIGINT, valid_to BIGINT, vb TEXT)"
        )
        a_rows, b_rows = [], []
        for i in range(40):
            lo = rng.randrange(-5, 20) * 1_000_000
            hi = lo + rng.randrange(1, 12) * 1_000_000
            a_rows.append((rng.randrange(3), lo, hi, f"a{i}"))
            db.execute("INSERT INTO a VALUES (%d, %d, %d, '%s')" % a_rows[-1])
        for i in range(40):
            lo = rng.randrange(-5, 20) * 1_000_000
            hi = lo + rng.randrange(1, 12) * 1_000_000
            b_rows.append((rng.randrange(3), lo, hi, f"b{i}"))
            db.execute("INSERT INTO b VALUES (%d, %d, %d, '%s')" % b_rows[-1])

        for _ in range(25):
            low = rng.randrange(-5, 20) * 1_000_000
            high = low + rng.randrange(1, 20) * 1_000_000
            win = _window(low, high)
            q = (
                f"SELECT a.va, b.vb FROM a {win} "
                f"JOIN b {win} ON a.id = b.id "
                "ORDER BY a.va, b.vb"
            )
            actual = db.execute(q)[0].rows
            expected = sorted(
                (va, vb)
                for ai, alo, ahi, va in a_rows
                for bi, blo, bhi, vb in b_rows
                if ai == bi
                and alo < high and ahi > low
                and blo < high and bhi > low
                and alo < bhi and blo < ahi
            )
            assert actual == expected
    finally:
        db.close()


def _between(low: int, high: int) -> str:
    return f"FOR VALID_TIME BETWEEN '{_ts(low)}' AND '{_ts(high)}'"


def test_valid_time_between_closed_upper_bound(tmp_path):
    db = _setup(tmp_path)
    try:
        # [1.0s, 2.0s] 闭区间：a1 的 valid_to=2.0s 仍在窗口内，与 FROM..TO 相反。
        rows = db.execute(
            f"SELECT va FROM a {_between(1_000_000, 2_000_000)} ORDER BY va"
        )[0].rows
        assert rows == [("a1",), ("a3",)]
        # 窗口 [2.0s, 2.0s]：a1 的 valid_from=2.0s 不在窗口内（行本身左闭右开），
        # a3 覆盖 2.0s，故只剩 a3。
        assert db.execute(
            f"SELECT va FROM a {_between(2_000_000, 2_000_000)}"
        )[0].rows == [("a3",)]
        # 闭区间 BETWEEN 允许起点等于终点；a3 覆盖 9.0s，仍命中。
        assert db.execute(
            f"SELECT va FROM a {_between(9_000_000, 9_000_000)}"
        )[0].rows == [("a3",)]
    finally:
        db.close()


def test_valid_time_between_sequenced_join(tmp_path):
    db = _setup(tmp_path)
    try:
        q = (
            f"SELECT a.va, b.vb FROM a {_between(0, 10_000_000)} "
            f"JOIN b {_between(0, 10_000_000)} ON a.id = b.id "
            "ORDER BY a.va, b.vb"
        )
        assert db.execute(q)[0].rows == [("a1", "b1"), ("a3", "b3")]
        # 每表可用不同读法：a 用 BETWEEN，b 用 FROM..TO。
        q2 = (
            f"SELECT a.va, b.vb FROM a {_between(0, 10_000_000)} "
            f"JOIN b {_window(0, 10_000_000)} ON a.id = b.id "
            "ORDER BY a.va, b.vb"
        )
        assert db.execute(q2)[0].rows == [("a1", "b1"), ("a3", "b3")]
    finally:
        db.close()


def test_valid_time_all_reads_full_history(tmp_path):
    db = _setup(tmp_path)
    try:
        assert db.execute(
            "SELECT va FROM a FOR ALL VALID_TIME ORDER BY va"
        )[0].rows == [("a1",), ("a2",), ("a3",)]
        assert db.execute(
            "SELECT a.va, b.vb FROM a FOR ALL VALID_TIME "
            "JOIN b FOR ALL VALID_TIME ON a.id = b.id ORDER BY a.va, b.vb"
        )[0].rows == [
            ("a1", "b1"),
            ("a1", "b2"),
            ("a2", "b1"),
            ("a2", "b2"),
            ("a3", "b3"),
        ]
    finally:
        db.close()


def test_valid_time_duplicate_and_between_errors(tmp_path):
    db = _setup(tmp_path)
    try:
        for bad in (
            "SELECT * FROM a FOR VALID_TIME AS OF '2026-01-01' "
            "FOR ALL VALID_TIME",
            "SELECT * FROM a FOR ALL VALID_TIME "
            f"{_between(0, 10_000_000)}",
            f"SELECT * FROM a {_window(0, 10_000_000)} "
            f"{_between(0, 10_000_000)}",
        ):
            with pytest.raises(NotSupportedError, match="多个 FOR VALID_TIME"):
                db.execute(bad)
        with pytest.raises(NotSupportedError, match="起点不能晚于终点"):
            db.execute(f"SELECT * FROM a {_between(5_000_000, 4_000_000)}")
        with pytest.raises(NotSupportedError, match="只支持时间字面量"):
            db.execute(
                "SELECT * FROM a FOR VALID_TIME BETWEEN '2026-01-01' AND id"
            )
    finally:
        db.close()


def test_valid_time_unbounded_sentinels(tmp_path):
    """START_OF_TIME / END_OF_TIME 表示有效时间轴的无界端（Stratum 哨兵）。"""
    db = _setup(tmp_path)
    try:
        # 全历史窗口与 FOR ALL VALID_TIME 等价。
        q = (
            "SELECT va FROM a "
            "FOR VALID_TIME FROM START_OF_TIME TO END_OF_TIME ORDER BY va"
        )
        assert db.execute(q)[0].rows == [("a1",), ("a2",), ("a3",)]
        assert db.execute(
            "SELECT va FROM a FOR ALL VALID_TIME ORDER BY va"
        )[0].rows == [("a1",), ("a2",), ("a3",)]
        # 只抬下界 / 只压上界：哨兵无需特判，仍走同一组相交谓词。
        assert db.execute(
            f"SELECT va FROM a FOR VALID_TIME FROM START_OF_TIME TO '{_ts(2_000_000)}' "
            "ORDER BY va"
        )[0].rows == [("a1",), ("a3",)]
        assert db.execute(
            f"SELECT va FROM a FOR VALID_TIME FROM '{_ts(8_000_000)}' TO END_OF_TIME "
            "ORDER BY va"
        )[0].rows == [("a2",), ("a3",)]
        # 带引号的哨兵字符串与裸标识符等价；BETWEEN 闭区间同样接受哨兵。
        assert db.execute(
            "SELECT va FROM a "
            "FOR VALID_TIME BETWEEN 'START_OF_TIME' AND 'END_OF_TIME' ORDER BY va"
        )[0].rows == [("a1",), ("a2",), ("a3",)]
    finally:
        db.close()


def test_valid_time_sentinel_in_sequenced_join(tmp_path):
    db = _setup(tmp_path)
    try:
        q = (
            "SELECT a.va, b.vb FROM a "
            "FOR VALID_TIME FROM START_OF_TIME TO END_OF_TIME "
            "JOIN b FOR ALL VALID_TIME ON a.id = b.id "
            "ORDER BY a.va, b.vb"
        )
        assert db.execute(q)[0].rows == [
            ("a1", "b1"), ("a1", "b2"), ("a2", "b1"),
            ("a2", "b2"), ("a3", "b3"),
        ]
    finally:
        db.close()
