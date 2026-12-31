"""零成本 NDV 元数据估计 oracle（arXiv:2603.24606）。

验证六件事：
1. Eq 1/2/3 字典规模反演的往返精度；
2. Eq 7/8/9 coupon collector 反演的往返精度与 m≥n 的 inf 封顶语义；
3. Eq 10–12 分布检测器对 sorted / well-spread 的分类；
4. Eq 13/14 混合与上界（N−nulls 封顶、整数范围界）、plain 段下界语义；
5. NC2 检测器换向：均匀列字典反演远优于 min/max，排序列反之——
   证明路由/混合在做实事，杀死「恒用同一估计器」的退化实现；
6. 引擎端到端：autostats 阈值触发元数据刷新，零堆扫描（NC1），
   刷新值单调逼近真值（NC3），UPDATE 破坏有效性后回退精确 ANALYZE。
"""

import math
import random
from pathlib import Path

import pytest

from lumendb.catalog.ndv import (
    ColumnSegments,
    SegmentInfo,
    classify_distribution,
    coupon_ndv,
    dictionary_ndv,
    estimate_column,
)
from lumendb.engine.database import Database
from lumendb.storage.heap import HeapFile


def _seg(rows, nulls, size, mn, mx, plain=False):
    return SegmentInfo(rows=rows, nulls=nulls, size=size, plain=plain, min=mn, max=mx)


def test_dictionary_equation_round_trip():
    # 先按 Eq 1 合成 S，再反演，必须还原 ndv
    for ndv in (1, 2, 10, 100, 10_000, 1_000_000):
        for len_value, rows in ((8.0, 1_000), (8.0, 10_000), (13.0, 5_000)):
            s = ndv * len_value + rows * math.ceil(math.log2(ndv)) / 8.0
            segment = _seg(rows=rows, nulls=0, size=int(round(s)), mn=1, mx=ndv)
            est = dictionary_ndv(segment, len_value)
            assert est is not None
            assert abs(est - ndv) / ndv < 0.01, (ndv, len_value, rows, est)


def test_coupon_inversion_round_trip():
    # E[m] = D(1−e^{−n/D})（Eq 7）整型化后反演，n≥100 时量化误差可忽略
    for truth, n in ((500, 200), (2000, 300), (50, 100), (5000, 400)):
        m = int(round(truth * (1.0 - math.exp(-n / truth))))
        assert m >= 1
        est = coupon_ndv(n, m)
        assert est is not None and not math.isinf(est)
        assert abs(est - truth) / truth < 0.05, (truth, n, m, est)


def test_coupon_m_ge_n_is_inf_capped_by_rows():
    # 排序且整列唯一：每段 min 互不相同（m=n）→ 无有限解 → 封顶 N−nulls
    assert coupon_ndv(10, 10) == math.inf
    est = estimate_column(
        [_seg(100, 0, 9000, i * 100 + 1, i * 100 + 100) for i in range(10)],
        total_rows=1000,
        total_nulls=0,
        is_integer=True,
    )
    assert est.ndv == 1000  # inf 被 Eq 13 封顶为行数，恰好是真值


def test_detector_classification():
    # 排序：相邻段范围不重叠且单调
    sorted_ranges = [_seg(10, 0, 80, i * 10 + 1, i * 10 + 10) for i in range(10)]
    assert classify_distribution(sorted_ranges) == "sorted"
    # 均匀：随机值域大幅重叠
    rng = random.Random(7)
    overlap = [
        _seg(100, 0, 900, rng.randint(1, 40), rng.randint(60, 100))
        for _ in range(12)
    ]
    assert classify_distribution(overlap) == "well-spread"


def test_hybrid_takes_max_and_int_bound(tmp_path=None):
    # 字典信号低估（排序数据）时混合取 min/max 侧；整数列受 max−min+1 约束
    sorted_segs = [_seg(100, 0, 875, i * 10 + 1, i * 10 + 10) for i in range(10)]
    est = estimate_column(sorted_segs, 1000, 0, is_integer=True)
    assert est.distribution == "sorted"
    assert est.dict_ndv is not None and est.dict_ndv < 300  # 字典反演低估
    assert est.ndv == est.dict_ndv.__int__() or est.ndv >= est.dict_ndv  # 取大者
    # 整数范围界：值只有 {1, 2} 时 ndv 不可能超过 2
    tiny = [_seg(50, 0, 110, 1, 2), _seg(50, 0, 110, 1, 2)]
    est2 = estimate_column(tiny, 100, 0, is_integer=True)
    assert est2.ndv <= 2


def test_plain_segment_is_lower_bound_only():
    # 字典超阈值的段按 plain 记账：size 无字典信息，只给下界
    plain = _seg(2000, 0, 16000, "a", "z", plain=True)
    est = estimate_column([plain], 2000, 0, is_text=True)
    assert est.lower_bound_only is True


def test_nc2_detector_swap_both_directions():
    rng = random.Random(11)
    # 均匀列（D=20，10 段×100 行 iid，well-spread：每段见到几乎全部不同值）：
    # 字典反演准，min/max 低估
    uniform_segs = []
    for _ in range(10):
        values = [rng.randint(1, 20) for _ in range(100)]
        distinct = len(set(values))
        size = int(distinct * 8 + 100 * math.ceil(math.log2(distinct)) / 8)
        uniform_segs.append(_seg(100, 0, size, min(values), max(values)))
    est_u = estimate_column(uniform_segs, 1000, 0, is_integer=True)
    err_dict = abs(est_u.dict_ndv - 20) / 20
    err_mm = abs(est_u.minmax_ndv - 20) / 20
    assert err_dict < 0.15
    assert err_mm > 2 * err_dict  # min/max 在均匀数据上差得多
    # 排序列（1..1000 每段连续 100 个）：min/max 封顶精确，字典低估
    sorted_segs = [
        _seg(100, 0, int(100 * 8 + 100 * math.ceil(math.log2(100)) / 8),
             i * 100 + 1, i * 100 + 100)
        for i in range(10)
    ]
    est_s = estimate_column(sorted_segs, 1000, 0, is_integer=True)
    assert est_s.minmax_ndv == math.inf  # m=n → 封顶
    assert est_s.ndv == 1000
    assert est_s.dict_ndv < 300  # 字典反演只看到段内 100 个不同值
    assert est_s.dict_ndv is not None and (1000 - est_s.dict_ndv) / 1000 > 0.7


def _db(tmp_path):
    db = Database(Path(tmp_path) / "db")
    db.execute_one("CREATE TABLE t (uid INTEGER, cid INTEGER, tag TEXT)")
    return db


def test_engine_autostats_metadata_refresh_nc1_nc3(tmp_path):
    db = _db(tmp_path)
    db.execute_one("INSERT INTO t VALUES (1, 1, 'a')")
    db.execute_one("ANALYZE TABLE t")
    executor = db.executor
    table = executor._catalog.get_table("t")
    stale_nd = table.column_stats["uid"].n_distinct  # 1 行时代的陈旧值
    assert executor._ndv_stats["t"]["valid"] is True

    # NC1：零读数据——把堆扫描替换为直接失败，跨阈值的 INSERT 必须成功
    # （元数据刷新路径不 scan；若回退 ANALYZE 会炸出 AssertionError）
    def no_scan(*args, **kwargs):
        raise AssertionError("元数据刷新不应读取数据页")
    original_scan = HeapFile.scan
    rng = random.Random(1)
    HeapFile.scan = no_scan
    try:
        for i in range(2000):
            db.execute_one(
                f"INSERT INTO t VALUES ({100 + i}, {rng.randint(1, 50)}, 'v{i % 7}')"
            )
    finally:
        HeapFile.scan = original_scan
    table = executor._catalog.get_table("t")
    uid_nd = table.column_stats["uid"].n_distinct
    cid_nd = table.column_stats["cid"].n_distinct
    # NC3：刷新值必须比陈旧值更接近真值
    assert abs(uid_nd - 2001) < abs(stale_nd - 2001)
    assert abs(cid_nd - 50) <= 5
    assert abs(uid_nd - 2001) / 2001 < 0.15
    # xBound 保守哨兵：样本行数非零，硬下界不使用估计值
    assert table.stats_sample_rows >= 1
    # autostats 契约：不存在跨过阈值却没刷新的账（刷新即清零）
    threshold = max(50, int(table.stats_rows * 0.10))
    assert table.rows_modified_since_analyze < threshold
    # UPDATE 破坏元数据有效性
    db.execute_one("UPDATE t SET tag = 'x' WHERE uid = 100")
    assert executor._ndv_stats["t"]["valid"] is False
    # 再跨阈值时回退精确 ANALYZE（不再有 zero-read 假设）：恢复精确统计
    for i in range(2000, 2600):
        db.execute_one(f"INSERT INTO t VALUES ({100 + i}, {rng.randint(1, 50)}, 'w{i % 5}')")
    table = executor._catalog.get_table("t")
    uid = table.column_stats["uid"]
    # 回退路径是全量 ANALYZE：直方图重建、max_value 更新到最新扫描
    # （元数据刷新只动 n_distinct/null_frac，保留旧 max_value）。
    assert uid.max_value >= 2500
    assert uid.n_distinct >= 2400


def test_engine_metadata_invalidated_by_delete_and_upsert(tmp_path):
    db = _db(tmp_path)
    db.execute_one("INSERT INTO t VALUES (1, 1, 'a')")
    db.execute_one("DELETE FROM t WHERE uid = 1")
    executor = db.executor
    # 注册在首行插入时已发生；DELETE 后即使再插入也不恢复有效性
    db.execute_one("INSERT INTO t VALUES (2, 2, 'b')")
    assert executor._ndv_stats["t"]["valid"] is False


def test_reopened_table_never_registers(tmp_path):
    db = _db(tmp_path)
    db.execute_one("INSERT INTO t VALUES (1, 1, 'a')")
    db.execute_one("INSERT INTO t VALUES (2, 2, 'b')")
    assert db.executor._ndv_stats["t"]["valid"] is True
    # 重开库：表带 2 行存量，新会话注册即失效
    db.close()
    reopened = Database(Path(tmp_path) / "db")
    reopened.execute_one("INSERT INTO t VALUES (3, 3, 'c')")
    assert reopened.executor._ndv_stats["t"]["valid"] is False
