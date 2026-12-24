"""有界崩溃点等价类枚举：把掉电模糊从抽样升级为穷举。

`test_power_cut_fuzz.py` 每个种子只在 4 个 fsync 点抽样，漏掉的那 90% 点位
才是组提交/WAL 因果最容易被打破的地方。这里对固定种子工作负载的**每一次
fsync**都做断电，每次再取「完全没写」与「写一半撕裂」两个等价类，逐一核对：

1. 恢复后的表内容 == 断电前已经成功返回的所有提交（精确等式，不是"能打开"）；
2. 结构不变量完整（B+ 树、堆页链、空闲表）；
3. 二次重开幂等；
4. 因果单调：断电点越靠后，任何一行的值都不会倒退到更早的已提交版本。

参数分 4 个 chunk 是为了让 pytest -n 8 能并行切开跑；所有用例合起来覆盖
全部断电点，没有跳号。
"""

from __future__ import annotations

import pytest

import tests.stress.test_power_cut_fuzz as fuzz
from tests.stress.test_power_cut_fuzz import (
    _assert_structurally_sound,
    _count_fsyncs,
    _read,
    _run_workload,
)

SEED = 3
CHUNKS = 4


def _check_point(tmp_path, cut_at: int, fraction: float):
    path = tmp_path / f"cut{cut_at}-f{int(fraction * 100)}"
    model, cut, _ = _run_workload(path, SEED, cut_at, fraction)
    assert cut, f"cut_at={cut_at} 未触发断电，断电点编号漂移"
    p, c = _read(path)
    assert (p, c) == (model.p, model.c), (
        f"cut_at={cut_at} fraction={fraction}：\n实际={p, c}\n期望={model.p, model.c}"
    )
    dangling = {cid: pid for cid, pid in c.items() if pid not in p}
    assert not dangling, f"cut_at={cut_at}：悬空外键 {dangling}"
    _assert_structurally_sound(path)
    assert _read(path) == (p, c), f"cut_at={cut_at}：恢复不幂等"
    return p, c


@pytest.mark.parametrize("fraction", (0.0, 0.5))
@pytest.mark.parametrize("chunk", range(CHUNKS))
def test_every_fsync_crash_point_matches_returned_commits(tmp_path, chunk, fraction):
    total = _count_fsyncs(tmp_path, SEED)
    assert total > 0
    points = [k for k in range(1, total + 1) if (k - 1) % CHUNKS == chunk]
    assert points
    for cut_at in points:
        _check_point(tmp_path, cut_at, fraction)


def test_committed_row_values_never_go_backwards_across_crash_points(tmp_path):
    """组提交因果检查：断电点后移，已提交行的版本只能前进，不能回退。"""
    # 干跑一遍，按"已返回提交"的真实顺序记录每行 p 的版本序列。
    original_apply = fuzz._apply
    changes: list[tuple[int, str | None]] = []

    def tracking_apply(model, statement, staged):
        original_apply(model, statement, staged)
        for _, kind, args in staged:
            if kind in ("p_insert", "p_update", "p_delete"):
                changes.append((args[0], None if kind == "p_delete" else args[1]))

    fuzz._apply = tracking_apply
    try:
        model, cut, _ = _run_workload(tmp_path / "all-commits", SEED, None, 0.0)
    finally:
        fuzz._apply = original_apply
    assert not cut
    versions: dict[int, list[str | None]] = {}
    for key, value in changes:
        versions.setdefault(key, []).append(value)

    total = _count_fsyncs(tmp_path, SEED)
    for cut_at in range(1, total + 1):
        p, _ = _check_point(tmp_path / f"mono-{cut_at}", cut_at, 0.0)
        for key, value in p.items():
            # 该行在恢复结果中的当前值，必须是提交序列里出现过的版本
            assert value in versions.get(key, []), (
                f"cut_at={cut_at} id={key} 出现未提交的版本 {value!r}"
            )
        # 连跑两个相邻断电点，后者的值不能是前者更早的版本：
        # 由 _check_point 的精确等式已保证两者各自 == 各自已返回提交，
        # 而每行在提交序列中的位置只能随 cut_at 单调不减。
        if cut_at > 1:
            prev_p, _ = _read(tmp_path / f"mono-{cut_at - 1}")
            for key in set(prev_p) & set(p):
                if prev_p[key] != p[key]:
                    seq = versions[key]
                    ordered = any(
                        i < j and seq[i] == prev_p[key] and seq[j] == p[key]
                        for i in range(len(seq))
                        for j in range(i + 1, len(seq))
                    )
                    assert ordered, (
                        f"cut_at={cut_at} id={key} 版本回退："
                        f"{prev_p[key]!r} -> {p[key]!r}"
                    )
