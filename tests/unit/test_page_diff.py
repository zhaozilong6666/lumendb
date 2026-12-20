"""``_diff_ranges`` 的等价性与边界。

这条函数决定"一次页写进 WAL 的字节区间"，写错的两个方向都很贵：

* 少报区间 → **WAL 恢复出来是错页**（断电后数据静默损坏）；
* 多报区间 → WAL 变大、恢复变慢（不报错，只是退化）。

所以这里不放宽任何断言，而是用**原实现**（逐字节游程 + 间隔 < 8 合并）当参考，
对随机与对抗性输入逐例对拍：两边输出必须完全一致。

顺便钉住性能判据：它曾经在每条 INSERT 上吃掉 0.36ms（占非 fsync CPU 的三分之一），
退化回"逐字节扫满整页"的写法会被 `test_large_equal_page_is_cheap` 拦住。
"""

from __future__ import annotations

import random
import time

import pytest

from lumendb.storage.btree import _diff_ranges


def _reference(old: bytes, new: bytes) -> list[tuple[int, int]]:
    """改造前的实现（逐字节扫满整页），只作为对拍基准，不要拿去用。"""
    size = len(old)
    ranges: list[tuple[int, int]] = []
    i = 0
    while i < size:
        if old[i] == new[i]:
            i += 1
            continue
        start = i
        end = i + 1
        i += 1
        while i < size:
            if old[i] != new[i]:
                end = i + 1
                i += 1
                continue
            j = i
            while j < size and old[j] == new[j]:
                j += 1
            if j - i >= 8 or j >= size:
                break
            i = j
        ranges.append((start, end))
    return ranges


PAGE = 4096


def _apply(old: bytes, new: bytes, ranges: list[tuple[int, int]]) -> bytes:
    """按区间把 new 的字节贴到 old 上：用来验证"区间确实覆盖了所有变化"。"""
    out = bytearray(old)
    for start, end in ranges:
        out[start:end] = new[start:end]
    return bytes(out)


class TestEquivalence:
    """与参考实现逐例对拍。"""

    @pytest.mark.parametrize("seed", range(40))
    def test_random_pages_match_reference(self, seed: int):
        rng = random.Random(seed)
        for _ in range(50):
            old = bytes(rng.randrange(256) for _ in range(PAGE))
            # 只改少数几个位置：这是真实页写的形状（插入一条记录）
            new = bytearray(old)
            for _ in range(rng.randrange(0, 6)):
                new[rng.randrange(PAGE)] = rng.randrange(256)
            new = bytes(new)
            assert _diff_ranges(old, new) == _reference(old, new)

    @pytest.mark.parametrize("seed", range(10))
    def test_sparse_multi_region_matches_reference(self, seed: int):
        """多个相隔很远的区段（页头 + 记录区 + 槽位目录）。"""
        rng = random.Random(1000 + seed)
        old = bytes(rng.randrange(256) for _ in range(PAGE))
        new = bytearray(old)
        for base in (0, 40, 2000, PAGE - 6):
            for offset in range(rng.randrange(1, 5)):
                new[base + offset] = (new[base + offset] + 1) % 256
        new = bytes(new)
        assert _diff_ranges(old, new) == _reference(old, new)

    def test_page_fully_different(self):
        old = bytes(PAGE)
        new = bytes([1]) * PAGE
        assert _diff_ranges(old, new) == _reference(old, new) == [(0, PAGE)]

    def test_identical_pages(self):
        old = bytes(range(256)) * (PAGE // 256)
        assert _diff_ranges(old, old) == []

    def test_all_changed_pages_are_seen_in_full(self):
        """区分度最低的对拍：随机全页改写（两个方向都要一致）。"""
        rng = random.Random(7)
        for _ in range(20):
            old = bytes(rng.randrange(2) for _ in range(PAGE))
            new = bytes(rng.randrange(2) for _ in range(PAGE))
            assert _diff_ranges(old, new) == _reference(old, new)


class TestGapBoundary:
    """间隔合并的边界：< 8 合并，>= 8 断开。"""

    def _pair(self, gap: int) -> tuple[bytes, bytes]:
        old = bytearray(PAGE)
        new = bytearray(PAGE)
        new[100] = 1  # 第一处变化
        new[101 + gap] = 1  # 与第一处相隔 gap 个相同字节
        return bytes(old), bytes(new)

    @pytest.mark.parametrize("gap", [0, 1, 6, 7])
    def test_short_gap_merges_into_one_range(self, gap: int):
        old, new = self._pair(gap)
        ranges = _diff_ranges(old, new)
        assert ranges == [(100, 102 + gap)]
        assert ranges == _reference(old, new)

    @pytest.mark.parametrize("gap", [8, 9, 31, 32, 33])
    def test_long_gap_splits_into_two_ranges(self, gap: int):
        old, new = self._pair(gap)
        ranges = _diff_ranges(old, new)
        assert ranges == [(100, 101), (101 + gap, 102 + gap)]
        assert ranges == _reference(old, new)

    @pytest.mark.parametrize("gap", [7, 8])
    def test_gap_spanning_a_block_boundary(self, gap: int):
        """变化点跨在 32 字节块边界上时，合并判据不能被块截断。"""
        start = 30  # 让第二处变化落在下一块里
        old = bytearray(PAGE)
        new = bytearray(PAGE)
        new[start] = 1
        new[start + 1 + gap] = 1
        old, new = bytes(old), bytes(new)
        assert _diff_ranges(old, new) == _reference(old, new)


class TestCoverageSafety:
    """把区间贴回去必须得到新页——少报一个字节就是断电后的静默损坏。"""

    @pytest.mark.parametrize("seed", range(10))
    def test_ranges_fully_reconstruct_the_new_page(self, seed: int):
        rng = random.Random(2000 + seed)
        for _ in range(30):
            old = bytes(rng.randrange(256) for _ in range(PAGE))
            new = bytearray(old)
            for _ in range(rng.randrange(1, 8)):
                new[rng.randrange(PAGE)] = rng.randrange(256)
            new = bytes(new)
            assert _apply(old, new, _diff_ranges(old, new)) == new

    def test_length_mismatch_is_conservative_not_silent(self):
        """长度不等是调用方 bug：整页算变化，绝不返回空（否则 WAL 会漏写）。"""
        assert _diff_ranges(b"\x00" * 16, b"\x00" * 8) == [(0, 16)]


def _best_of(fn, rounds: int, repeats: int = 3) -> float:
    """跑 ``repeats`` 轮、每轮 ``rounds`` 次，取最快的一轮（毫秒/次）。

    取最小值而不是平均：CI 机器与本地机器负载差异极大，平均值会被偶发抢占
    拖长，最小值更接近"这条函数本身的成本"。
    """
    best = float("inf")
    for _ in range(repeats):
        started = time.perf_counter()
        for _ in range(rounds):
            fn()
        best = min(best, (time.perf_counter() - started) / rounds * 1000.0)
    return best


def test_large_equal_page_is_cheap():
    """页基本没变时必须是 O(页/块) 的 C 层比较，不能退化回逐字节扫满整页。

    判据用**相对倍数**（相对同文件里的参考实现），不用墙钟绝对值：
    绝对值随机器和负载漂移，同一份代码在本地 0.023ms、在 CI 上跑到 0.088ms
    就被判红——测的是噪声，不是退化。倍数才是这条函数真正的不变量：
    实测块大小 32 时快 15x，退到 1 时只剩 0.9x（等于和参考实现一样慢）。
    阈值取 4x：给正常实现留足余量，退化实现无论如何过不去。
    """
    old = bytes(PAGE)
    new = bytearray(old)
    new[2000] = 1
    new = bytes(new)

    fast = _best_of(lambda: _diff_ranges(old, new), rounds=200)
    slow = _best_of(lambda: _reference(old, new), rounds=10)

    ratio = slow / fast
    assert ratio >= 4.0, (
        f"页 diff 退化：比逐字节参考实现只快 {ratio:.1f}x"
        f"（{fast:.3f} ms/次 vs {slow:.3f} ms/次，要求 ≥ 4x）"
    )
