"""IBLT 先测量后解码 oracle（arXiv:2608.26537）。

验证四件事：
1. 精确恢复：自定径协调在 d∈{0..4096} × 三种符号构成下精确返回 A△B；
2. Thm 2.1/2.2 无偏测量：d̂ 均值 = d、方差 ≈ 2d(d−1)/(M−1)；
3. peel 校验 fail-safe：损坏格不得静默返回伪差异；
4. 负向对照：未中心化能量单侧漂移可检出、过载单轮必须显式报未完成。
"""

import random

import pytest

from lumendb.replication.iblt import (
    IBLT,
    ReconciliationIncomplete,
    chi2_lower_quantile,
    self_sizing_reconcile,
)

_PATTERNS = {"one-sided": 1, "balanced": 2, "skewed": 3}


def _sets(d: int, pattern: str, rng: random.Random):
    u = rng.sample(range(1, 1 << 62), 2 * d + 8)
    if pattern == "one-sided":
        return set(u[:d]), set()
    if pattern == "balanced":
        return set(u[: d // 2]), set(u[d // 2 : d])
    dp = max(1, int(d * 0.8)) if d else 0
    return set(u[:dp]), set(u[dp:d])


@pytest.mark.parametrize("pattern", ["one-sided", "balanced", "skewed"])
@pytest.mark.parametrize("d", [0, 1, 2, 8, 64, 512, 4096])
def test_self_sizing_exact_reconciliation_grid(d, pattern):
    rng = random.Random(1000 * d + _PATTERNS[pattern])
    if d == 0:
        a = b = set()
    else:
        a, b = _sets(d, pattern, rng)
    got_ab, got_ba = self_sizing_reconcile(a, b, seed=1234 + d, delta=0.01)
    assert got_ab == sorted(a - b)
    assert got_ba == sorted(b - a)


def test_measure_unbiased_then_peel_exact():
    """固定 m 下先测量后解码：d̂ 落在无偏均值的高概率带，peel 精确。"""
    rng = random.Random(7)
    a, b = _sets(64, "balanced", rng)
    m = 6 * 64 + 32
    ib = IBLT.diff_of(a, b, m, 3, seed=11)
    d_hat = ib.measure()
    # RSD ≈ sqrt(2/(M−1)) ≈ 7%，64±16 已是 >3σ 包络
    assert 48.0 < d_hat < 80.0
    assert ib.peel() == (sorted(a - b), sorted(b - a))


def test_theorem_2_1_and_2_2_unbiasedness_variance():
    """200 个随机映射下 E[d̂|s]=d、Var(d̂)≈2d(d−1)/(M−1)。"""
    rng = random.Random(2026)
    d, m, k, n = 32, 256, 3, 200
    a = set(rng.sample(range(1, 1 << 62), d))  # 固定单侧符号构成
    ests = [
        IBLT.diff_of(a, set(), m, k, seed=10_000 + s).measure() for s in range(n)
    ]
    mean = sum(ests) / n
    var = sum((e - mean) ** 2 for e in ests) / (n - 1)
    theo_var = 2 * d * (d - 1) / (m - 1)  # ≈ 7.72
    assert abs(mean - d) < 4.0 * (theo_var / n) ** 0.5
    assert 0.55 * theo_var < var < 1.8 * theo_var


def test_merge_add_remove_inverse_and_empty():
    rng = random.Random(41)
    u = rng.sample(range(1, 1 << 62), 40)
    a, b = set(u[:15]), set(u[10:30])  # 重叠 5 个
    ia = IBLT.diff_of(a, set(), 128, 3, 7)
    ib = IBLT.diff_of(set(), b, 128, 3, 7)
    assert ia.merge(ib).peel() == (sorted(a - b), sorted(b - a))
    zero = IBLT.diff_of(a, set(), 128, 3, 7)
    for x in a:
        zero.remove(x)
    assert zero.measure() == 0.0
    assert zero.peel() == ([], [])


def test_chi2_lower_quantile_sane():
    q001 = chi2_lower_quantile(255, 0.01)
    assert 0.70 < q001 < 0.88  # WH 近似 ≈ 0.805
    qmid = chi2_lower_quantile(255, 0.5)
    assert 0.95 < qmid < 1.02
    with pytest.raises(ValueError):
        chi2_lower_quantile(0, 0.01)


def test_negative_uncentered_energy_biased_for_one_sided():
    """负向对照：去掉中心化投影后单侧差异均值漂移 ≈ +8，必须可检出。"""
    rng = random.Random(99)
    d, m, k, n = 32, 256, 3, 200
    a = set(rng.sample(range(1, 1 << 62), d))
    gamma = k * (1.0 - k / m)
    raw = []
    for s in range(n):
        ib = IBLT.diff_of(a, set(), m, k, seed=50_000 + s)
        raw.append(sum(c * c for c in ib.count) / gamma)
    raw_mean = sum(raw) / n
    assert raw_mean - d >= 4.0  # 理论漂移 ≈ +8.3


def test_negative_corrupted_cell_never_silent():
    """负向对照：篡改一个格的 keySum 后 peel 必须拒绝，不得返回伪差异。"""
    a = {11, 22, 33}
    ib = IBLT.diff_of(a, set(), 64, 3, seed=5)
    ib.key_sum[0] ^= 0xFF
    assert ib.peel() is None


def test_negative_overload_single_round_raises():
    """负向对照：d≫M 且只允许一轮时必须显式抛未完成，不得报「一致」。"""
    a = set(range(1, 4097))
    with pytest.raises(ReconciliationIncomplete) as exc:
        self_sizing_reconcile(a, set(), m0=256, seed=3, max_rounds=1)
    assert exc.value.rounds == 1 and exc.value.d_hat > 0
