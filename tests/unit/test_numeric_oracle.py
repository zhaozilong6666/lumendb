"""条件感知数值 oracle：用精确有理数判定浮点聚合结果，而不是固定 epsilon。

依据 Mandarapu & Kunkunuru, "Bounded, Indeterminate, or a Bug: A Condition-Aware
Oracle for Differential Testing of SQL Aggregates" (arXiv:2609.00381, 2026)：
ground truth 是存储 double 的精确有理数值，差异按算法的条件数与指数分类
（exact / bounded / indeterminate），而非跨引擎比较或统一 epsilon。

LumenDB 的 VARIANCE/STDDEV/CORR 走 Welford 在线算法（p=1），本测试验证
它在高偏移窄方差（灾难性抵消区）下仍贴近精确有理数结果，同时验证同一 oracle
能判定单遍 E[X²]−E[X]² 算法（p=2）落入 indeterminate，防止回归时把
"换了差算法"误判成"数值噪声"。
"""

from __future__ import annotations

import math
import random
from fractions import Fraction

import pytest

from lumendb.engine.database import Database

U = 2.0**-53  # IEEE-754 binary64 unit roundoff


def _exact_var(xs: list[float], sample: bool) -> Fraction:
    """存储 double 的精确有理数方差（Ground truth = arithmetic, not an engine）。"""
    fs = [Fraction(x) for x in xs]
    n = len(fs)
    mu = sum(fs) / n
    denom = n - 1 if sample else n
    return sum((x - mu) ** 2 for x in fs) / denom


def _condition_number(xs: list[float], var: Fraction) -> float:
    """方差的条件数 κ ≈ |μ| / σ = sqrt(E[X²] / Var[X])（抵消程度的度量）。"""
    fs = [Fraction(x) for x in xs]
    mean_sq = sum(x * x for x in fs) / len(fs)
    return math.sqrt(float(mean_sq / var)) if var else math.inf


def _classify(actual: float, exact: float, kappa: float, n: int, algorithm: str) -> str:
    """把一次差异归为 exact / bounded / indeterminate：rel_err <= C_A(n,u)·κ^p。

    C_A 与 p 取决于引擎算法：Welford 累积 n 步、p=1；单遍 E[X²]−E[X]²
    的误差由两个同量级平方和的抵消主导、p=2（论文实测恢复的指数）。
    """
    if actual == exact:
        return "exact"
    rel_err = abs(actual - exact) / abs(exact) if exact else abs(actual)
    if algorithm == "welford":
        bound = n * U * kappa
    elif algorithm == "one_pass":
        bound = U * kappa * kappa
    else:
        raise ValueError(f"未知算法 {algorithm}")
    return "bounded" if rel_err <= bound else "indeterminate"


def _welford_var(xs: list[float], sample: bool) -> float:
    """与 LumenDB 的 _Accumulator 同构的 Welford 在线方差。"""
    mean = m2 = 0.0
    for i, x in enumerate(xs, 1):
        delta = x - mean
        mean += delta / i
        m2 += delta * (x - mean)
    return m2 / (len(xs) - 1 if sample else len(xs))


def _naive_one_pass_var(xs: list[float], sample: bool) -> float:
    """单遍 E[X²] − E[X]²，用来证明 oracle 能分辨算法而非只放水。"""
    n = len(xs)
    mu = sum(xs) / n
    denom = n - 1 if sample else n
    return (sum(x * x for x in xs) / n - mu * mu) * n / denom


@pytest.fixture(scope="module")
def numeric_db(tmp_path_factory):
    root = tmp_path_factory.mktemp("numeric_oracle")
    db = Database(root / "numeric")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, x DOUBLE)")
        # 高偏移 + 窄方差：1e9 附近步长 1e-3，E[X²] 与 E[X]² 相差约 1e20 倍。
        for i in range(1, 31):
            db.execute_one(f"INSERT INTO t VALUES ({i}, {1e9 + i * 0.001})")
        yield db
    finally:
        db.close()


def test_welford_variance_matches_exact_rational_ground_truth(numeric_db: Database):
    rows = [r[0] for r in numeric_db.execute_one("SELECT x FROM t ORDER BY id").rows]
    assert len(rows) == 30
    for sql, sample in [
        ("SELECT VARIANCE(x) FROM t", True),
        ("SELECT VAR_SAMP(x) FROM t", True),
        ("SELECT VAR_POP(x) FROM t", False),
    ]:
        got = numeric_db.execute_one(sql).rows[0][0]
        exact = _exact_var(rows, sample)
        kappa = _condition_number(rows, exact)
        assert kappa > 1e10, "测试数据必须落在灾难性抵消区"
        assert _classify(got, float(exact), kappa, len(rows), "welford") in ("exact", "bounded")
        assert abs(got - float(exact)) / float(exact) < 1e-3

        naive = _naive_one_pass_var(rows, sample)
        assert _classify(naive, float(exact), kappa, len(rows), "one_pass") == "indeterminate"


def test_stddev_and_linear_aggregates(numeric_db: Database):
    rows = [r[0] for r in numeric_db.execute_one("SELECT x FROM t ORDER BY id").rows]
    exact_var = _exact_var(rows, True)
    exact_std = math.sqrt(float(exact_var))
    for sql in ("SELECT STDDEV(x) FROM t", "SELECT STDDEV_SAMP(x) FROM t"):
        got = numeric_db.execute_one(sql).rows[0][0]
        assert abs(got - exact_std) / exact_std < 1e-3

    # SUM / AVG 是线性情形 p=1；整数值 double 的精确有理数结果应精确命中。
    exact_sum = sum(Fraction(x) for x in rows)
    got_sum, got_avg = numeric_db.execute_one("SELECT SUM(x), AVG(x) FROM t").rows[0]
    assert got_sum == float(exact_sum)
    assert got_avg == float(exact_sum / len(rows))


def test_oracle_is_scale_invariant_on_random_wide_spread():
    """随机宽分布下条件数 ≈ 1，Welford 应 bounded——避免 oracle 只会报大数。"""
    rng = random.Random(20261224)
    for scale in (1.0, 1e6, 1e-6):
        xs = [rng.uniform(-10, 10) * scale for _ in range(40)]
        exact = _exact_var(xs, True)
        kappa = _condition_number(xs, exact)
        assert kappa < 10
        assert _classify(_welford_var(xs, True), float(exact), kappa, len(xs), "welford") in (
            "exact",
            "bounded",
        )


def _exact_corr(xs: list[float], ys: list[float]) -> float:
    """存储 double 的精确有理数 Pearson 相关系数（Ground truth = arithmetic）。"""
    fx = [Fraction(v) for v in xs]
    fy = [Fraction(v) for v in ys]
    n = len(fx)
    mx, my = sum(fx) / n, sum(fy) / n
    cxy = sum((x - mx) * (y - my) for x, y in zip(fx, fy)) / (n - 1)
    vx = sum((x - mx) ** 2 for x in fx) / (n - 1)
    vy = sum((y - my) ** 2 for y in fy) / (n - 1)
    return float(cxy / (vx * vy) ** Fraction(1, 2)) if vx and vy else float("nan")


def _corr_condition_number(xs: list[float], ys: list[float]) -> float:
    """双变量协方差的条件数 κ ≈ sqrt(E[X²]/VarX) · sqrt(E[Y²]/VarY)。"""
    def _single(vs: list[float]) -> float:
        fs = [Fraction(v) for v in vs]
        mu = sum(fs) / len(fs)
        var = sum((v - mu) ** 2 for v in fs) / (len(fs) - 1)
        return math.sqrt(float((sum(v * v for v in fs) / len(fs)) / var)) if var else math.inf
    return _single(xs) * _single(ys)


def _naive_one_pass_corr(xs: list[float], ys: list[float]) -> float:
    """单遍 E[XY]−E[X]E[Y] 相关系数，用来证明 oracle 能分辨协方差算法。"""
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    cxy = sum(x * y for x, y in zip(xs, ys)) / n - mx * my
    vx = sum(x * x for x in xs) / n - mx * mx
    vy = sum(y * y for y in ys) / n - my * my
    return cxy / math.sqrt(vx * vy)


@pytest.fixture(scope="module")
def corr_db(tmp_path_factory):
    root = tmp_path_factory.mktemp("corr_oracle")
    db = Database(root / "corr")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, x DOUBLE, y DOUBLE)")
        # x、y 都在 1e9 附近但步长不同，协方差落在灾难性抵消区。
        for i in range(1, 31):
            db.execute_one(f"INSERT INTO t VALUES ({i}, {1e9 + i * 0.001}, {1e9 + i * 0.002 + (i % 3) * 0.0005})")
        yield db
    finally:
        db.close()


def test_corr_welford_matches_exact_rational_ground_truth(corr_db: Database):
    rows = corr_db.execute_one("SELECT x, y FROM t ORDER BY id").rows
    xs, ys = [r[0] for r in rows], [r[1] for r in rows]
    exact = _exact_corr(xs, ys)
    kappa = _corr_condition_number(xs, ys)
    assert kappa > 1e15, "测试数据必须落在协方差的灾难性抵消区"

    got = corr_db.execute_one("SELECT CORR(y, x) FROM t").rows[0][0]
    # 相关系数本身无量纲，抵消后残余绝对误差应远小于 1e-3。
    assert abs(got - exact) < 1e-3
    naive = _naive_one_pass_corr(xs, ys)
    assert abs(naive - exact) > abs(got - exact), "单遍协方差在同量级抵消下应更差"
