"""IBLT 先测量后解码的自定径集合协调（arXiv:2608.26537）。

文献依据：Wu, M., Qi, J., Ye, Z., Luo, C., Lu, S., & Wei, Z. (2026).
*IBLTs Measure Before They Decode: Self-Sizing Set Reconciliation for
Database Consistency Verification*. arXiv:2608.26537v4.

核心定理（本模块严格按其实现并由 oracle 验证）：
- Thm 2.1 中心化能量 ``T = ΣC_i² − (ΣC_i)²/M`` 满足 ``E[T|s] = dγ``，
  ``γ = k(1−k/M)``，对任意固定符号构成（含完全单侧）精确无偏，
  因此 ``d̂ = T/γ`` 在解码前即给出无偏差异基数测量；
- Thm 2.2 ``Var(d̂) = 2d(d−1)/(M−1)``（与 k、符号构成无关）；
- Thm 2.4 ``d̂/d ⟹ χ²_{M−1}/(M−1)``，配合失败条件下的有效性
  （Thm 2.6 / Prop 2.8），支持按 delta 下分位放大第二轮容量，
  两轮内完成协调。
"""

from __future__ import annotations

import hashlib
from collections import deque
from statistics import NormalDist

__all__ = ["IBLT", "ReconciliationIncomplete", "chi2_lower_quantile", "self_sizing_reconcile"]

_MAX_CELLS = 1 << 22


class ReconciliationIncomplete(Exception):
    """协调未在给定轮数内完成；携带最后一轮的无偏测量值。"""

    def __init__(self, d_hat: float, rounds: int):
        super().__init__(f"IBLT 协调未完成：d̂≈{d_hat:.1f}，轮数={rounds}")
        self.d_hat = d_hat
        self.rounds = rounds


def _h64(tag: str, seed: int, x: int) -> int:
    payload = f"{tag}:{seed}:{x}".encode()
    return int.from_bytes(hashlib.blake2b(payload, digest_size=8).digest(), "big")


def chi2_lower_quantile(nu: int, delta: float) -> float:
    """χ²_ν 的 delta 下分位除以 ν（Wilson–Hilferty 三次方近似）。

    用于把 Thm 2.4 的渐近分布转成第二轮容量放大因子：真实 d 以
    ``1−delta`` 概率不低于 ``d̂ / q``。
    """
    if nu < 1:
        raise ValueError("自由度 nu 必须 >= 1")
    if not 0.0 < delta < 1.0:
        raise ValueError("delta 必须在 (0,1) 内")
    z = NormalDist().inv_cdf(delta)
    w = 1.0 - 2.0 / (9.0 * nu) + z * (2.0 / (9.0 * nu)) ** 0.5
    return max(w, 1e-6) ** 3


class IBLT:
    """可逆式布隆查找表：count + keySum + hashSum 三数组，符号可加减。

    指纹须为非零 64 位以内整数且互不相同（集合语义）。相同 ``(m,k,seed)``
    的两方各自编码后 ``merge`` 即得对称差草图；``peel`` 精确恢复 A△B。
    """

    def __init__(self, m: int, k: int = 3, seed: int = 0):
        if m < 2:
            raise ValueError("m 必须 >= 2")
        if not 1 <= k < m:
            raise ValueError("需要 1 <= k < m")
        self.m = m
        self.k = k
        self.seed = seed
        self.count = [0] * m
        self.key_sum = [0] * m
        self.hash_sum = [0] * m

    def checksum(self, x: int) -> int:
        return _h64("chk", self.seed, x)

    def cells(self, x: int) -> list[int]:
        """x 映射到的 k 个互异格（由 seed 决定，与插入符号无关）。"""
        out: list[int] = []
        i = 0
        while len(out) < self.k:
            c = _h64("cell", self.seed * 1000003 + i, x) % self.m
            if c not in out:
                out.append(c)
            i += 1
        return out

    def insert(self, x: int, sign: int) -> None:
        chk = self.checksum(x)
        for c in self.cells(x):
            self.count[c] += sign
            self.key_sum[c] ^= x
            self.hash_sum[c] ^= chk

    def add(self, x: int) -> None:
        self.insert(x, +1)

    def remove(self, x: int) -> None:
        self.insert(x, -1)

    @classmethod
    def diff_of(cls, a, b, m: int, k: int = 3, seed: int = 0) -> "IBLT":
        """直接构造 A△B 草图（等价于两侧各自编码后 merge）。"""
        ib = cls(m, k, seed)
        for x in a:
            ib.add(x)
        for x in b:
            ib.remove(x)
        return ib

    def merge(self, other: "IBLT") -> "IBLT":
        if (self.m, self.k, self.seed) != (other.m, other.k, other.seed):
            raise ValueError("merge 需要相同 (m, k, seed)")
        out = IBLT(self.m, self.k, self.seed)
        for i in range(self.m):
            out.count[i] = self.count[i] + other.count[i]
            out.key_sum[i] = self.key_sum[i] ^ other.key_sum[i]
            out.hash_sum[i] = self.hash_sum[i] ^ other.hash_sum[i]
        return out

    def measure(self) -> float:
        """解码前无偏差异基数估计 d̂ = T/γ（Thm 2.1/2.2）。O(M) 时间。"""
        s1 = sum(self.count)
        s2 = 0
        for c in self.count:
            s2 += c * c
        t = s2 - s1 * s1 / self.m
        gamma = self.k * (1.0 - self.k / self.m)
        return t / gamma

    def peel(self):
        """解码 A△B；成功返回 ``(A−B, B−A)`` 两个升序列表。

        count=±1 的格可能装着净剩一个的多个元素（如 {+1,+1,−1}），
        此时校验和不匹配——正确处理是跳过该格继续 peel 其他格：
        元素可从各自另外 k−1 个格解出，本格随后回到单元素状态自愈。
        终态要求所有格回到 ``(0,0,0)``，否则返回 ``None``
        （fail-safe：损坏或欠载绝不静默返回伪差异）。
        """
        cnt = list(self.count)
        ks = list(self.key_sum)
        hs = list(self.hash_sum)
        queue = deque(i for i in range(self.m) if abs(cnt[i]) == 1)
        plus: list[int] = []
        minus: list[int] = []
        while queue:
            i = queue.popleft()
            if abs(cnt[i]) != 1:
                continue
            x = ks[i]
            chk = _h64("chk", self.seed, x)
            if chk != hs[i]:
                continue  # 净剩一格多元素：等其它格解出后再回来
            sign = 1 if cnt[i] > 0 else -1
            (plus if sign > 0 else minus).append(x)
            for c in self.cells(x):
                cnt[c] -= sign
                ks[c] ^= x
                hs[c] ^= chk
                if abs(cnt[c]) == 1:
                    queue.append(c)
        if any(c != 0 for c in cnt):
            return None
        if any(ks[i] != 0 or hs[i] != 0 for i in range(self.m)):
            return None
        return sorted(plus), sorted(minus)


def self_sizing_reconcile(
    a,
    b,
    *,
    m0: int = 256,
    k: int = 3,
    seed: int = 0,
    delta: float = 0.01,
    max_rounds: int = 2,
):
    """两轮自定径协调：返回 ``(A−B, B−A)``；失败抛 ``ReconciliationIncomplete``。

    第一轮用 ``m0`` 格草图测量并尝试解码；失败则按 Thm 2.4 的
    delta 下分位把无偏测量 ``d̂`` 放大成第二轮容量，最多 ``max_rounds``
    轮。永不把失败报告成「两边一致」。
    """
    m = max(int(m0), 2 * k + 2)
    d_hat = 0.0
    for round_no in range(1, int(max_rounds) + 1):
        ib = IBLT.diff_of(a, b, m, k, seed)
        result = ib.peel()
        if result is not None:
            return result
        d_hat = ib.measure()
        if round_no == int(max_rounds) or d_hat <= 0:
            break
        q = chi2_lower_quantile(m - 1, delta)
        d_low = d_hat / q
        m = int(min(max(2.0 * k * d_low, 4 * m), _MAX_CELLS))
        if m < 2 * k + 2:
            break
    raise ReconciliationIncomplete(d_hat, int(max_rounds))
