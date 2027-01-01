"""LIKE 页级指纹预筛：实例优化的字符串指纹（arXiv:2507.10391）的
MIO-free 固定位图变体，接入 LumenDB 写入路径的页级虚拟分段。

文献依据：Stoian, M., Thürauf, J., Zimmerer, A., van Renen, A., & Kipf, A.
(2025). *Instance-Optimized String Fingerprints*. arXiv:2507.10391
（`source_anchor`: https://arxiv.org/abs/2507.10391）。

`evidence.quote`: "string fingerprints - a lightweight secondary index
structure designed to approximate LIKE predicates, albeit with false
positives"；"fingerprints may have false positives but never false
negatives - a skipped block can never contain a matching row"。

机制：每页（页 = LumenDB 堆的自然分段）对每个字符串列建一个 q-gram
Bloom 位图——页内任何值的所有 trigram 都被登记。探测时把 LIKE 模式的
固定字面块切出 trigram：任一 trigram 不在位图里 ⟹ 该页不可能有匹配行
⟹ 可跳过。位图只会置位、从不清位，因此假阳性（多保留页）可能、
假阴性（误丢匹配页）不可能——跳过永远安全。

通配符语义：模式先按 ESCAPE 解析出固定字面块；短于 q 的字面块不产生
trigram（由其它块承担剪枝），无任何可用块（如 `%`、`_`、`ab%`）则
不剪枝。大小写不敏感匹配在建侧额外登记小写 trigram。

**不封页**：堆选页不是严格追加序（有空间的旧页会被复用，行交错落页），
"页号一变就封旧页"会在页还活着时封掉它，之后落进来的行进不了指纹。
指纹按 (页, 列) 直接累积，只宽不窄（详见 ``PageFingerprints`` 类文档）。
"""

from __future__ import annotations

import hashlib
from typing import Iterable, Optional

__all__ = [
    "BloomMask",
    "PageFingerprints",
    "like_required_grams",
    "page_matches_range",
    "qgrams",
]

#: trigram 宽度。
Q = 3
#: 每页每列的 Bloom 位图位数（16KB int 位掩码）。
BLOOM_BITS = 1 << 17
#: Bloom 哈希函数个数。
BLOOM_K = 4


def qgrams(text: str, q: int = Q) -> Iterable[str]:
    """滑动窗口 trigram；长度不足 q 时无产出。"""
    for i in range(len(text) - q + 1):
        yield text[i : i + q]


def _gram_bit(gram: str) -> int:
    digest = hashlib.blake2b(gram.encode("utf-8"), digest_size=8).digest()
    h = int.from_bytes(digest, "big")
    h1 = h >> 32
    h2 = h & 0xFFFFFFFF or 1
    mask = 0
    for i in range(BLOOM_K):
        mask |= 1 << ((h1 + i * h2) % BLOOM_BITS)
    return mask


class BloomMask:
    """整型位掩码 Bloom：只置位不清位，假阳性可能、假阴性不可能。"""

    __slots__ = ("mask",)

    def __init__(self) -> None:
        self.mask = 0

    def add(self, gram: str) -> None:
        self.mask |= _gram_bit(gram)

    def add_all(self, grams: Iterable[str]) -> None:
        for gram in grams:
            self.mask |= _gram_bit(gram)

    def holds_all(self, grams: Iterable[str]) -> bool:
        need = 0
        for gram in grams:
            need |= _gram_bit(gram)
        return (self.mask & need) == need


def like_literal_chunks(pattern: str, escape: Optional[str]) -> list[str]:
    """按通配符 % / _ 与 ESCAPE 切出固定字面块。"""
    chunks: list[str] = []
    buf: list[str] = []
    i = 0
    esc_len = len(escape) if escape else 0
    while i < len(pattern):
        if escape and pattern.startswith(escape, i):
            # 转义的任意字符都是字面量（含转义后的 % / _）
            nxt = pattern[i + esc_len : i + esc_len + 1]
            if nxt:
                buf.append(nxt)
                i += esc_len + 1
                continue
            buf.append(escape)
            i += esc_len
            continue
        ch = pattern[i]
        if ch in ("%", "_"):
            if buf:
                chunks.append("".join(buf))
                buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    if buf:
        chunks.append("".join(buf))
    return chunks


def like_required_grams(
    pattern: str, escape: Optional[str], case_insensitive: bool
) -> Optional[frozenset[str]]:
    """LIKE 模式匹配行必须包含的 trigram 集合；不可剪枝返回 None。

    固定字面块长度 ≥ Q 时，匹配值必然包含其全部 trigram（子串语义）；
    只有短块（如 `ab%`）或纯通配符的模式无法剪枝。
    """
    chunks = like_literal_chunks(pattern, escape)
    grams: set[str] = set()
    for chunk in chunks:
        if len(chunk) >= Q:
            text = chunk.lower() if case_insensitive else chunk
            grams.update(qgrams(text))
    if not grams:
        return None
    return frozenset(grams)


def page_matches_range(zone_min, zone_max, op: str, bound) -> bool:
    """页级 zone map 判据：该页 [min, max] 区间还可能满足谓词吗。

    只做必要条件判断——区间与 bound 无交 ⇒ 页内不可能有匹配行。
    未知算子保守放行（不剪）。
    """
    if op == ">":
        return zone_max > bound
    if op == ">=":
        return zone_max >= bound
    if op == "<":
        return zone_min < bound
    if op == "<=":
        return zone_min <= bound
    if op == "=":
        return zone_min <= bound <= zone_max
    return True


#: 页级指纹的有界容量（页数）。长跑库上指纹按页累积，无上限会让内存
#: 线性增长（Sieve 式 learned skipping 的内存约束）；超限淘汰最久没被
#: 观测的页，淘汰页无 zone、保守扫描，剪枝单向安全。
FINGERPRINT_MAX_PAGES = 8192


class PageFingerprints:
    """写入路径的页级指纹收集器：只观察追加行，按页累积。

    **不做"封页"**：堆的选页不是严格追加序（有空间的旧页会被复用，行会
    交错落到多页上），"页号一变就封旧页"的假设不成立——那样会在页还
    活着的时候封掉它，之后再落进来的行永远进不了指纹，zone 变窄、过剪。
    因此每列指纹按 (页, 列) 直接累积：指纹永远是"该页迄今为止写过的一切
    行"的上近似（写过的行都进指纹），只宽不窄，剪枝单向安全。
    """

    def __init__(self, max_pages: int = 0) -> None:
        self.sealed: dict[int, dict[str, BloomMask]] = {}
        #: 页级 zone map：page -> column -> (min, max)（可比较标量）
        self.sealed_zones: dict[int, dict[str, tuple]] = {}
        #: 相关列对共现 zone（Pando 式逻辑分区思想）：page -> pair ->
        #: {(v1, v2), ...}，只登记被 ``track_pairs`` 点名的列对；NULL/bool 跳过。
        #: 单列 zone 只看各列自己的 [min,max]，两列各自命中但组合不可能的页
        #: 剪不掉；共现集合是页内实际出现过的 (v1, v2) 全集，组合无命中即可
        #: 安全剪页（必要条件，仍保守）。
        self.sealed_pairs: dict[int, dict[tuple[str, str], set[tuple]]] = {}
        self._tracked_pairs: set[tuple[str, str]] = set()
        #: 每页见过 NULL 的列：page -> {column, ...}（IS NULL 剪枝排除用）
        self._page_nulls: dict[int, set[str]] = {}
        #: 有界模式（Sieve 式 learned skipping 的内存约束）：>0 时指纹
        #: 最多保留这么多个页的记录，超限淘汰最久没被观测的页。淘汰的页
        #: 没有 zone → 保守扫描，剪枝单向安全（只宽不窄）。
        self._max_pages = max_pages
        self._recency: dict[int, int] = {}
        self._clock = 0

    def _touch(self, page_id: int) -> None:
        if self._max_pages <= 0:
            return
        self._clock += 1
        self._recency[page_id] = self._clock
        if len(self._recency) > self._max_pages:
            # 淘汰最久没被观测的页：从 recency 最小的开始
            victim = min(self._recency, key=self._recency.get)
            self._evict(victim)

    def _evict(self, page_id: int) -> None:
        self.sealed.pop(page_id, None)
        self.sealed_zones.pop(page_id, None)
        self.sealed_pairs.pop(page_id, None)
        self._page_nulls.pop(page_id, None)
        self._recency.pop(page_id, None)

    def track_pairs(self, pairs: Iterable[tuple[str, str]]) -> None:
        """登记需要跟踪的列对（小写列名；调用方先去重并限量）。"""
        self._tracked_pairs.update(pairs)

    def tracked_pairs(self) -> tuple[tuple[str, str], ...]:
        """已点名列对（排序后），供写入路径登记共现值。"""
        return tuple(sorted(self._tracked_pairs))

    def observe(self, page_id: int, column: str, value) -> None:
        self._touch(page_id)
        if value is None:
            # NULL 不进 zone，但要在页内留痕：IS NULL 剪枝只对
            # "该列无 NULL"的页做，有 NULL 的页必须保留。
            self._page_nulls.setdefault(page_id, set()).add(column)
            return
        if isinstance(value, bool):
            return
        zones = self.sealed_zones.setdefault(page_id, {})
        if isinstance(value, (int, float, str)):
            # zone map：可比较标量的页内 min/max（NULL/bool/复杂类型跳过）
            zone = zones.get(column)
            if zone is None:
                zones[column] = (value, value)
            else:
                lo, hi = zone
                zones[column] = (min(lo, value), max(hi, value))
        if not isinstance(value, str):
            return
        bloom = self.sealed.setdefault(page_id, {}).setdefault(column, BloomMask())
        bloom.add_all(qgrams(value))
        bloom.add_all(qgrams(value.lower()))

    def observe_pair(self, page_id: int, pair: tuple[str, str], v1, v2) -> None:
        """登记该行在已点名列对上的共现值（任一为 NULL/bool 则整对跳过）。"""
        self._touch(page_id)
        if v1 is None or isinstance(v1, bool):
            return
        if v2 is None or isinstance(v2, bool):
            return
        self.sealed_pairs.setdefault(page_id, {}).setdefault(pair, set()).add((v1, v2))

    def sealed_bloom(self, page_id: int, column: str) -> Optional[BloomMask]:
        page = self.sealed.get(page_id)
        if page is None:
            return None
        return page.get(column)


def pair_allows_value(
    cooccurrences: set[tuple], v1, v2
) -> bool:
    """共现 zone 判据：页内出现过 (v1, v2) 吗。

    页内共现值集合是页内实际出现过的组合全集；查询组合不在其中 ⟹
    该页不可能有同时满足两个等值的行 ⟹ 可安全剪页（必要条件，保守）。
    """
    return (v1, v2) in cooccurrences
