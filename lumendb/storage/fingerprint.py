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


class PageFingerprints:
    """写入路径的页级指纹收集器：只观察追加行，页轮转即封页。

    只登记字符串列；当前正在填充的页保持未封状态（可能还会追加新行），
    不参与剪枝——因此封页指纹对页内行集是精确的（追加序 = 页内行集，
    UPDATE/DELETE/upsert 由上层使整个收集器失效）。
    """

    def __init__(self) -> None:
        self.sealed: dict[int, dict[str, BloomMask]] = {}
        self._open_page: Optional[int] = None
        self._open: dict[str, BloomMask] = {}
        #: 已封页的数值/字符串 zone map：page -> column -> (min, max)
        self.sealed_zones: dict[int, dict[str, tuple]] = {}
        self._open_zones: dict[str, tuple] = {}
        #: 相关列对共现 zone map（Pando 式逻辑分区思想）：page -> pair ->
        #: {(v1, v2), ...}，只登记被 ``track_pairs`` 点名的列对；NULL/bool 跳过。
        #: 单列 zone 只看各列自己的 [min,max]，两列各自命中但组合不可能的页
        #: 剪不掉；共现集合是页内实际出现过的 (v1, v2) 全集，组合无命中即可
        #: 安全剪页（必要条件，仍保守）。
        self.sealed_pairs: dict[int, dict[tuple[str, str], set[tuple]]] = {}
        self._open_pairs: dict[tuple[str, str], set[tuple]] = {}
        self._tracked_pairs: set[tuple[str, str]] = set()
        #: 已封页的「该列无 NULL」证据：page -> {column, ...}（IS NULL 剪枝用）
        self.sealed_null_free: dict[int, set[str]] = {}
        self._open_has_null: set[str] = set()

    def track_pairs(self, pairs: Iterable[tuple[str, str]]) -> None:
        """登记需要跟踪的列对（小写列名；调用方先去重并限量）。"""
        self._tracked_pairs.update(pairs)

    def tracked_pairs(self) -> tuple[tuple[str, str], ...]:
        """已点名列对（排序后），供写入路径登记共现值。"""
        return tuple(sorted(self._tracked_pairs))

    def observe(self, page_id: int, column: str, value) -> None:
        if page_id != self._open_page:
            # 页轮转：旧页不会再有追加行，封页
            if self._open_page is not None:
                self.sealed[self._open_page] = self._open
                self.sealed_zones[self._open_page] = self._open_zones
                self.sealed_pairs[self._open_page] = self._open_pairs
                self.sealed_null_free[self._open_page] = {
                    c for c in self._open_zones if c not in self._open_has_null
                }
            self._open_page = page_id
            self._open = {}
            self._open_zones = {}
            self._open_pairs = {}
            self._open_has_null = set()
        if value is None:
            # NULL 不进 zone，但要在页内留痕：IS NULL 剪枝只对
            # "该列无 NULL"的页做，有 NULL 的页必须保留。
            self._open_has_null.add(column)
            return
        if isinstance(value, bool):
            return
        if isinstance(value, (int, float, str)):
            # zone map：可比较标量的页内 min/max（NULL/bool/复杂类型跳过）
            zone = self._open_zones.get(column)
            if zone is None:
                self._open_zones[column] = (value, value)
            else:
                lo, hi = zone
                self._open_zones[column] = (min(lo, value), max(hi, value))
        if not isinstance(value, str):
            return
        bloom = self._open.get(column)
        if bloom is None:
            bloom = BloomMask()
            self._open[column] = bloom
        bloom.add_all(qgrams(value))
        bloom.add_all(qgrams(value.lower()))

    def observe_pair(self, page_id: int, pair: tuple[str, str], v1, v2) -> None:
        """登记该行在已点名列对上的共现值（任一为 NULL/bool 则整对跳过）。"""
        if v1 is None or isinstance(v1, bool):
            return
        if v2 is None or isinstance(v2, bool):
            return
        self._open_pairs.setdefault(pair, set()).add((v1, v2))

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
