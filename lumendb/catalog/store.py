"""目录（catalog）的持久化。

为什么不用单独文件
==================

把目录存成 ``catalog.json`` 看起来省事，但会立刻引入一个一致性难题：目录
与数据分属两个文件，无法用同一份 WAL 保证"表定义写进去了但数据页没写"的
中间状态。把目录放进数据文件的页链里，它就成了普通页，跟着 WAL 与恢复
流程走，不需要第二套机制。

代价是目录更新必须走事务与日志，读目录也要经过 Buffer Pool。对一个目录
规模只有几十张表的系统，这完全可以接受。
"""

from __future__ import annotations

import struct
import zlib
from typing import Optional

from ..errors import CatalogError
from ..storage.bufferpool import BufferPoolManager
from ..storage.page import INVALID_PAGE_ID, PAGE_SIZE, Page, PageType
from ..storage.pager import META_OFF_CATALOG_ROOT
from ..storage.txn import Transaction

CHUNK_SIZE = PAGE_SIZE - 32
#: 目录负载压缩信封：4 字节魔数 + 4 字节压缩后长度 + zlib 流。
#: 旧文件没有这个前缀，按原始 JSON 读取，向后兼容。
CATALOG_COMPRESS_MAGIC = b"LZC1"

#: 目录链头：每版目录链第一页负载区开头的 64 字节定长头。
#: 版本号 / 上一版根页 / 保留水位 / 创建时间都是“走链”时唯一需要的字段，
#: 放在头里就不必为了定位版本解压整份 JSON。旧文件没有头，读取方回退到
#: 解析整份负载。
CHAIN_HEADER_MAGIC = b"LZHD"
CHAIN_HEADER_SIZE = 64
CHAIN_CREATED_AT_MAX = 32


def encode_chain_header(
    *,
    catalog_version: int,
    previous_root: int,
    history_floor_version: int,
    created_at: str,
) -> bytes:
    """构造 64 字节目录链头；``created_at`` 超长时截断成 UTF-8 前缀。"""
    stamp = created_at.encode("utf-8")[:CHAIN_CREATED_AT_MAX]
    buf = bytearray(CHAIN_HEADER_SIZE)
    buf[0:4] = CHAIN_HEADER_MAGIC
    struct.pack_into("<H", buf, 4, CHAIN_HEADER_SIZE)
    struct.pack_into("<Q", buf, 8, int(catalog_version))
    struct.pack_into("<I", buf, 16, int(previous_root))
    struct.pack_into("<I", buf, 20, int(history_floor_version))
    buf[24] = len(stamp)
    buf[32 : 32 + len(stamp)] = stamp
    return bytes(buf)


def decode_chain_header(raw: bytes) -> Optional[dict]:
    """解析 64 字节目录链头；不是链头返回 None。"""
    if len(raw) < CHAIN_HEADER_SIZE or not raw.startswith(CHAIN_HEADER_MAGIC):
        return None
    (header_len,) = struct.unpack_from("<H", raw, 4)
    if header_len != CHAIN_HEADER_SIZE:
        return None
    (version,) = struct.unpack_from("<Q", raw, 8)
    (previous_root,) = struct.unpack_from("<I", raw, 16)
    (floor,) = struct.unpack_from("<I", raw, 20)
    stamp_len = min(raw[24], CHAIN_CREATED_AT_MAX)
    created_at = raw[32 : 32 + stamp_len].decode("utf-8", "replace")
    return {
        "catalog_version": version,
        "previous_root": previous_root,
        "history_floor_version": floor,
        "created_at": created_at,
    }


def split_chain_blob(blob: bytes) -> tuple[Optional[dict], bytes]:
    """拆开“链头 + 负载”；没有链头时原样返回负载。"""
    header = decode_chain_header(blob)
    if header is None:
        return None, blob
    return header, blob[CHAIN_HEADER_SIZE:]


def encode_catalog_payload(payload: bytes) -> bytes:
    """压缩较大的目录 JSON；小负载或压缩反而更大时保持原文。"""
    if len(payload) <= CHUNK_SIZE:
        return payload
    packed = zlib.compress(payload, 9)
    candidate = CATALOG_COMPRESS_MAGIC + struct.pack("<I", len(packed)) + packed
    return candidate if len(candidate) < len(payload) else payload


def decode_catalog_payload(payload: bytes) -> bytes:
    """解开目录负载信封；没有魔数时按旧格式裁掉页尾零填充。"""
    if payload.startswith(CATALOG_COMPRESS_MAGIC):
        if len(payload) < 8:
            raise CatalogError(
                "目录压缩页头不完整",
                hint="数据文件可能已损坏",
            )
        size = struct.unpack_from("<I", payload, 4)[0]
        body = payload[8 : 8 + size]
        if len(body) != size:
            raise CatalogError(
                "目录压缩页长度不匹配",
                detail=f"声明 {size} 字节，实际 {len(body)} 字节",
                hint="数据文件可能已损坏或被截断",
            )
        try:
            return zlib.decompress(body)
        except zlib.error as exc:
            raise CatalogError(
                "目录压缩页无法解压",
                detail=str(exc),
                hint="数据文件可能已损坏",
            ) from exc
    # 旧格式：JSON 不含 \x00，页尾未用部分是零填充。
    return payload.rstrip(b"\x00")


class CatalogStore:
    """目录的字节容器：一条页链，每页装 4064 字节。"""

    def __init__(self, buffer_pool: BufferPoolManager) -> None:
        self._bp = buffer_pool

    # ------------------------------------------------------------------

    def current_root(self) -> int:
        """当前目录根页号；0/INVALID 表示还没有目录。"""
        meta = self._bp.fetch_page(0)
        try:
            with meta.latch:
                return meta.get_u32(META_OFF_CATALOG_ROOT)
        finally:
            self._bp.unpin(0)

    def load(self) -> Optional[bytes]:
        return self.load_at_root(self.current_root())

    def chain_page_ids(self, root: int) -> list[int]:
        """沿 ``next_page`` 收集一条目录页链的页号；读不到就停。"""
        if root == INVALID_PAGE_ID or root == 0:
            return []
        page_ids: list[int] = []
        page_id = root
        seen: set[int] = set()
        while page_id != INVALID_PAGE_ID and page_id not in seen:
            seen.add(page_id)
            current = page_id
            page = self._bp.fetch_page(current)
            try:
                if page.page_type != PageType.CATALOG:
                    break
                page_ids.append(current)
                page_id = page.next_page
            finally:
                self._bp.unpin(current)
        return page_ids

    def read_chain_header(self, root: int) -> Optional[dict]:
        """只读一版目录链的第一页，返回链头；旧格式或坏链返回 None。

        版本链回溯只需要版本号、上一版根页、水位和创建时间。把它们放在
        第一页的定长头里，走 1000 版链也只读 1000 个页首，不需要解压每份
        JSON 负载。
        """
        if root == INVALID_PAGE_ID or root == 0:
            return None
        page = self._bp.fetch_page(root)
        try:
            with page.latch:
                if page.page_type != PageType.CATALOG:
                    return None
                head = bytes(page.buf[32 : 32 + CHAIN_HEADER_SIZE])
                if not head.startswith(CHAIN_HEADER_MAGIC):
                    return None
                # 页内只有 64 字节头能保证完整；更长内容说明是旧式 JSON。
                return decode_chain_header(head)
        finally:
            self._bp.unpin(root)

    def load_at_root(self, root: int) -> Optional[bytes]:
        """读取指定目录链；用于版本化目录回溯旧 schema。"""
        if root == INVALID_PAGE_ID or root == 0:
            return None
        parts: list[bytes] = []
        page_id = root
        guard = 0
        while page_id != INVALID_PAGE_ID:
            page = self._bp.fetch_page(page_id)
            try:
                with page.latch:
                    if page.page_type != PageType.CATALOG:
                        raise CatalogError(
                            f"页 {page_id} 不是目录页（类型 {page.page_type}）",
                            hint="数据文件可能已损坏",
                        )
                    parts.append(bytes(page.buf[32:PAGE_SIZE]))
                    nxt = page.next_page
            finally:
                self._bp.unpin(page_id)
            page_id = nxt
            guard += 1
            if guard > 100_000:
                raise CatalogError("目录页链出现环")
        # 第一页负载区开头可能是 64 字节链头；旧文件没有，原样返回整段。
        # 去掉链头后才是压缩信封或旧式 JSON。
        _, payload = split_chain_blob(b"".join(parts))
        return decode_catalog_payload(payload)

    # ------------------------------------------------------------------

    def save(
        self,
        txn: Transaction,
        payload: bytes,
        *,
        retain_old: bool = True,
        header: Optional[dict] = None,
    ) -> int:
        """把整份目录写成一条新页链，并把根页号写回元数据页；返回写出的页数。

        ``retain_old`` 表示旧链是否仍被新 payload 的 ``previous_root`` 引用：
        schema 版本切换时必须保留（历史 schema 要沿它回溯）；普通 DML 更新
        ``last_page`` 时旧链只是中间态，提交后可以交给空闲页表复用，否则
        文件会随每次翻页线性增长。

        ``header`` 给出链头字段（版本号/上一版根页/水位/创建时间）。链头让
        版本链回溯只读每版第一页；旧调用方不传时写得跟以前完全一样。
        """
        if not payload:
            return 0

        old_root = self.current_root()
        old_pages = [] if retain_old else self.chain_page_ids(old_root)
        payload = encode_catalog_payload(payload)
        if header is not None:
            payload = encode_chain_header(**header) + payload
        chunks = [
            payload[i : i + CHUNK_SIZE] for i in range(0, len(payload), CHUNK_SIZE)
        ]
        pages: list[Page] = []
        for _ in chunks:
            page = self._bp.new_page(Page, owner=txn)
            page.buf[:] = bytes(PAGE_SIZE)
            page.page_type = PageType.CATALOG
            page.set_u32(16, page.page_id)
            page.next_page = INVALID_PAGE_ID
            page.prev_page = pages[-1].page_id if pages else INVALID_PAGE_ID
            pages.append(page)
        try:
            for i, (page, chunk) in enumerate(zip(pages, chunks)):
                # 目录页一旦把根指针指过来就会被读者看到；整页内容 + 页头
                # 链接 + 记日志必须在页 latch 内完成，否则读者可能拼到半页。
                with page.latch:
                    page.buf[32 : 32 + len(chunk)] = chunk
                    if i + 1 < len(pages):
                        page.next_page = pages[i + 1].page_id
                    self._bp.log_page_update(
                        txn.xid, page, 0, bytes(PAGE_SIZE), bytes(page.buf)
                    )
                    self._bp.mark_dirty(page)

            # 先把根页号写进元数据页（同一个事务、同一条 WAL）
            meta = self._bp.fetch_page(0)
            try:
                with meta.latch:
                    old = bytes(
                        meta.buf[META_OFF_CATALOG_ROOT : META_OFF_CATALOG_ROOT + 4]
                    )
                    old_root = struct.unpack("<I", old)[0]
                    new = struct.pack("<I", pages[0].page_id)
                    self._bp.log_page_update(
                        txn.xid, meta, META_OFF_CATALOG_ROOT, old, new
                    )
                    meta.buf[META_OFF_CATALOG_ROOT : META_OFF_CATALOG_ROOT + 4] = new
                    self._bp.mark_dirty(meta)
            finally:
                self._bp.unpin(0, dirty=True)
        finally:
            for page in pages:
                self._bp.unpin(page.page_id, dirty=True)

        def undo_root() -> None:
            # 显式 ROLLBACK 不会经过恢复流程，所以目录根页号必须在这里
            # 主动指回旧链；否则关闭/重启后目录加载到未提交的新链。
            meta_page = self._bp.fetch_page(0)
            try:
                with meta_page.latch:
                    current = meta_page.get_u32(META_OFF_CATALOG_ROOT)
                    if current != pages[0].page_id:
                        return
                    old_bytes = struct.pack("<I", old_root)
                    self._bp.log_page_update(
                        txn.xid,
                        meta_page,
                        META_OFF_CATALOG_ROOT,
                        struct.pack("<I", current),
                        old_bytes,
                        clr=True,
                    )
                    meta_page.buf[
                        META_OFF_CATALOG_ROOT : META_OFF_CATALOG_ROOT + 4
                    ] = old_bytes
                    self._bp.mark_dirty(meta_page)
            finally:
                self._bp.unpin(0, dirty=True)

        txn.undo_log.append(undo_root)
        if old_pages:
            # 只有提交后才真正进入空闲页表；回滚时 undo_root 会指回旧链，
            # freed_pages 由 Database 丢弃。
            txn.freed_pages.update(old_pages)
        return len(pages)


__all__ = [
    "CatalogStore",
    "CHUNK_SIZE",
    "CATALOG_COMPRESS_MAGIC",
    "CHAIN_HEADER_MAGIC",
    "CHAIN_HEADER_SIZE",
    "encode_catalog_payload",
    "decode_catalog_payload",
    "encode_chain_header",
    "decode_chain_header",
    "split_chain_blob",
]
