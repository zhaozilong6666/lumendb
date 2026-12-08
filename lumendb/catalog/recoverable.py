"""目录版本的"根页可达性"检查：崩溃后挑一版**真的能用**的目录。

为什么需要它
------------

目录版本链是崩溃恢复的最后一层保险：page 0 的 ``catalog_root`` 指向最新
一版，每一版的负载里还写着 ``previous_root``。但"最新"不等于"能用"：

* 一版目录可能由**loser 事务**写出（提交前掉电），它的根指针留在 page 0；
* 它引用的表堆根页 / 索引根页可能是在这次崩溃里**刚分配、还没写出内容**
  的页，恢复后仍是 ``FREE``（类型 0）；
* 条件 undo 又因为"页面已被改写"跳过了这些记录（见
  ``RecoveryReport.undo_skipped``），于是页 0 继续指着那一版。

这时如果直接 ``catalog.load()``，就会读到一个"表在、根页是空闲页"的目录：
打开库立刻报 ``页 N 不是目录页`` / 堆扫描越界。WAL 也救不了——checkpoint
可能已经把对应的记录截掉了。

判据
----

这里只做一件很窄的事：给一版目录的每个根指针核对**页型**。

* 表 ``root_page`` / ``last_page`` 必须是 ``HEAP``；
* 索引 ``root_page`` 必须是 ``BTREE_INTERNAL`` 或 ``BTREE_LEAF``；
* ``0`` / ``INVALID_PAGE_ID`` 表示"还没有根页"（空表 / 从未插入过的索引），
  是合法状态，不报问题。

页读不出来、页号越界、页型不符都算问题。判据故意不看内容——内容对不对是
fsck 的事，这里只回答"这版目录能不能打开"。
"""

from __future__ import annotations

from typing import Iterable

from ..storage.page import INVALID_PAGE_ID, PageType

EMPTY_ROOTS = (0, INVALID_PAGE_ID)

TABLE_ROOT_TYPES = (PageType.HEAP,)
INDEX_ROOT_TYPES = (PageType.BTREE_INTERNAL, PageType.BTREE_LEAF)


def _page_type(buffer_pool, page_id: int) -> int | None:
    """读一页的页型；读不出来返回 ``None``（越界 / 不是完整页）。"""
    try:
        page = buffer_pool.fetch_page(page_id)
    except Exception:
        return None
    try:
        return int(page.page_type)
    finally:
        buffer_pool.unpin(page_id)


def _iter_indexes(table: dict):
    """目录负载里 ``indexes`` 可能是「名字 → 定义」的字典，也可能是列表。"""
    indexes = table.get("indexes", []) or []
    if isinstance(indexes, dict):
        for name, idx in indexes.items():
            if isinstance(idx, dict):
                yield name, idx
        return
    for idx in indexes:
        if isinstance(idx, dict):
            yield idx.get("name"), idx


def root_problems(buffer_pool, payload: dict) -> list[str]:
    """返回这版目录里"打不开"的根指针列表；空列表表示可以安全加载。"""
    problems: list[str] = []
    tables = payload.get("tables", []) or []
    if isinstance(tables, dict):
        tables = [dict(value, name=dict(value).get("name", key))
                  if isinstance(value, dict) else {}
                  for key, value in tables.items()]
    for table in tables:
        if not isinstance(table, dict):
            continue
        name = str(table.get("name", ""))
        for field in ("root_page", "last_page"):
            raw = table.get(field, 0)
            pid = int(raw or 0)
            if pid in EMPTY_ROOTS:
                continue
            page_type = _page_type(buffer_pool, pid)
            if page_type is None:
                problems.append(f"表 {name} 的 {field}={pid} 读不出来")
            elif page_type not in TABLE_ROOT_TYPES:
                problems.append(
                    f"表 {name} 的 {field}={pid} 页型是 {PageType(page_type).name}"
                )
        for index_name, index in _iter_indexes(table):
            raw = index.get("root_page", 0)
            pid = int(raw or 0)
            if pid in EMPTY_ROOTS:
                continue
            page_type = _page_type(buffer_pool, pid)
            if page_type is None:
                problems.append(f"索引 {name}.{index_name} 的根页 {pid} 读不出来")
            elif page_type not in INDEX_ROOT_TYPES:
                problems.append(
                    f"索引 {name}.{index_name} 的根页 {pid} "
                    f"页型是 {PageType(page_type).name}"
                )
    return problems


def choose_recoverable_root(
    catalog,
    *,
    max_fallbacks: int = 64,
) -> tuple[int, int, list[str]]:
    """沿 ``previous_root`` 往回找第一版根页全都能用的目录。

    返回 ``(选中的根页, 回退了几版, 最新一版的问题列表)``。``max_fallbacks``
    防止历史链异常（环 / 被裁剪的指针）时无界回溯；走到水位仍找不到就返回
    原来的根页，让 ``catalog.load()`` 照旧报错——这里不假装修好了。
    """
    store = catalog._store
    root = int(store.current_root())
    if root in EMPTY_ROOTS:
        return root, 0, []
    first_problems: list[str] = []
    seen: set[int] = set()
    fallbacks = 0
    while root not in EMPTY_ROOTS and root not in seen and fallbacks <= max_fallbacks:
        seen.add(root)
        payload = catalog._load_payload(root)
        if payload is None:
            break
        problems = root_problems(catalog._store._bp, payload)
        if not problems:
            return root, fallbacks, first_problems
        if not first_problems:
            first_problems = problems
        root = int(payload.get("previous_root", 0) or 0)
        fallbacks += 1
    return int(store.current_root()), 0, first_problems


__all__ = [
    "EMPTY_ROOTS",
    "INDEX_ROOT_TYPES",
    "TABLE_ROOT_TYPES",
    "choose_recoverable_root",
    "root_problems",
]
