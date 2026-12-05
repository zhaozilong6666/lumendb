"""库内自检：目录版本链、空闲表与各对象的根页是否自洽。

``lumendb storage`` 回答“空间去哪了”，这里回答“结构有没有坏”。两者都不写
文件：全部通过只读的 ``Database(read_only=True)`` 加内存结构完成，正常库
上几乎不碰页，坏库上也能给出“哪一项、哪一版、哪个页号”的具体位置。

检查项都只依赖已经持久化的东西：

* 目录当前链能从 page 0 的根指针走通，链内页号都落在文件里；
* 版本窗口里 ``version`` 严格递减、``previous_root`` 与下一版对得上；
* 不同版本的链不共用页（共用意味着裁剪/搬迁把仍在引用的页发出去过）；
* 空闲表里的页号在文件范围内、不重复，也不与目录链或表的根页重叠；
* 表/索引的 ``root_page``/``last_page`` 要么是 ``INVALID_PAGE_ID``，要么在
  文件范围内。

``deep=True`` 时额外把窗口里每一版的负载都解出来，用于怀疑压缩页损坏的
场景；默认只解当前版本。
"""

from __future__ import annotations

from typing import Any, Optional

from ..storage.page import INVALID_PAGE_ID


def _issue(code: str, detail: str) -> dict[str, str]:
    return {"code": code, "detail": detail}


def _check(
    name: str,
    issues: list[dict[str, str]],
    ok_detail: str,
    skip: Optional[str] = None,
) -> dict[str, Any]:
    if skip is not None:
        return {"name": name, "status": "skip", "detail": skip, "issues": []}
    return {
        "name": name,
        "status": "fail" if issues else "ok",
        "detail": issues[0]["detail"] if issues else ok_detail,
        "issues": issues,
    }


def check_database(db: Any, *, deep: bool = False) -> dict[str, Any]:
    """对已打开的库做只读自检，返回结构化报告。"""
    catalog = db.catalog
    store = catalog._store
    pages = int(db.disk.num_pages)
    checks: list[dict[str, Any]] = []

    # -- 1. 文件与当前目录根 ------------------------------------------------
    issues: list[dict[str, str]] = []
    if pages < 1:
        issues.append(_issue("file.empty", "文件没有任何页"))
    root = int(store.current_root())
    if pages >= 1 and (root <= 0 or root >= pages):
        issues.append(
            _issue(
                "catalog.root",
                f"当前目录根页 {root} 不在文件范围 [1, {pages - 1}]",
            )
        )
    checks.append(_check("file", issues, f"{pages} 页，目录根 {root}"))

    # -- 2. 版本窗口：顺序、前后指针、页范围 -------------------------------
    entries = list(catalog._window_entries())
    issues = []
    chain_pages: dict[int, list[int]] = {}
    seen_pages: dict[int, int] = {}
    for index, entry in enumerate(entries):
        version = int(entry.get("version", 0))
        entry_root = int(entry.get("root", 0))
        if entry_root <= 0 or entry_root >= pages:
            issues.append(
                _issue(
                    "catalog.version.root",
                    f"v{version} 的根页 {entry_root} 不在文件范围 [1, {pages - 1}]",
                )
            )
            continue
        try:
            ids = [int(pid) for pid in store.chain_page_ids(entry_root)]
        except Exception as exc:  # pragma: no cover - 只为坏文件兜底
            issues.append(_issue("catalog.version.unreadable", f"v{version}：{exc}"))
            continue
        chain_pages[entry_root] = ids
        for pid in ids:
            if pid <= 0 or pid >= pages:
                issues.append(
                    _issue(
                        "catalog.version.page",
                        f"v{version} 的链里含越界页 {pid}",
                    )
                )
            owner = seen_pages.get(pid)
            if owner is None:
                seen_pages[pid] = version
            elif owner != version:
                issues.append(
                    _issue(
                        "catalog.version.shared_page",
                        f"页 {pid} 同时出现在 v{owner} 与 v{version} 的目录链里",
                    )
                )
        if index + 1 < len(entries):
            next_entry = entries[index + 1]
            next_version = int(next_entry.get("version", 0))
            if version <= next_version:
                issues.append(
                    _issue(
                        "catalog.version.order",
                        f"版本顺序不是严格递减：v{version} 后面是 v{next_version}",
                    )
                )
            if int(entry.get("previous_root", 0) or 0) != int(next_entry.get("root", 0)):
                issues.append(
                    _issue(
                        "catalog.version.link",
                        f"v{version} 的 previous_root={entry.get('previous_root')} "
                        f"与下一版根页 {next_entry.get('root')} 不一致",
                    )
                )
    checks.append(
        _check(
            "catalog-chain",
            issues,
            f"{len(entries)} 版，{len(seen_pages)} 个目录页",
            skip=None if entries else "没有可读的版本窗口",
        )
    )

    # -- 3. 负载可解码 ------------------------------------------------------
    issues = []
    decode_targets = entries if deep else entries[:1]
    decoded = 0
    for entry in decode_targets:
        entry_root = int(entry.get("root", 0))
        if entry_root <= 0 or entry_root >= pages:
            continue
        data = catalog._load_payload(entry_root, cache=False)
        if data is None:
            issues.append(
                _issue(
                    "catalog.payload",
                    f"v{entry.get('version')} 的负载解不出来（根页 {entry_root}）",
                )
            )
        else:
            decoded += 1
    checks.append(
        _check(
            "catalog-payload",
            issues,
            f"解出 {decoded} 版负载" + ("（整窗）" if deep else "（仅当前版）"),
            skip=None if entries else "没有可读的版本窗口",
        )
    )

    # -- 4. 表与索引的根页 --------------------------------------------------
    issues = []
    live_pages: dict[int, str] = {}
    for name, table in catalog.tables.items():
        for label, pid in (("root_page", table.root_page), ("last_page", table.last_page)):
            pid = int(pid)
            if pid == INVALID_PAGE_ID:
                continue
            if pid <= 0 or pid >= pages:
                issues.append(
                    _issue(
                        "table.page",
                        f"表 {name} 的 {label}={pid} 不在文件范围 [1, {pages - 1}]",
                    )
                )
            else:
                live_pages.setdefault(pid, f"表 {name} 的 {label}")
        for index_name, index in table.indexes.items():
            pid = int(index.root_page)
            if pid == INVALID_PAGE_ID:
                continue
            if pid <= 0 or pid >= pages:
                issues.append(
                    _issue(
                        "index.page",
                        f"索引 {name}.{index_name} 的 root_page={pid} 越界",
                    )
                )
            else:
                live_pages.setdefault(pid, f"索引 {name}.{index_name}")
    checks.append(_check("table-roots", issues, f"{len(catalog.tables)} 张表"))

    # -- 5. 空闲表 ----------------------------------------------------------
    issues = []
    try:
        free_ids = [int(pid) for pid in db.disk.free_page_ids()]
    except Exception as exc:  # pragma: no cover - 只为坏文件兜底
        free_ids = []
        issues.append(_issue("free.unreadable", f"空闲表读不出来：{exc}"))
    free_seen: set[int] = set()
    for pid in free_ids:
        if pid <= 0 or pid >= pages:
            issues.append(
                _issue("free.range", f"空闲页 {pid} 不在文件范围 [1, {pages - 1}]")
            )
            continue
        if pid in free_seen:
            issues.append(_issue("free.duplicate", f"空闲页 {pid} 重复出现"))
        free_seen.add(pid)
        if pid in seen_pages:
            issues.append(
                _issue(
                    "free.catalog",
                    f"空闲页 {pid} 仍被目录 v{seen_pages[pid]} 引用",
                )
            )
        if pid in live_pages:
            issues.append(
                _issue("free.live", f"空闲页 {pid} 仍是 {live_pages[pid]} 的根页")
            )
    checks.append(_check("free-list", issues, f"{len(free_seen)} 个空闲页"))

    failures = [
        {"check": check["name"], **issue}
        for check in checks
        for issue in check["issues"]
    ]
    return {
        "path": str(getattr(db, "path", "")),
        "pages": pages,
        "ok": not failures,
        "checks": checks,
        "failures": failures,
        "counts": {
            "tables": len(catalog.tables),
            "versions": len(entries),
            "catalog_pages": len(seen_pages),
            "free_pages": len(free_seen),
        },
    }
