"""数据目录完整性检查（数据库版的 ``fsck``）。

## 为什么需要它

"崩溃恢复之后库还能打开、行数也对"是个**很弱**的结论。页链可能断在中间、
索引可能漏了一条、外键可能悬空、空闲表可能把还活着的页登记成可复用——这些
都能让库"看起来正常"直到某天写到那块空间上。

所以这里把引擎**声称**的每一条结构不变量变成一次可执行的检查，输出一份可以
贴进故障单的报告。判据只有一条：**能不能指出具体哪个表、哪个索引、哪一行坏了**。

## 检查项

| 代码 | 含义 |
|---|---|
| `catalog.root_unreadable` | 表的堆根页读不出来 |
| `btree.invariant` | B+ 树结构不变量（键序、孩子数、叶子深度、叶子链）被破坏 |
| `index.entry_missing` | 一行对自己的索引"不可见"（点查找不到它） |
| `unique.duplicate` | 唯一索引上两个可见行同键 |
| `fk.partial_null` | `MATCH FULL` 的行出现部分 NULL |
| `fk.dangling` | 子行引用了不存在的父行 |
| `freelist.bad_entry` | 空闲表里出现非法页号（0 / 越界 / 重复） |
| `freelist.live_page` | 空闲表把目录根或表根登记成了可复用 |
| `ledger.not_monotonic` | 提交账本的 LSN 不严格递增或超出 WAL 末尾 |
| `page.lsn_zero` | 页里有条目却 `pageLSN=0` —— 页级增量备份会整片跳过它 |
| `mvcc.unreachable_row` | 一行的**唯一**物理版本属于未提交/已中止的事务，且没有 `prev` 可回退 → 这行谁都看不到 |

| `catalog.version_order` | 版本窗口里版本号不是严格递减 |
| `catalog.version_link` | 某版的 `previous_root` 与下一版根页对不上 |
| `catalog.version_page` | 目录链里的页号越界（文件范围之外） |
| `catalog.version_shared_page` | 两个版本的目录链共用同一个页 |
| `catalog.payload` | 目录负载解不出来（默认只解当前版，`--deep` 解整窗） |
| `catalog.root_range` | 目录根 / 表 `root_page`/`last_page` / 索引 `root_page` 越界 |

索引项"多出来"**不是**错误：这个引擎的唯一索引项延迟到 VACUUM 才回收，陈旧项
是设计的一部分（唯一性按堆可见性判定）。所以这里只查"该有的没有"。

## 用法

```bash
python -m lumendb check --path /data/db        # 退出码 0=干净 1=有问题
```

也可以直接在已打开的库上跑（测试与掉电模糊测试就是这么用的）：
``check_open_database(db)``。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from .storage.btree import BPlusTree, KeyCodec
from .storage.heap import HeapFile
from .storage.page import INVALID_PAGE_ID, Page, PageType
from .storage.pager import ABORT_MODE_LOGICAL, ABORT_MODE_UNKNOWN

ERROR = "error"


@dataclass
class Finding:
    code: str
    detail: str
    severity: str = ERROR


@dataclass
class Report:
    path: str = ""
    tables: int = 0
    indexes: int = 0
    rows: int = 0
    checks: list[str] = field(default_factory=list)
    findings: list[Finding] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.findings

    def add(self, code: str, detail: str) -> None:
        self.findings.append(Finding(code=code, detail=detail))

    def as_dict(self) -> dict:
        return {
            "path": self.path,
            "ok": self.ok,
            "tables": self.tables,
            "indexes": self.indexes,
            "rows": self.rows,
            "checks": self.checks,
            "findings": [
                {"code": f.code, "severity": f.severity, "detail": f.detail}
                for f in self.findings
            ],
        }


def _tree(db: Any, table: Any, index: Any) -> BPlusTree:
    specs = [table.column(name).type for name in index.columns]
    return BPlusTree(
        db.bp,
        KeyCodec(specs),
        index.root_page,
        unique=False,
        name=index.name,
        root_cell=index,
        root_lock=db.catalog.index_root_lock(table.name, index.name),
    )


def _key_for(table: Any, index: Any, values: list[Any]) -> Optional[list]:
    key: list[Any] = []
    for name in index.columns:
        value = values[table.column_index(name)]
        if value is None:
            return None  # NULL 不进索引
        key.append(value)
    return key


def _check_catalog_chain(db: Any, report: Report, *, deep: bool = False) -> None:
    """目录版本链与根页范围：链内页号、前后指针、跨版共用页、负载可解码。

    空闲表那一节只看“空闲页是不是活页”，这里看的是**目录自己**有没有断：
    裁剪/搬迁写错 `previous_root`、把还在引用的页发给别的版本，都不会让库
    打不开，只会让历史读越走越偏，直到某次分配盖掉它。
    """
    catalog = db.catalog
    store = catalog._store
    pages = int(db.disk.num_pages)
    if pages < 1:
        report.add("catalog.root_range", "文件没有任何页")
        return

    # -- 根页范围 ---------------------------------------------------------
    report.checks.append("catalog.root_range")
    root = int(store.current_root())
    # 0 / INVALID_PAGE_ID 表示“还没有目录”（空库或刚建库），不是损坏；
    # 只有落在文件范围之外的非零页号才是问题。
    if root not in (0, INVALID_PAGE_ID) and (root < 0 or root >= pages):
        report.add(
            "catalog.root_range",
            f"当前目录根页 {root} 不在文件范围 [1, {pages - 1}]",
        )
    for name, table in catalog.tables.items():
        for label in ("root_page", "last_page"):
            pid = int(getattr(table, label))
            if pid == INVALID_PAGE_ID:
                continue
            if pid <= 0 or pid >= pages:
                report.add(
                    "catalog.root_range",
                    f"表 {name} 的 {label}={pid} 不在文件范围 [1, {pages - 1}]",
                )
        for index_name, index in table.indexes.items():
            pid = int(index.root_page)
            if pid == INVALID_PAGE_ID:
                continue
            if pid <= 0 or pid >= pages:
                report.add(
                    "catalog.root_range",
                    f"索引 {name}.{index_name} 的 root_page={pid} 越界",
                )

    # -- 版本链 -----------------------------------------------------------
    entries = list(catalog._window_entries())
    if not entries:
        return
    report.checks.append("catalog.version_order")
    report.checks.append("catalog.version_link")
    report.checks.append("catalog.version_page")
    report.checks.append("catalog.version_shared_page")
    owner_of: dict[int, int] = {}
    for index, entry in enumerate(entries):
        version = int(entry.get("version", 0))
        entry_root = int(entry.get("root", 0) or 0)
        if entry_root <= 0 or entry_root >= pages:
            report.add(
                "catalog.version_page",
                f"v{version} 的根页 {entry_root} 不在文件范围 [1, {pages - 1}]",
            )
            continue
        try:
            ids = [int(pid) for pid in store.chain_page_ids(entry_root)]
        except Exception as exc:
            report.add(
                "catalog.version_page",
                f"v{version} 的目录链读不出来：{type(exc).__name__}: {exc}",
            )
            continue
        for pid in ids:
            if pid <= 0 or pid >= pages:
                report.add(
                    "catalog.version_page", f"v{version} 的目录链含越界页 {pid}"
                )
            owner = owner_of.get(pid)
            if owner is None:
                owner_of[pid] = version
            elif owner != version:
                report.add(
                    "catalog.version_shared_page",
                    f"页 {pid} 同时出现在 v{owner} 与 v{version} 的目录链里",
                )
        if index + 1 < len(entries):
            nxt = entries[index + 1]
            nxt_version = int(nxt.get("version", 0))
            if version <= nxt_version:
                report.add(
                    "catalog.version_order",
                    f"版本顺序不是严格递减：v{version} 后面是 v{nxt_version}",
                )
            if int(entry.get("previous_root", 0) or 0) != int(nxt.get("root", 0) or 0):
                report.add(
                    "catalog.version_link",
                    f"v{version} 的 previous_root={entry.get('previous_root')} "
                    f"与下一版根页 {nxt.get('root')} 不一致",
                )

    # -- 负载可解码 -------------------------------------------------------
    report.checks.append("catalog.payload")
    targets = entries if deep else entries[:1]
    for entry in targets:
        entry_root = int(entry.get("root", 0) or 0)
        if entry_root <= 0 or entry_root >= pages:
            continue
        if catalog._load_payload(entry_root, cache=False) is None:
            report.add(
                "catalog.payload",
                f"v{entry.get('version')} 的目录负载解不出来（根页 {entry_root}）",
            )


def _page_bytes(db: Any, page_id: int) -> bytes:
    """取一页的当前内容：在缓冲池里就用内存里的，否则读磁盘。

    不能一律读磁盘：脏页还没落盘时，磁盘上是旧内容，检查会看到"看起来对"的
    页而漏掉内存里的问题（反过来也一样）。
    """
    frame = getattr(db.bp, "_frames", {}).get(page_id)
    if frame is not None:
        return bytes(frame.buf)
    return db.disk.read_page(page_id)


def check_open_database(db: Any, *, path: str = "", deep: bool = False) -> Report:
    """在已打开的库上跑完整检查；不写任何东西（只读事务）。

    ``deep=True`` 时把版本窗口里每一版目录负载都解压一遍（默认只解当前版）。
    """
    report = Report(path=path or str(getattr(db, "path", "")))
    tables = list(db.catalog.list_tables())
    report.tables = len(tables)
    indexes = [idx for t in tables for idx in t.indexes.values()]
    report.indexes = len(indexes)

    txn = db.txns.begin(read_only=True)
    try:
        visible: dict[str, list[tuple[Any, list[Any]]]] = {}

        # ---- 1. 堆根页可读 + 可见行收集 --------------------------------
        report.checks.append("catalog.root_unreadable")
        for table in tables:
            heap = HeapFile(db.bp, table, db.txns)
            try:
                visible[table.name] = list(heap.scan(txn))
            except Exception as exc:  # 页链断掉/页号越界都在这里暴露
                report.add(
                    "catalog.root_unreadable",
                    f"表 {table.name} 的堆扫描失败：{type(exc).__name__}: {exc}",
                )
                visible[table.name] = []
            report.rows += len(visible[table.name])

        # ---- 2. B+ 树结构不变量 ---------------------------------------
        report.checks.append("btree.invariant")
        for table in tables:
            for index in table.indexes.values():
                try:
                    _tree(db, table, index).check_invariants()
                except Exception as exc:
                    report.add(
                        "btree.invariant",
                        f"索引 {table.name}.{index.name}：{type(exc).__name__}: {exc}",
                    )

        # ---- 3. 每一行都必须能被自己的索引找到 -------------------------
        report.checks.append("index.entry_missing")
        for table in tables:
            rows = visible.get(table.name, [])
            for index in table.indexes.values():
                tree = _tree(db, table, index)
                for rid, values in rows:
                    key = _key_for(table, index, values)
                    if key is None:
                        continue
                    try:
                        found = rid in tree.lookup(txn, key)
                    except Exception as exc:
                        report.add(
                            "btree.invariant",
                            f"索引 {table.name}.{index.name} 点查失败："
                            f"{type(exc).__name__}: {exc}",
                        )
                        break
                    if not found:
                        report.add(
                            "index.entry_missing",
                            f"表 {table.name} 的行 {tuple(values)} 在索引 "
                            f"{index.name} 上查不到（rid={rid}）",
                        )

        # ---- 4. 唯一索引不能有重复可见键 -------------------------------
        report.checks.append("unique.duplicate")
        for table in tables:
            rows = visible.get(table.name, [])
            for index in table.indexes.values():
                if not index.unique:
                    continue
                seen: dict[tuple, Any] = {}
                for rid, values in rows:
                    key = _key_for(table, index, values)
                    if key is None:
                        continue
                    normalized = tuple(key)
                    if normalized in seen:
                        report.add(
                            "unique.duplicate",
                            f"唯一索引 {table.name}.{index.name} 上键 {normalized} "
                            f"同时属于 rid={seen[normalized]} 与 rid={rid}",
                        )
                    else:
                        seen[normalized] = rid

        # ---- 5. 外键 ---------------------------------------------------
        report.checks.append("fk.dangling")
        for table in tables:
            rows = visible.get(table.name, [])
            for fk in table.foreign_keys.values():
                parent = db.catalog.get_table(fk.ref_table)
                parent_rows = visible.get(parent.name, [])
                positions = [parent.column_index(n) for n in fk.ref_columns]
                parent_keys = {
                    tuple(values[pos] for pos in positions)
                    for _rid, values in parent_rows
                }
                for rid, values in rows:
                    local = tuple(values[table.column_index(n)] for n in fk.columns)
                    if all(value is None for value in local):
                        continue
                    if any(value is None for value in local):
                        if fk.match_type == "FULL":
                            report.add(
                                "fk.partial_null",
                                f"表 {table.name} 的行 {tuple(values)} 在 MATCH FULL "
                                f"约束 {fk.name} 上出现部分 NULL：{local}",
                            )
                        continue
                    if local not in parent_keys:
                        report.add(
                            "fk.dangling",
                            f"表 {table.name} 的行 {tuple(values)} 通过约束 {fk.name} "
                            f"引用了不存在的 {parent.name}{list(fk.ref_columns)}={local}",
                        )
    finally:
        try:
            db.txns.commit(txn)
        except Exception:
            db.txns.abort(txn)

    # ---- 5.4 版本链可达性 ----------------------------------------------
    #
    # 一个逻辑行只要"最新的物理版本不可见、又没有 prev 可回退"，就整行消失。
    # 这条检查来自实测：一次掉电之后，一条已回滚 UPDATE 的版本留在了页上
    # （xmin 属于 aborted 事务、flags=ROOT、prev=INVALID），而旧的已提交版本已经
    # 被 VACUUM 收走——`SELECT` 看不到这一行，fsck 当时却报"干净"。
    report.checks.append("mvcc.unreachable_row")
    # 只在**物理 undo** 模式下查这一条。
    #
    # 并发模式（``bp.logical_abort``）下，中止事务的 DML **按设计不做物理 undo**：
    # 记录留在页上、读者靠 xmin 可见性跳过、由 VACUUM 回收。那种"中止的插入"
    # 与"真损坏"在形状上完全一样（都是 ROOT + 未提交 xmin + prev=INVALID），
    # 所以在这种模式下报它只会制造假阳性——实测就是这样：并发掉电用例里两条
    # 从未提交的插入被当成了损坏。
    #
    # 关键是这个模式必须取**库的持久属性**，不能看本次打开的运行期参数：
    # 掉电用例用并发模式建库、再用默认参数重开做检查，此时 ``bp.logical_abort``
    # 是 False，但库里那些中止插入仍是逻辑中止留下的。元数据页的
    # ``abort_mode`` 在建库时定下、不同参数重开不覆盖，才是正确判据。
    # 老库（UNKNOWN）没有这个字段，回落到运行期值，保持兼容。
    _meta = getattr(db, "disk", None)
    _mode = (
        getattr(_meta.meta, "abort_mode", ABORT_MODE_UNKNOWN)
        if _meta
        else ABORT_MODE_UNKNOWN
    )
    if _mode == ABORT_MODE_UNKNOWN:
        logical_abort = bool(getattr(db.bp, "logical_abort", False))
    else:
        logical_abort = _mode == ABORT_MODE_LOGICAL
    check_unreachable = not logical_abort
    for table in tables:
        heap = HeapFile(db.bp, table, db.txns)
        try:
            page_ids = heap.collect_pages()
        except Exception:
            continue
        for page_id in page_ids:
            try:
                page = db.bp.fetch_page(page_id)
            except Exception:
                continue
            try:
                # 缓冲池只缓存原始字节，槽位数在页头偏移 2（u16）。
                nslots = int.from_bytes(bytes(page.buf)[2:4], "little")
            finally:
                db.bp.unpin(page_id)
            for slot in range(nslots):
                try:
                    got = heap._read_rid((page_id, slot))
                except Exception:
                    continue
                if got is None:
                    continue
                _page, record = got
                header = record.header
                if not header.flags & 0x02:  # FLAG_ROOT：只有根记录代表一个逻辑行
                    continue
                if header.xmin == 0:
                    continue
                # 只看**插入这个版本的事务**是否可见：xmax 传 0，否则"正常删除的
                # 行"（xmax 已提交、prev=INVALID）会被误报成不可达——第一版就是
                # 这么写的，结果在其它种子上立刻假红。
                if db.txns.is_visible(txn, header.xmin, 0, header.flags, ri=True):
                    continue
                if header.prev_page != INVALID_PAGE_ID:
                    continue
                if not check_unreachable:
                    continue
                report.add(
                    "mvcc.unreachable_row",
                    f"表 {table.name} 的行 {tuple(record.values)}"
                    f"（rid=({page_id}, {slot})）唯一版本来自未提交/已中止事务 "
                    f"xid={header.xmin}，且 prev 是 INVALID：这条逻辑行对任何读者"
                    "都不可见（通常是 loser 的 undo 被跳过、旧版本又被回收）",
                )

    # ---- 5.5 页级 LSN --------------------------------------------------
    #
    # 这条检查是从一个真实 bug 反推出来的：B+ 树的整页赋值把 pageLSN 覆盖回旧值，
    # 索引页的 pageLSN 恒为 0；而页级增量基准备份只传 `pageLSN > base_lsn` 的页，
    # 于是重建出来的副本"有行、没索引"。测不到这一点的代价是：查询静默少行。
    report.checks.append("page.lsn")
    # 只查"有内容却 pageLSN=0"。
    #
    # 不查"pageLSN 超出 WAL 末尾"：这个比较**不成立**。checkpoint 会裁掉旧 WAL
    # 段，掉电后幸存的 WAL 末尾可以低于页里记录的 LSN——那是被裁掉的历史，不是
    # 错误。第一版加了这条，结果在掉电模糊测试里 12 条假红。宁可少查一条，
    # 也不要留一条会喊狼来了的检查。
    for page_id in range(int(db.disk.num_pages)):
        try:
            raw = _page_bytes(db, page_id)
        except Exception as exc:
            report.add(
                "catalog.root_unreadable",
                f"页 {page_id} 读不出来：{type(exc).__name__}: {exc}",
            )
            continue
        page = Page(page_id, raw)
        page_type = page.page_type
        lsn = page.page_lsn
        if page_type in (PageType.HEAP, PageType.BTREE_LEAF, PageType.BTREE_INTERNAL):
            count = int.from_bytes(raw[2:4], "little")
            if count > 0 and lsn == 0:
                report.add(
                    "page.lsn_zero",
                    f"页 {page_id}（type={page_type}）有 {count} 个条目，"
                    "但 pageLSN 是 0：页级增量备份会跳过它，重建后的副本会缺数据",
                )

    # ---- 6. 空闲表 -----------------------------------------------------
    report.checks.append("freelist.bad_entry")
    try:
        free = db.disk.meta.free_page_ids()
        next_page = db.disk.meta.next_page
        seen_ids: set[int] = set()
        for pid in free:
            if pid == 0 or pid >= next_page:
                report.add(
                    "freelist.bad_entry",
                    f"空闲表包含非法页号 {pid}（next_page={next_page}）",
                )
            if pid in seen_ids:
                report.add("freelist.bad_entry", f"空闲表里页号 {pid} 重复")
            seen_ids.add(pid)
            if pid == db.disk.meta.catalog_root:
                report.add(
                    "freelist.live_page",
                    f"页 {pid} 是目录根，却被登记成空闲可复用",
                )
        for table in tables:
            if table.root_page in seen_ids:
                report.add(
                    "freelist.live_page",
                    f"页 {table.root_page} 是表 {table.name} 的堆根，"
                    "却被登记成空闲可复用",
                )
    except Exception as exc:
        report.add(
            "freelist.bad_entry", f"读空闲表失败：{type(exc).__name__}: {exc}"
        )

    # ---- 7. 提交账本 ---------------------------------------------------
    report.checks.append("ledger.not_monotonic")
    try:
        entries = db.txns.commit_log()
        last = -1
        for xid, lsn in entries:
            if lsn <= last:
                report.add(
                    "ledger.not_monotonic",
                    f"提交账本在 xid={xid} 处不严格递增（lsn={lsn} ≤ {last}）",
                )
                break
            last = lsn
        # 副本不写自己的 WAL：账本里记的是**主库**的提交 LSN，拿它跟本地空
        # WAL 比必然"超出"。这条界只对主库成立。
        #
        # 判"是不是副本"不能只看 ``read_only``：``lumendb check`` 默认以可写
        # 方式打开（这样看到的才是"重启之后"的状态），于是 `_read_only` 为假，
        # 副本目录照样误报。真正可靠的信号是目录里的 ``replica.lsn``——只有副本
        # 会写它。
        is_replica = bool(getattr(db, "_read_only", False)) or (
            Path(report.path).joinpath("replica.lsn").exists()
            if report.path
            else False
        )
        if not is_replica:
            wal_end = int(db.wal.last_lsn)
            if entries and entries[-1][1] > wal_end:
                report.add(
                    "ledger.not_monotonic",
                    f"提交账本的最后提交点 {entries[-1][1]} 超出 WAL 末尾 {wal_end}",
                )
    except Exception as exc:
        report.add(
            "ledger.not_monotonic", f"读提交账本失败：{type(exc).__name__}: {exc}"
        )

    # ---- 8. 目录版本链与根页范围 ---------------------------------------
    try:
        _check_catalog_chain(db, report, deep=deep)
    except Exception as exc:
        report.add(
            "catalog.version_page",
            f"目录版本链检查自身失败：{type(exc).__name__}: {exc}",
        )

    return report


def check_database(path: str | Path, *, deep: bool = False, **kwargs: Any) -> Report:
    """打开数据目录、跑检查、关掉。"""
    from .engine.database import Database

    db = Database(path, **kwargs)
    try:
        return check_open_database(db, path=str(path), deep=deep)
    finally:
        db.close()


def render(report: Report, *, limit: int = 20) -> str:
    lines = ["# LumenDB 完整性检查", ""]
    lines.append(f"- 目录：`{report.path}`")
    lines.append(f"- 结论：**{'干净' if report.ok else f'发现 {len(report.findings)} 处问题'}**")
    lines.append("")
    lines.append(
        f"- 表 {report.tables} 张、索引 {report.indexes} 个、可见行 {report.rows} 条"
    )
    lines.append(f"- 检查项：{', '.join(report.checks)}")
    lines.append(
        "- 口径：打开目录时会先执行崩溃恢复（与正常启动一致），"
        "所以这里检查的是**重启之后**的状态，不是崩溃瞬间的原始字节。"
    )
    if report.findings:
        lines.append("")
        lines.append("| 代码 | 详情 |")
        lines.append("|---|---|")
        for finding in report.findings[:limit]:
            detail = finding.detail.replace("|", "\\|")
            lines.append(f"| `{finding.code}` | {detail} |")
        hidden = len(report.findings) - limit
        if hidden > 0:
            lines.append("")
            lines.append(f"（另有 {hidden} 条未列出）")
    return "\n".join(lines)


__all__ = ["Finding", "Report", "check_database", "check_open_database", "render"]
