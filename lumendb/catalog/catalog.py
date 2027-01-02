"""目录管理：表的增删查与序列化。"""

from __future__ import annotations

import functools
import json
from collections import OrderedDict
from datetime import datetime, timezone
import threading
from dataclasses import replace
from typing import Optional

from ..errors import (
    BinderError,
    CatalogError,
    ColumnNotFoundError,
    IndexAlreadyExistsError,
    IndexNotFoundError,
    TableAlreadyExistsError,
    TableNotFoundError,
    NotSupportedError,
)
from ..storage.page import INVALID_PAGE_ID
from ..storage.txn import Transaction
from .schema import (
    CheckDef,
    Column,
    ForeignKeyDef,
    IndexDef,
    TableDef,
    validate_table_def,
)
from .store import CatalogStore
from .feedback import FeedbackModel

CATALOG_VERSION = 1


def _rewrite_check_tokens(
    checks: dict[str, CheckDef],
    old_name: str,
    new_name: str,
    *,
    qualifier_only: bool,
) -> dict[str, CheckDef]:
    """重命名表/列时同步 CHECK token 里的标识符引用。

    列重命名跳过 ``old.col`` 里的表限定符；表重命名只改 ``old.col`` 里的
    表限定符。这样不会把同名的列引用误当成表名。
    """
    rewritten: dict[str, CheckDef] = {}
    old_key = old_name.lower()
    for key, check in checks.items():
        tokens = list(check.tokens)
        for i, (kind, value) in enumerate(tokens):
            if kind != "ident" or value.lower() != old_key:
                continue
            next_is_dot = (
                i + 1 < len(tokens)
                and tokens[i + 1][0] == "dot"
            )
            if qualifier_only and not next_is_dot:
                continue
            if not qualifier_only and next_is_dot:
                continue
            tokens[i] = (kind, new_name.lower())
        rewritten[key] = CheckDef(
            name=check.name,
            tokens=tuple(tokens),
            validated=check.validated,
        )
    return rewritten


def _locked(method):
    """目录的读/写方法互斥。

    线协议的服务端并发（docs/concurrency.md 第 1.8 步）会让多个连接的
    SELECT 在各自线程里同时读目录；而 DDL 线程会 ``insert``/``del``
    ``self.tables``。CPython 保证单次 dict 操作原子，但**迭代**期间被改会抛
    ``RuntimeError: dictionary changed size during iteration``——所以凡是
    遍历 dict 的方法（以及所有会改 dict 的方法）都进同一把 RLock。
    锁是叶子锁：持有 ``Database._write_lock`` 的写路径可以继续拿它，
    反向（目录锁内去拿写锁）不存在。
    """

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)

    return wrapper


def _utc_now_iso() -> str:
    """目录版本时间戳；用微秒避免同一秒内多次 DDL 无法按时间区分。"""
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class Catalog:
    #: 默认保留的 catalog 版本数；与 ``history()`` 的默认上限一致。
    DEFAULT_HISTORY_LIMIT = 1000
    #: 已解压目录负载的默认内存上限（按原始负载字节计）。
    DEFAULT_PAYLOAD_CACHE_BYTES = 4 * 1024 * 1024
    #: 版本清单投影的默认内存上限（按估算的 Python 对象字节计）。
    #: 整窗投影装不下时干脆不缓存；需要更长历史清单时可调大或关掉。
    DEFAULT_HISTORY_CACHE_BYTES = 16 * 1024 * 1024

    def __init__(
        self,
        store: CatalogStore,
        *,
        history_limit: int = DEFAULT_HISTORY_LIMIT,
        payload_cache_bytes: int = DEFAULT_PAYLOAD_CACHE_BYTES,
        history_cache_bytes: int = DEFAULT_HISTORY_CACHE_BYTES,
        history_page_budget: int = 0,
    ) -> None:
        if history_limit < 1:
            raise ValueError("history_limit 必须不小于 1")
        if history_page_budget < 0:
            raise ValueError("history_page_budget 不能为负")
        if payload_cache_bytes < 0:
            raise ValueError("payload_cache_bytes 不能为负")
        if history_cache_bytes < 0:
            raise ValueError("history_cache_bytes 不能为负")
        self._store = store
        self._history_limit = history_limit
        #: 配置的版本数上限；页预算只把“生效上限”压下来，不会改这个值。
        self._history_limit_base = history_limit
        #: 目录版本历史的页数预算（0 = 只按版本数裁剪）。超预算时在写下一版
        #: 之前把 ``history_limit`` 收紧，裁剪水位随之抬高。
        self._history_page_budget = history_page_budget
        self._payload_cache_bytes = payload_cache_bytes
        self._history_cache_bytes = history_cache_bytes
        self._lock = threading.RLock()
        self.tables: dict[str, TableDef] = {}
        #: 查询反馈选择率模型（EXPLAIN ANALYZE 观测；优化器估计优先查它）
        self.feedback = FeedbackModel()
        #: 逻辑 schema 版本序号；只在 schema 形状变化时递增，纯页根更新不增。
        self.catalog_version = 0
        #: 上一个 schema 版本的目录根页；用于版本链回溯。
        self._previous_root = 0
        #: 当前 schema 版本的创建时间（UTC ISO-8601），用于按时间定位目录版本。
        self.catalog_created_at = ""
        #: 最近一次落盘时的形状版本，用来识别“这次 persist 是否改形状”。
        self._last_shape_version = 0
        #: 只在列/表/索引/视图形状变化时递增；TRUNCATE/REINDEX 只换根页不增。
        self._shape_version = 0
        #: 当前版本链实际保留的版本数（含当前）；用于判断是否需要裁剪。
        self._version_count = 0
        #: 保留链最老的 catalog 版本号；更老版本的目录页已回收。
        self._history_floor_version = 1
        #: 保留窗口内各 schema 版本的链头摘要，索引 0 是最新版本；空表示待重建。
        #: 每项 ``{root, version, created_at, previous_root, floor}``：裁剪用它
        #: 找水位，读路径（`history` / `AT TIME` / `AT CATALOG VERSION`）也用它，
        #: 因此版本定位不再需要读目录页。
        self._window: list[dict] = []
        #: 目录根页 -> (已解析负载, 原始字节数)，LRU。``SHOW CATALOG VERSIONS``
        #: 或反复按版本查表时，同一份目录版本不必重复解压。包成有界缓存是
        #: 因为 1000 表 × 1000 版的解析结果远超可用内存。
        self._payload_cache: "OrderedDict[int, tuple[dict, int]]" = OrderedDict()
        self._payload_cache_total = 0
        #: 整窗版本投影快照：``{roots, rows, bytes}``。``SHOW CATALOG
        #: VERSIONS`` 重复执行时直接复用，不再逐版解压；窗口一旦变化就整体
        #: 作废，避免 LRU 在整窗遍历下互相淘汰。
        self._history_snapshot: Optional[dict] = None
        #: 视图名 -> ``AS`` 之后的词法 token 列表；只读、不落数据页。
        self.views: dict[str, list[tuple[str, str]]] = {}
        #: 视图名 -> 显式列名（可选）；空列表表示沿用查询输出的列名。
        self.view_columns: dict[str, list[str]] = {}
        #: 视图名 -> 实际引用到的表/视图名；用于拒绝悬空的 DROP。
        self.view_dependencies: dict[str, set[str]] = {}
        #: 视图名 -> 实际引用到的基表列 (表名, 列名)；用于列级依赖检查。
        self.view_column_dependencies: dict[str, set[tuple[str, str]]] = {}
        self._loaded = False
        #: DML 可能改动表/索引的根页，由执行器置位，提交前统一落盘
        self.dirty = False
        #: schema 形状版本：DDL 与副本重载目录时递增，供绑定计划缓存失效。
        self.schema_version = 0
        #: (表名, 索引名) -> 根页锁。B+ 树是每语句新建的短命对象，根分裂的
        #: 串行化必须挂在目录上才能跨实例共享；否则两个线程各拿一把实例锁，
        #: 同时建新根并各自回写，后写者覆盖前者，子树失联。
        self._index_root_locks: dict[tuple[str, str], threading.RLock] = {}

    @_locked
    def bump_schema(self, *, shape: bool = True) -> None:
        """失效计划缓存；``shape=True`` 时同时推进持久 catalog 版本。

        TRUNCATE/REINDEX 只换根页、不改列/索引形状，调用方传 ``shape=False``：
        schema_version 仍递增（旧计划里的页对象可能过期），但不会为每次
        TRUNCATE 累积一个可回溯的目录版本页。
        """
        self.schema_version += 1
        if shape:
            self._shape_version += 1

    @_locked
    def mark_dirty(self) -> None:
        self.dirty = True

    @_locked
    def index_root_lock(self, table_name: str, index_name: str) -> threading.RLock:
        """返回某索引的根页锁（同库同名共享一把）。"""
        key = (table_name, index_name)
        lock = self._index_root_locks.get(key)
        if lock is None:
            lock = threading.RLock()
            self._index_root_locks[key] = lock
        return lock

    # ------------------------------------------------------------------
    # 加载 / 持久化
    # ------------------------------------------------------------------

    @_locked
    def load(self) -> None:
        raw = self._store.load()
        self.tables.clear()
        self.views.clear()
        self.view_columns.clear()
        self.view_dependencies.clear()
        self.view_column_dependencies.clear()
        if raw:
            try:
                data = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise NotSupportedError(
                    "目录内容无法解析",
                    detail=str(exc),
                    hint="数据文件可能损坏，或来自不兼容的版本",
                ) from exc
            version = data.get("version")
            if version != CATALOG_VERSION:
                raise NotSupportedError(
                    f"目录版本 {version} 不受支持",
                    detail=f"当前仅支持版本 {CATALOG_VERSION}",
                )
            self.catalog_version = int(data.get("catalog_version", 1))
            self._previous_root = int(data.get("previous_root", 0))
            self._history_floor_version = int(data.get("history_floor_version", 1))
            self._history_floor_version = min(
                max(1, self._history_floor_version), max(1, self.catalog_version)
            )
            self._version_count = max(
                1, self.catalog_version - self._history_floor_version + 1
            )
            self.catalog_created_at = str(data.get("created_at", ""))
            for tdata in data.get("tables", []):
                table = TableDef.from_json(tdata)
                self.tables[table.name] = table
            self.feedback = FeedbackModel.from_json(data.get("feedback"))
            # 丢弃已删表的陈旧反馈条目，避免目录重开后残留幽灵统计
            for (tname, _col) in list(self.feedback._ndv_factor):
                if tname not in self.tables:
                    self.feedback.invalidate_table(tname)
            self.feedback._store = {
                t: cols for t, cols in self.feedback._store.items() if t in self.tables
            }
            self.feedback._bounds = {
                k: v for k, v in self.feedback._bounds.items() if k[0] in self.tables
            }
            live_join = {
                k: v
                for k, v in self.feedback._join_factor.items()
                if all(t in self.tables for pair in k for t, _ in pair)
            }
            self.feedback._join_factor = live_join
            self.feedback._join_observations = {
                k: v for k, v in self.feedback._join_observations.items() if k in live_join
            }
            for vdata in data.get("views", []):
                name = vdata["name"].lower()
                self.views[name] = [
                    (kind, value) for kind, value in vdata.get("tokens", [])
                ]
                self.view_columns[name] = list(vdata.get("columns", []))
                self.view_dependencies[name] = set(vdata.get("dependencies", []))
                self.view_column_dependencies[name] = {
                    (table, column)
                    for table, column in vdata.get("column_dependencies", [])
                }
        self._loaded = True
        # 重载后历史链可能来自别的进程/副本，内存窗口必须按新链重建。
        self._window.clear()
        # 目录页可能被别的进程改写过，任何解析结果都不能跨重载复用。
        self.invalidate_payload_cache()
        # 副本收到主库的目录页后会重载：旧计划引用的表/列对象已经过期。
        self.schema_version += 1
        # schema_version 是进程内计划缓存代际，不是持久值；重开库后从当前
        # 代际起算，避免把一次普通 DML 的目录保存误判成 schema 变化。
        self._last_shape_version = self._shape_version = self.catalog_version

    @_locked
    def persist(self, txn: Transaction) -> None:
        txn.wrote = True

        def clear_window() -> None:
            # 回滚会把根指针指回旧链；内存窗口里可能已经有被放弃的新根，
            # 下一次需要时按当前链重建即可。提交时 undo_log 不执行。
            self._window.clear()
            self._history_snapshot = None

        txn.undo_log.append(clear_window)
        previous_root = self._store.current_root()
        schema_changed = self._shape_version != self._last_shape_version
        if schema_changed:
            self.catalog_version += 1
            before_version = self.catalog_version - 1
            before_previous = self._previous_root
            before_created = self.catalog_created_at
            before_count = self._version_count
            before_floor = self._history_floor_version
            self._version_count += 1
            # 页预算必须在**写链头之前**收紧：水位字段直接写进这一版的链头，
            # 事后改内存里的 limit 会让“头里的水位”比“实际保留的窗口”低，
            # 重开库时窗口重建会顺着已经释放的 previous_root 继续走。
            self._shrink_limit_to_page_budget()
            self._history_floor_version = max(
                1, self.catalog_version - self._history_limit + 1
            )
            self.catalog_created_at = _utc_now_iso()

            def undo_version() -> None:
                # 回滚/失败的 DDL 不能留下一个“从未提交过”的 catalog 版本号。
                # schema_version 不回滚（它只负责失效计划缓存），所以这里
                # 只恢复版本序号、上一版根页、创建时间与裁剪水位。
                self.catalog_version = before_version
                self._previous_root = before_previous
                self.catalog_created_at = before_created
                self._version_count = before_count
                self._history_floor_version = before_floor

            # 在写盘之前登记：save 中途 EIO 时事务 abort 也要把版本号退回去。
            txn.undo_log.append(undo_version)
        history_root = previous_root if schema_changed else self._previous_root
        payload, payload_obj = self._encode_payload(history_root)
        pages_written = self._store.save(
            txn,
            payload,
            retain_old=schema_changed,
            header={
                "catalog_version": self.catalog_version,
                "previous_root": history_root,
                "history_floor_version": self._history_floor_version,
                "created_at": self.catalog_created_at,
            },
        )
        current_root = self._store.current_root()
        # 刚写出的这份目录版本直接进缓存：紧跟着的 SHOW/DDL 不用再解压一次。
        self._cache_payload(current_root, payload_obj, len(payload))

        def drop_payload_entry() -> None:
            # 回滚后根指针指回旧链，这份新链永远不会被读到。
            self._drop_cached(current_root)
            self._history_snapshot = None

        txn.undo_log.append(drop_payload_entry)
        if not schema_changed and previous_root and previous_root != current_root:
            # 普通 DML 的旧中间链已交给空闲页表；它的解析结果不再对应任何
            # 可回溯版本，留着只会占预算。schema 版本则必须保留（父版本）。
            self._drop_cached(previous_root)
        if not schema_changed:
            if self._window:
                # 普通 DML 只换当前版本的中间根页，不产生新版本；把窗口头
                # 换成新根，它下面的上一 schema 版本仍然有效。
                self._window[0]["root"] = current_root
                self._window[0]["pages"] = pages_written
            # 投影内容没变，整窗快照只需换一下头部的根页号。
            self._update_history_snapshot_head(current_root, pages_written)
            self.dirty = False
            return
        self._previous_root = previous_root
        self._last_shape_version = self._shape_version
        self._history_snapshot = None
        if self._window:
            # 新版本插到窗口头部；超出窗口的尾部由 _prune_history 弹掉。
            self._window.insert(
                0,
                {
                    "root": current_root,
                    "version": self.catalog_version,
                    "created_at": self.catalog_created_at,
                    "previous_root": previous_root,
                    "floor": self._history_floor_version,
                    "pages": pages_written,
                },
            )
        if self._version_count > self._history_limit:
            self._prune_history(txn)
            self._version_count = min(self._version_count, self._history_limit)
        self.dirty = False

    def _encode_payload(self, history_root: int) -> tuple[bytes, dict]:
        """把当前目录编码成一份可落盘的负载（返回字节与解析结果）。

        历史裁剪要按新水位重写当前版本的链头，负载内容与 persist 完全一样，
        所以两处共用这一个入口，避免字段顺序或视图结构出现两份实现。
        """
        payload_obj = {
            "version": CATALOG_VERSION,
            "catalog_version": self.catalog_version,
            "previous_root": history_root,
            "history_floor_version": self._history_floor_version,
            "created_at": self.catalog_created_at,
            "tables": [t.to_json() for t in self.tables.values()],
            "views": [
                {
                    "name": name,
                    "tokens": [[kind, value] for kind, value in tokens],
                    "columns": self.view_columns.get(name, []),
                    "dependencies": sorted(self.view_dependencies.get(name, set())),
                    "column_dependencies": sorted(
                        self.view_column_dependencies.get(name, set())
                    ),
                }
                for name, tokens in self.views.items()
            ],
        }
        if not self.feedback.empty():
            payload_obj["feedback"] = self.feedback.to_json()
        payload = json.dumps(
            payload_obj,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        return payload, payload_obj

    @_locked
    def trim_history(
        self, txn: Transaction, target_pages: Optional[int] = None
    ) -> dict[str, int]:
        """立刻按页预算收紧版本窗口，回收更老的整条目录链。

        平时裁剪只发生在“写下一个版本”时；批量建表之后想马上省空间，不该
        为了触发一次裁剪再改一次 schema。这里按 ``target_pages``（None 时用
        配置的页预算）算出目标窗口，重写当前版本链头里的 ``history_floor_version``
        再走一次 ``_prune_history``：水位和实际窗口仍然一致，重开库重建窗口
        不会沿着已经释放的 ``previous_root`` 往下走。

        只收不放：目标窗口比现有窗口大时原地返回，因为已回收的链找不回来。
        返回 ``kept``/``freed``/``floor``/``budget``。
        """
        budget = (
            self._history_page_budget
            if target_pages is None
            else max(1, int(target_pages))
        )
        if budget <= 0:
            raise ValueError(
                "VACUUM CATALOG 需要页预算：配置 --catalog-history-bytes 或写成 VACUUM CATALOG TO <页数>"
            )
        entries = self._window_entries()
        current = {
            "kept": len(entries),
            "freed": 0,
            "floor": self._history_floor_version,
            "budget": budget,
        }
        if not entries:
            return current
        count = len(entries)
        total = sum(int(entry.get("pages", 0) or 0) for entry in entries)
        average = max(1, -(-total // count))
        limit = max(1, budget // average)
        limit = min(limit, self._history_limit, count)
        if limit >= count:
            return current
        before_freed = len(txn.freed_pages)
        self._history_limit = limit
        self._history_floor_version = max(1, self.catalog_version - limit + 1)
        # 当前版本的链头写着水位，必须按新水位重写：不重写的话，重开库时
        # 窗口重建会用旧水位继续跟着已释放的 previous_root 往下读。
        payload, payload_obj = self._encode_payload(self._previous_root)
        pages_written = self._store.save(
            txn,
            payload,
            retain_old=False,
            header={
                "catalog_version": self.catalog_version,
                "previous_root": self._previous_root,
                "history_floor_version": self._history_floor_version,
                "created_at": self.catalog_created_at,
            },
        )
        new_root = self._store.current_root()
        self._cache_payload(new_root, payload_obj, len(payload))
        head = entries[0]
        self._drop_cached(int(head.get("root", 0) or 0))
        head["root"] = new_root
        head["pages"] = pages_written
        head["floor"] = self._history_floor_version
        self._prune_history(txn)
        self._version_count = min(self._version_count, self._history_limit)
        self._history_snapshot = None
        return {
            "kept": self._history_limit,
            "freed": len(txn.freed_pages) - before_freed,
            "floor": self._history_floor_version,
            "budget": budget,
        }

    def _rebuild_window(self) -> list[dict]:
        """按当前链重建保留窗口的版本摘要（最多 limit+1 项）。

        只读每版第一页的链头，不解压整份 payload。窗口通常只在重开库或
        回滚后的第一次访问时重建一次，之后每次 DDL 只插入一项、弹出一项。
        """
        entries: list[dict] = []
        root = self._store.current_root()
        seen: set[int] = set()
        floor: Optional[int] = None
        target = self._history_limit
        while root and root not in seen and len(entries) < target:
            header = self._chain_header(root)
            if header is None:
                break
            if floor is None:
                floor = max(1, int(header["history_floor_version"]))
            version = int(header["catalog_version"])
            if version < floor:
                break
            seen.add(root)
            entries.append(
                {
                    "root": root,
                    "version": version,
                    "created_at": str(header.get("created_at", "")),
                    "previous_root": int(header.get("previous_root", 0) or 0),
                    "floor": max(1, int(header["history_floor_version"])),
                    # 页数只服务展示/预算判断；打开库时数一次，之后随写更新。
                    "pages": len(self._store.chain_page_ids(root)),
                }
            )
            if version <= floor:
                # 水位版本自身仍然可见；它下面的 previous_root 指向已回收页。
                break
            root = int(header.get("previous_root", 0) or 0)
        return entries

    def _window_entries(self) -> list[dict]:
        """保留窗口的版本摘要；空时按当前链重建一次。"""
        if not self._window:
            self._window = self._rebuild_window()
        return self._window

    def _chain_header(self, root: int) -> Optional[dict]:
        """读一版目录链头；旧格式文件回退到解析整份负载。"""
        if not root:
            return None
        header = self._store.read_chain_header(root)
        if header is not None:
            return header
        data = self._load_payload(root)
        if data is None:
            return None
        return {
            "catalog_version": int(data.get("catalog_version", 1)),
            "previous_root": int(data.get("previous_root", 0) or 0),
            "history_floor_version": max(1, int(data.get("history_floor_version", 1))),
            "created_at": str(data.get("created_at", "")),
        }

    def _cache_payload(self, root: int, data: dict, size: int) -> None:
        """把一份解析结果放进有界 LRU；超预算时淘汰最久未用的版本。"""
        if self._payload_cache_bytes <= 0:
            return
        if size > self._payload_cache_bytes:
            # 单个版本就超过整个预算时不缓存，避免一次读入把窗口全冲掉。
            return
        old = self._payload_cache.pop(root, None)
        if old is not None:
            self._payload_cache_total -= old[1]
        self._payload_cache[root] = (data, size)
        self._payload_cache_total += size
        while (
            self._payload_cache_total > self._payload_cache_bytes
            and len(self._payload_cache) > 1
        ):
            _, (_, evicted) = self._payload_cache.popitem(last=False)
            self._payload_cache_total -= evicted

    def _load_payload(self, root: int, *, cache: bool = True) -> Optional[dict]:
        """读一版目录的解析结果；命中缓存时不再读页、不再解压。

        ``cache=False`` 供只做一次投影的路径使用：投影自己会被缓存，再把
        整份大负载塞进另一个缓存只会把彼此冲掉。
        """
        if not root:
            return None
        cached = self._payload_cache.get(root)
        if cached is not None:
            self._payload_cache.move_to_end(root)
            return cached[0]
        try:
            raw = self._store.load_at_root(root)
        except CatalogError:
            return None
        if not raw:
            return None
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None
        if not isinstance(data, dict):
            return None
        if cache:
            self._cache_payload(root, data, len(raw))
        return data

    def _drop_cached(self, root: int) -> None:
        """丢掉某个根页的解析缓存；整窗快照只能整体作废。"""
        entry = self._payload_cache.pop(root, None)
        if entry is not None:
            self._payload_cache_total -= entry[1]

    def storage_report(self) -> dict[str, int]:
        """目录自身占的页账：当前链、版本窗口里每条历史链（页号去重）。

        ``SHOW STORAGE`` 用它补上“文件为什么不缩”的另一半：表数据都回收干净、
        空闲页也够，页也可能仍被目录版本历史占着。窗口为空时按当前链重建一次
        （只读链头，不解压负载）。只统计页数，字节数由调用方按页大小换算。
        """
        store = self._store
        current = store.current_root()
        if current == INVALID_PAGE_ID or current == 0:
            return {
                "catalog_pages": 0,
                "catalog_versions": 0,
                "catalog_history_pages": 0,
                "catalog_history_limit": int(self._history_limit),
                "catalog_history_floor_version": int(self._history_floor_version),
                "catalog_history_budget_pages": int(self._history_page_budget),
            }
        entries = self._window_entries()
        pages = len(store.chain_page_ids(current))
        total = 0
        seen: set[int] = set()
        for entry in entries:
            root = int(entry.get("root", 0) or 0)
            if root in seen or root == 0:
                continue
            seen.add(root)
            total += len(store.chain_page_ids(root))
        if current not in seen:
            # 窗口还没包含刚写出的根（例如裁剪后重建的空窗口）。
            total += pages
        return {
            "catalog_pages": pages,
            "catalog_versions": len(entries),
            "catalog_history_pages": total,
            # 下面三项让“窗口为什么停在这”变成可读数：生效上限、水位、预算。
            "catalog_history_limit": int(self._history_limit),
            "catalog_history_floor_version": int(self._history_floor_version),
            "catalog_history_budget_pages": int(self._history_page_budget),
        }

    @property
    def history_floor_version(self) -> int:
        """还能按版本读的最老一版（水位）；更老的已被裁剪。"""
        return int(self._history_floor_version)

    @property
    def history_limit(self) -> int:
        """当前生效的版本数上限（页预算可能把它压得比配置值小）。"""
        return int(self._history_limit)

    def invalidate_payload_cache(self) -> None:
        """清空解析缓存；目录页被搬迁或从磁盘重读后必须调用。"""
        self._payload_cache.clear()
        self._payload_cache_total = 0
        self._history_snapshot = None

    def _shrink_limit_to_page_budget(self) -> None:
        """按窗口里记录的每版页数把 ``history_limit`` 收紧到字节预算内。

        只在写新版本之前调用：裁剪水位由 ``history_limit`` 推出来并写进链头，
        所以这里必须先把 limit 定下来，后面的 ``_prune_history`` 走的就是
        “运行时调小 limit”这条已经验证过的路径（循环弹出并回收旧链）。

        保留几版按保留窗口的**平均页数**换算：``预算 // 平均页数``，下限
        始终是一版。用平均值而不是“超了就减一”，是为了让窗口能自己长回去
        ——目录变薄后单版页数下降，换算出的上限变大，后续 DDL 自然把窗口
        重新填满；逐版累减一旦收到一版就再也长不回来。
        """
        if self._history_page_budget <= 0:
            return
        if not self._window:
            # 只写不读的库（批量建表）不会有人来填窗口；页预算要靠窗口里
            # 记录的每版页数，所以这里按当前链重建一次。之后每次写版本都会
            # 续上，稳态不再走这条路径。
            self._window = self._rebuild_window()
        if not self._window:
            return
        retained = self._window[: self._history_limit_base]
        total = sum(int(entry.get("pages", 0) or 0) for entry in retained)
        count = len(retained)
        if count == 0:
            return
        # 按保留窗口的平均页数换算“预算能养几版”。用平均值而不是逐版累减，
        # 表变少（目录变薄）时窗口能自己长回去，不会一次收紧就永远卡在 1 版。
        average = max(1, -(-total // count))
        limit = max(1, self._history_page_budget // average)
        self._history_limit = min(self._history_limit_base, limit)

    def _prune_history(self, txn: Transaction) -> None:
        """回收裁剪水位以下的历史目录页。

        版本链只允许从当前版本沿 ``previous_root`` 向后回溯。裁剪时保留
        最老一版（``_history_floor_version``）的页，把更老的版本根页及其整条
        链登记到 ``txn.freed_pages``；最老保留版本的 payload 里仍写着指向已
        回收页的 ``previous_root``，但 ``history()`` 读到水位即停，不会跟过去。

        稳态下 ``_window`` 已经按版本排好：窗口满时把水位版本的
        ``previous_root``（刚跌出水位的下一版）整链回收；运行时调小
        ``history_limit`` 则循环弹出多余项。回收前校验候选链头的版本号，
        页号被复用到更新的目录链上时宁可停手，也不能把活链登记成空闲页。
        """
        if not self._window:
            self._window = self._rebuild_window()
        stale_pages: list[int] = []
        seen: set[int] = set()
        # 正常情况下窗口最多 limit 项，新版本入窗后弹一项。运行时调小
        # history_limit 时窗口可能更长，循环弹到新窗口大小。
        while len(self._window) > self._history_limit:
            old_root = int(self._window.pop()["root"])
            if old_root in seen:
                continue
            seen.add(old_root)
            stale_pages.extend(self._store.chain_page_ids(old_root))
        if not self._window or len(self._window) < self._history_limit:
            self._apply_pruned(txn, stale_pages)
            return
        floor = max(1, int(self._history_floor_version))
        # 窗口已满：水位版本的 previous_root 指向的那一版从此不可见。
        root = int(self._window[-1].get("previous_root", 0) or 0)
        while root and root not in seen:
            header = self._chain_header(root)
            if header is None or int(header["catalog_version"]) >= floor:
                # 页面已被回收/复用到更新的目录链上：后面不再有可回收的旧版本。
                break
            seen.add(root)
            stale_pages.extend(self._store.chain_page_ids(root))
            root = int(header.get("previous_root", 0) or 0)
        self._apply_pruned(txn, stale_pages)

    def _apply_pruned(self, txn: Transaction, stale_pages: list[int]) -> None:
        if not stale_pages:
            return
        txn.freed_pages.update(stale_pages)
        self._history_snapshot = None
        # 被回收的根页会被别的结构复用；留着旧解析结果只会白占内存，
        # 万一页号被新目录链占用还会读到过期内容。
        for pid in stale_pages:
            self._drop_cached(pid)

    # ------------------------------------------------------------------
    # 版本历史
    # ------------------------------------------------------------------

    @_locked
    def history(self, limit: int = 1000) -> list[dict]:
        """沿 ``previous_root`` 回溯 schema 版本链，返回当前在前的快照元数据。

        版本摘要来自内存窗口，定位版本不读页。整窗投影一次性缓存：LRU 在
        “每版都看一遍”的整窗遍历下必然互相淘汰，这里只缓存能整体装下的
        窗口，装不下就干脆不缓存。
        """
        entries = self._window_entries()
        if not entries or limit <= 0:
            return []
        snapshot = self._history_snapshot
        if snapshot is None or snapshot["roots"] != [e["root"] for e in entries]:
            snapshot = self._build_history_snapshot(entries, limit=limit)
        result: list[dict] = []
        for row in snapshot["rows"]:
            if len(result) >= limit:
                break
            result.append(dict(row))
        return result

    def _build_history_snapshot(self, entries: list[dict], *, limit: int) -> dict:
        rows: list[dict] = []
        used: list[dict] = []
        total = 0
        floor_version: Optional[int] = None
        for entry in entries:
            if len(rows) >= limit:
                break
            if floor_version is None:
                floor_version = int(entry["floor"])
            version = int(entry["version"])
            if version < floor_version:
                break
            root = int(entry["root"])
            data = self._load_payload(root, cache=False)
            if data is None:
                break
            # 投影与体积估算在同一遍里做：以前先建完整投影再交给
            # ``_projection_size`` 走第二遍，一千张表 × 一百版时那第二遍
            # 占到整窗构建的四分之一以上。
            tables_projection: list[dict] = []
            views_projection: list[dict] = []
            size = 64
            for table in data.get("tables", []):
                name = table.get("name", "")
                columns = [
                    column.get("name", "") for column in table.get("columns", [])
                ]
                indexes = sorted(table.get("indexes", {}))
                tables_projection.append(
                    {"name": name, "columns": columns, "indexes": indexes}
                )
                size += 448 + len(name) + 48 * len(columns)
                for index_name in indexes:
                    size += 32 + len(index_name)
            for view in data.get("views", []):
                name = view.get("name", "")
                columns = list(view.get("columns", []))
                dependencies = sorted(view.get("dependencies", []))
                views_projection.append(
                    {"name": name, "columns": columns, "dependencies": dependencies}
                )
                size += 320 + len(name) + 48 * len(columns)
                for dependency in dependencies:
                    size += 32 + len(dependency)
            projection = {
                "catalog_version": int(data.get("catalog_version", 1)),
                "created_at": str(data.get("created_at", "")),
                "root_page": root,
                "pages": int(entry.get("pages", 0) or 0),
                "tables": tables_projection,
                "views": views_projection,
            }
            total += size
            rows.append(projection)
            used.append(entry)
            if version == floor_version:
                break
        snapshot = {
            "roots": [e["root"] for e in used],
            "rows": rows,
            "bytes": total,
        }
        # 装不下就整体放弃：半份缓存每次整窗遍历都会缺页，反而更慢。
        # 只取了前 limit 版的局部结果同样不进缓存，下次遍历还要补齐。
        if (
            self._history_cache_bytes <= 0
            or total > self._history_cache_bytes
            or len(rows) < len(entries)
        ):
            self._history_snapshot = None
        else:
            self._history_snapshot = snapshot
        return snapshot

    def _update_history_snapshot_head(
        self, root: int, pages: Optional[int] = None
    ) -> None:
        """非 schema 保存换了当前版本根页：投影内容不变，只更新页号与页数。"""
        snapshot = self._history_snapshot
        if not snapshot or not snapshot["roots"]:
            return
        snapshot["roots"][0] = root
        snapshot["rows"][0]["root_page"] = root
        if pages is not None:
            snapshot["rows"][0]["pages"] = pages

    def _view_record(self, vdata: dict) -> dict:
        return {
            "name": vdata.get("name", ""),
            "tokens": [(kind, value) for kind, value in vdata.get("tokens", [])],
            "columns": list(vdata.get("columns", [])),
            "dependencies": sorted(vdata.get("dependencies", [])),
        }

    @_locked
    def view_at(self, catalog_version: int, name: str) -> Optional[dict]:
        """读某个历史 catalog 版本里的视图定义；不存在返回 None。"""
        data = self._root_data(catalog_version)
        if data is None:
            return None
        key = name.lower()
        for vdata in data.get("views", []):
            if vdata.get("name", "").lower() == key:
                return self._view_record(vdata)
        return None

    @_locked
    def views_at(self, catalog_version: int) -> list[dict]:
        """读某个历史 catalog 版本里的全部视图定义；版本不存在返回空列表。"""
        data = self._root_data(catalog_version)
        if data is None:
            return []
        return [self._view_record(vdata) for vdata in data.get("views", [])]

    @_locked
    def version_at_or_before(self, timestamp: str) -> Optional[int]:
        """返回 ``timestamp`` 当时或之前最近的 catalog 版本号。

        时间只用于**目录**定位，不代表数据页可回到该时刻；数据时间旅行还需要
        版本保留水位和按提交时间过滤的可见性。

        只读内存窗口里的版本摘要：按时间找版本不需要表/列清单，也不必读页
        或解压任何一份 JSON。
        """
        for entry in self._window_entries():
            created = str(entry["created_at"])
            if created and created <= timestamp:
                return int(entry["version"])
        return None

    @_locked
    def version_exists(self, catalog_version: int) -> bool:
        return self._find_root_for_version(catalog_version) is not None

    def _find_root_for_version(self, catalog_version: int) -> Optional[int]:
        """在保留窗口里找某个版本的根页；命中后才值得读整份负载。"""
        for entry in self._window_entries():
            if int(entry["version"]) == catalog_version:
                return int(entry["root"])
        return None

    def _root_data(self, catalog_version: int) -> Optional[dict]:
        """读某个历史版本的目录 JSON；版本不在链上返回 None。"""
        root = self._find_root_for_version(catalog_version)
        if root is None:
            return None
        return self._load_payload(root)

    @_locked
    def table_at(self, catalog_version: int, name: str) -> Optional[TableDef]:
        """读某个历史 catalog 版本里的表定义；不存在返回 None。"""
        data = self._root_data(catalog_version)
        if data is None:
            return None
        for tdata in data.get("tables", []):
            table = TableDef.from_json(tdata)
            if table.name == name.lower():
                return table
        return None

    @_locked
    def tables_at(self, catalog_version: int) -> list[TableDef]:
        """读某个历史 catalog 版本里的全部表定义；版本不存在返回空列表。"""
        data = self._root_data(catalog_version)
        if data is None:
            return []
        return [TableDef.from_json(tdata) for tdata in data.get("tables", [])]

    # ------------------------------------------------------------------
    # 查询
    # ------------------------------------------------------------------

    @_locked
    def get_table(self, name: str) -> TableDef:
        table = self.tables.get(name.lower())
        if table is None:
            raise TableNotFoundError(
                f"表 {name!r} 不存在",
                hint="可用表：" + (", ".join(sorted(self.tables)) or "（空）"),
            )
        return table

    @_locked
    def has_table(self, name: str) -> bool:
        return name.lower() in self.tables

    @_locked
    def list_tables(self) -> list[TableDef]:
        return [self.tables[k] for k in sorted(self.tables)]

    @_locked
    def table_names(self) -> list[str]:
        return sorted(self.tables)

    @_locked
    def view_names(self) -> list[str]:
        return sorted(self.views)

    @_locked
    def has_view(self, name: str) -> bool:
        return name.lower() in self.views

    @_locked
    def get_view(self, name: str) -> list[tuple[str, str]]:
        key = name.lower()
        tokens = self.views.get(key)
        if tokens is None:
            raise TableNotFoundError(
                f"视图 {name!r} 不存在",
                hint="可用视图：" + (", ".join(self.view_names()) or "（空）"),
            )
        return tokens

    @_locked
    def get_view_columns(self, name: str) -> list[str]:
        return list(self.view_columns.get(name.lower(), []))

    # ------------------------------------------------------------------
    # DDL
    # ------------------------------------------------------------------

    @_locked
    def create_table(
        self,
        txn: Transaction,
        name: str,
        columns: list[Column],
        indexes: Optional[list[IndexDef]] = None,
        checks: Optional[dict[str, CheckDef]] = None,
        foreign_keys: Optional[dict[str, ForeignKeyDef]] = None,
    ) -> TableDef:
        key = name.lower()
        if key in self.tables or key in self.views:
            raise TableAlreadyExistsError(
                f"表 {name!r} 已存在",
                hint="使用 DROP TABLE 后再建，或换一个名字",
            )
        table = TableDef(name=key, columns=columns)
        for idx in indexes or []:
            if idx.name in table.indexes:
                raise IndexAlreadyExistsError(
                    f"索引/约束名重复：{idx.name}",
                    hint="同一张表内索引名必须唯一",
                )
            idx.table = key
            table.indexes[idx.name] = idx
        table.checks = dict(checks or {})
        table.foreign_keys = dict(foreign_keys or {})
        validate_table_def(table)
        self.tables[key] = table
        txn.undo_log.append(lambda: self.tables.pop(key, None))
        self.persist(txn)
        return table

    @_locked
    def create_view(
        self,
        txn: Transaction,
        name: str,
        tokens: list[tuple[str, str]],
        columns: Optional[list[str]] = None,
        dependencies: Optional[set[str]] = None,
        column_dependencies: Optional[set[tuple[str, str]]] = None,
    ) -> None:
        key = name.lower()
        if key in self.tables or key in self.views:
            raise TableAlreadyExistsError(
                f"对象 {name!r} 已存在",
                hint="表名和视图名共享同一个命名空间",
            )
        self.views[key] = list(tokens)
        self.view_columns[key] = list(columns or [])
        self.view_dependencies[key] = set(dependencies or ())
        self.view_column_dependencies[key] = set(column_dependencies or ())

        def undo() -> None:
            self.views.pop(key, None)
            self.view_columns.pop(key, None)
            self.view_dependencies.pop(key, None)
            self.view_column_dependencies.pop(key, None)

        txn.undo_log.append(undo)
        self.persist(txn)

    @_locked
    def replace_view(
        self,
        txn: Transaction,
        name: str,
        tokens: list[tuple[str, str]],
        columns: Optional[list[str]] = None,
        dependencies: Optional[set[str]] = None,
        column_dependencies: Optional[set[tuple[str, str]]] = None,
    ) -> None:
        key = name.lower()
        if key not in self.views:
            raise TableNotFoundError(f"视图 {name!r} 不存在")
        old = self.views[key]
        old_columns = self.view_columns.get(key, [])
        old_dependencies = self.view_dependencies.get(key, set())
        old_column_dependencies = self.view_column_dependencies.get(key, set())
        self.views[key] = list(tokens)
        self.view_columns[key] = list(columns or [])
        self.view_dependencies[key] = set(dependencies or ())
        self.view_column_dependencies[key] = set(column_dependencies or ())

        def undo() -> None:
            self.views[key] = old
            self.view_columns[key] = old_columns
            self.view_dependencies[key] = old_dependencies
            self.view_column_dependencies[key] = old_column_dependencies

        txn.undo_log.append(undo)
        self.persist(txn)

    @_locked
    def update_view_dependencies(
        self,
        txn: Transaction,
        updates: dict[str, set[str]],
        column_updates: Optional[dict[str, set[tuple[str, str]]]] = None,
    ) -> None:
        """刷新多个视图的依赖快照，并登记事务 undo。"""
        column_updates = column_updates or {}
        old = {
            key: set(self.view_dependencies.get(key, set()))
            for key in updates
        }
        old_columns = {
            key: set(self.view_column_dependencies.get(key, set()))
            for key in column_updates
        }
        for key, deps in updates.items():
            self.view_dependencies[key] = set(deps)
        for key, deps in column_updates.items():
            self.view_column_dependencies[key] = set(deps)

        def undo() -> None:
            for key, deps in old.items():
                self.view_dependencies[key] = deps
            for key, deps in old_columns.items():
                self.view_column_dependencies[key] = deps

        txn.undo_log.append(undo)
        self.persist(txn)

    @_locked
    def drop_view(
        self, txn: Transaction, name: str, cascade: bool = False
    ) -> None:
        key = name.lower()
        if key not in self.views:
            raise TableNotFoundError(f"视图 {name!r} 不存在")
        dependents = self._view_dependents(key)
        if dependents:
            if not cascade:
                raise BinderError(
                    f"视图 {name!r} 被其他视图依赖：{', '.join(dependents)}",
                    hint="使用 DROP VIEW ... CASCADE，或先删除依赖视图",
                )
            for dependent in dependents:
                if dependent in self.views:
                    self.drop_view(txn, dependent, cascade=True)
        tokens = self.views.pop(key)
        columns = self.view_columns.pop(key, [])
        dependencies = self.view_dependencies.pop(key, set())
        column_dependencies = self.view_column_dependencies.pop(key, set())

        def undo() -> None:
            self.views[key] = tokens
            self.view_columns[key] = columns
            self.view_dependencies[key] = dependencies
            self.view_column_dependencies[key] = column_dependencies

        txn.undo_log.append(undo)
        self.persist(txn)

    @_locked
    def _view_dependents(self, key: str) -> list[str]:
        return sorted(
            name
            for name, deps in self.view_dependencies.items()
            if key in deps
        )

    @_locked
    def _view_column_dependents(self, table: str, column: str) -> list[str]:
        return sorted(
            name
            for name, deps in self.view_column_dependencies.items()
            if (table, column) in deps
        )

    @_locked
    def drop_table(
        self, txn: Transaction, name: str, cascade: bool = False
    ) -> tuple[int, int]:
        """删除表；返回 (级联删除的视图数, 级联删除的外键数)。"""
        key = name.lower()
        if key not in self.tables:
            raise TableNotFoundError(f"表 {name!r} 不存在")
        dependents = self._view_dependents(key)
        if dependents:
            if not cascade:
                raise BinderError(
                    f"表 {name!r} 被视图依赖：{', '.join(dependents)}",
                    hint="使用 DROP TABLE ... CASCADE，或先 DROP VIEW 依赖它的视图",
                )
            for dependent in dependents:
                if dependent in self.views:
                    self.drop_view(txn, dependent, cascade=True)
        fk_dependents = [
            (other, fk.name)
            for other in self.tables.values()
            if other.name != key
            for fk in other.foreign_keys.values()
            if fk.ref_table == key
        ]
        if fk_dependents:
            if not cascade:
                names = ", ".join(
                    f"{other.name}.{fk_name}"
                    for other, fk_name in fk_dependents
                )
                raise BinderError(
                    f"表 {name!r} 被外键引用：{names}",
                    hint="使用 DROP TABLE ... CASCADE，或先删除引用它的外键",
                )
            old_fk_maps: dict[str, dict] = {}
            for other, _fk_name in fk_dependents:
                if other.name in old_fk_maps:
                    continue
                old_fk_maps[other.name] = dict(other.foreign_keys)
                other.foreign_keys = {
                    n: fk
                    for n, fk in other.foreign_keys.items()
                    if fk.ref_table != key
                }

            def undo_fks() -> None:
                for tname, fks in old_fk_maps.items():
                    if tname in self.tables:
                        self.tables[tname].foreign_keys = fks

            txn.undo_log.append(undo_fks)
        table = self.tables.pop(key)

        def undo() -> None:
            self.tables[key] = table

        txn.undo_log.append(undo)
        self.persist(txn)
        return len(dependents), len(fk_dependents)

    @_locked
    def rename_table(self, txn: Transaction, old_name: str, new_name: str) -> TableDef:
        old_key = old_name.lower()
        new_key = new_name.lower()
        if old_key not in self.tables:
            raise TableNotFoundError(f"表 {old_name!r} 不存在")
        dependents = self._view_dependents(old_key)
        if dependents:
            raise BinderError(
                f"表 {old_name!r} 被视图依赖：{', '.join(dependents)}",
                hint="先 DROP VIEW 依赖它的视图，再重命名表",
            )
        if new_key in self.tables:
            raise TableAlreadyExistsError(
                f"表 {new_name!r} 已存在",
                hint="换一个表名，或先 DROP TABLE 旧表",
            )
        table = self.tables[old_key]
        old_checks = dict(table.checks)
        self.tables.pop(old_key)
        table.name = new_key
        table.checks = _rewrite_check_tokens(
            old_checks, old_key, new_key, qualifier_only=True
        )
        for index in table.indexes.values():
            index.table = new_key
        old_fk_refs: dict[str, dict[str, ForeignKeyDef]] = {}
        holders = [table] + [
            t for t in self.tables.values() if t is not table
        ]
        for holder in holders:
            targets = {
                name: fk
                for name, fk in holder.foreign_keys.items()
                if fk.ref_table == old_key
            }
            if not targets:
                continue
            old_fk_refs[old_key if holder is table else holder.name] = dict(
                holder.foreign_keys
            )
            for name, fk in targets.items():
                holder.foreign_keys[name] = replace(fk, ref_table=new_key)
        self.tables[new_key] = table

        def undo() -> None:
            self.tables.pop(new_key, None)
            table.name = old_key
            table.checks = old_checks
            for index in table.indexes.values():
                index.table = old_key
            for holder_name, fks in old_fk_refs.items():
                holder = table if holder_name == old_key else self.tables.get(holder_name)
                if holder is not None:
                    holder.foreign_keys = fks
            self.tables[old_key] = table

        txn.undo_log.append(undo)
        validate_table_def(table)
        self.persist(txn)
        return table

    @_locked
    def rename_column(
        self, txn: Transaction, table_name: str, old_name: str, new_name: str
    ) -> TableDef:
        table = self.get_table(table_name)
        old_key = old_name.lower()
        new_key = new_name.lower()
        if not table.has_column(old_key):
            raise ColumnNotFoundError(
                f"表 {table.name} 没有列 {old_name!r}",
                hint=f"可用列：{', '.join(table.column_names)}",
            )
        if table.has_column(new_key):
            raise BinderError(
                f"列 {new_name!r} 已存在",
                hint="换一个列名",
            )
        view_dependents = self._view_column_dependents(table.name, old_key)
        if view_dependents:
            raise BinderError(
                f"列 {old_name!r} 被视图依赖：{', '.join(view_dependents)}",
                hint="先 DROP VIEW 依赖它的视图，再重命名列",
            )
        index = table.column_index(old_key)
        old_column = table.columns[index]
        old_checks = dict(table.checks)
        old_index_columns = {
            idx.name: idx.columns for idx in table.indexes.values()
        }
        table.columns[index] = replace(table.columns[index], name=new_key)
        table.checks = _rewrite_check_tokens(
            old_checks, old_key, new_key, qualifier_only=False
        )
        for idx in table.indexes.values():
            idx.columns = tuple(
                new_key if cname == old_key else cname for cname in idx.columns
            )
        old_fk_maps: dict[str, dict[str, ForeignKeyDef]] = {}
        holders = [table] + [
            t for t in self.tables.values() if t is not table
        ]
        for holder in holders:
            fks = dict(holder.foreign_keys)
            changed = False
            for name, fk in list(fks.items()):
                columns = tuple(
                    new_key if cname == old_key else cname
                    for cname in fk.columns
                ) if holder is table else fk.columns
                ref_columns = tuple(
                    new_key if cname == old_key else cname
                    for cname in fk.ref_columns
                ) if fk.ref_table == table.name else fk.ref_columns
                on_delete_columns = tuple(
                    new_key if cname == old_key else cname
                    for cname in fk.on_delete_columns
                ) if holder is table else fk.on_delete_columns
                on_update_columns = tuple(
                    new_key if cname == old_key else cname
                    for cname in fk.on_update_columns
                ) if holder is table else fk.on_update_columns
                if (
                    columns,
                    ref_columns,
                    on_delete_columns,
                    on_update_columns,
                ) != (
                    fk.columns,
                    fk.ref_columns,
                    fk.on_delete_columns,
                    fk.on_update_columns,
                ):
                    fks[name] = replace(
                        fk,
                        columns=columns,
                        ref_columns=ref_columns,
                        on_delete_columns=on_delete_columns,
                        on_update_columns=on_update_columns,
                    )
                    changed = True
            if changed:
                old_fk_maps[holder.name] = dict(holder.foreign_keys)
                holder.foreign_keys = fks

        def undo() -> None:
            table.columns[index] = old_column
            table.checks = old_checks
            for idx in table.indexes.values():
                idx.columns = old_index_columns.get(idx.name, idx.columns)
            for holder_name, fks in old_fk_maps.items():
                holder = self.tables.get(holder_name)
                if holder is not None:
                    holder.foreign_keys = fks

        txn.undo_log.append(undo)
        validate_table_def(table)
        self.persist(txn)
        return table

    @_locked
    def create_index(
        self,
        txn: Transaction,
        table_name: str,
        index: IndexDef,
    ) -> IndexDef:
        table = self.get_table(table_name)
        if index.name in table.indexes:
            raise IndexAlreadyExistsError(f"索引 {index.name!r} 已存在")
        for cname in index.columns:
            table.column(cname)  # 借它的报错检查列是否存在
        index.table = table.name
        index.root_page = INVALID_PAGE_ID
        table.indexes[index.name] = index

        def undo() -> None:
            table.indexes.pop(index.name, None)

        txn.undo_log.append(undo)
        self.persist(txn)
        return index

    @_locked
    def drop_index(self, txn: Transaction, index_name: str) -> str:
        for table in self.tables.values():
            if index_name in table.indexes:
                index = table.indexes.pop(index_name)

                def undo() -> None:
                    table.indexes[index_name] = index

                txn.undo_log.append(undo)
                self.persist(txn)
                return table.name
        raise IndexNotFoundError(f"索引 {index_name!r} 不存在")


__all__ = ["Catalog", "CATALOG_VERSION"]
