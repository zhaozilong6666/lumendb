"""目录根页可达性：崩溃后挑一版"真的能用"的目录。"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from lumendb.catalog.recoverable import (
    choose_recoverable_root,
    root_problems,
)
from lumendb.integrity import check_open_database
from lumendb.storage.page import INVALID_PAGE_ID, PageType


class _StubPool:
    """只回答"某页的页型是什么"；其它一律当作读不出来。"""

    def __init__(self, types: dict[int, int]):
        self.types = types
        self.unpinned: list[int] = []

    def fetch_page(self, page_id: int):
        page_type = self.types.get(page_id)
        if page_type is None:
            raise RuntimeError(f"页 {page_id} 读不出来")
        return SimpleNamespace(page_type=page_type)

    def unpin(self, page_id: int) -> None:
        self.unpinned.append(page_id)


def _catalog(payloads: dict[int, dict], root: int, pool: _StubPool):
    store = SimpleNamespace(current_root=lambda: root, _bp=pool)
    return SimpleNamespace(
        _store=store,
        _load_payload=lambda value, cache=True: payloads.get(value),
    )


def _table(root_page: int, last_page: int, index_root: int | None = None) -> dict:
    indexes = {}
    if index_root is not None:
        indexes["t_pkey"] = {"name": "t_pkey", "root_page": index_root}
    return {
        "name": "t",
        "root_page": root_page,
        "last_page": last_page,
        "indexes": indexes,
    }


def test_empty_table_and_unbuilt_index_are_legal():
    pool = _StubPool({})
    payload = {"tables": [_table(0, 0, INVALID_PAGE_ID)]}
    assert root_problems(pool, payload) == []


def test_table_root_that_is_free_is_reported():
    pool = _StubPool({2: int(PageType.FREE)})
    payload = {"tables": [_table(2, 2, 0)]}
    problems = root_problems(pool, payload)
    assert any("表 t 的 root_page=2" in item for item in problems)
    # FREE 不是堆页：root_page 与 last_page 各报一条
    assert len(problems) == 2


def test_index_root_must_be_btree():
    pool = _StubPool({2: int(PageType.HEAP), 3: int(PageType.HEAP)})
    payload = {"tables": [_table(2, 2, 3)]}
    problems = root_problems(pool, payload)
    assert problems and "索引 t.t_pkey 的根页 3" in problems[0]


def test_indexes_can_be_a_dict_keyed_by_name():
    pool = _StubPool({2: int(PageType.HEAP), 3: int(PageType.FREE)})
    table = _table(2, 2)
    table["indexes"] = {"t_pkey": {"root_page": 3}}
    problems = root_problems(pool, {"tables": [table]})
    assert problems and "t_pkey" in problems[0]


def test_falls_back_to_previous_version():
    pool = _StubPool(
        {2: int(PageType.FREE), 9: int(PageType.HEAP), 10: int(PageType.BTREE_LEAF)}
    )
    payloads = {
        5: {"tables": [_table(2, 2, 3)], "previous_root": 1},
        1: {"tables": [_table(9, 9, 10)], "previous_root": 0},
    }
    catalog = _catalog(payloads, 5, pool)
    root, fallbacks, problems = choose_recoverable_root(catalog)
    assert (root, fallbacks) == (1, 1)
    assert problems  # 最新一版的问题要如实带回来，便于日志说明为什么退


def test_no_fallback_when_nothing_is_usable():
    pool = _StubPool({2: int(PageType.FREE)})
    payloads = {5: {"tables": [_table(2, 2, 0)], "previous_root": 0}}
    catalog = _catalog(payloads, 5, pool)
    root, fallbacks, problems = choose_recoverable_root(catalog)
    assert (root, fallbacks) == (5, 0)
    assert problems


def test_cycle_in_previous_root_is_bounded():
    pool = _StubPool({2: int(PageType.FREE)})
    payloads = {
        5: {"tables": [_table(2, 2, 0)], "previous_root": 7},
        7: {"tables": [_table(2, 2, 0)], "previous_root": 5},
    }
    catalog = _catalog(payloads, 5, pool)
    root, fallbacks, problems = choose_recoverable_root(catalog)
    assert (root, fallbacks) == (5, 0)
    assert problems


def test_empty_database_has_no_root_to_check():
    catalog = _catalog({}, 0, _StubPool({}))
    assert choose_recoverable_root(catalog) == (0, 0, [])


def test_unbuilt_pk_index_does_not_break_fsck(tmp_path):
    """建表后一条都没插的空索引根页是 0；fsck 不能把 page 0 当 B+ 树页解析。"""
    from lumendb.engine.database import Database

    db = Database(tmp_path)
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        report = check_open_database(db)
        assert report.ok, [f.detail for f in report.findings]
        assert db.execute_one("SELECT count(*) FROM t").rows == [(0,)]
        # 真插一行后根页才分配；这条路径不能被"空根"短路掉
        db.execute_one("INSERT INTO t VALUES (1, 2)")
        assert db.execute_one("SELECT id FROM t WHERE id = 1").rows == [(1,)]
    finally:
        db.close()
