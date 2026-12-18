"""堆表与 MVCC 的集成测试。

这些用例断言的不是"能插能查"，而是几条对用户可见的语义承诺：

* 快照隔离：事务开始时已存在的行，在整个事务期间看到的都是同一个版本；
* 更新不等于原地改：旧版本必须还能被更早的快照读到；
* 回滚之后，别人看不到你的修改，你自己也看不到；
* 跨页之后，扫描仍然连续且不重复。
"""

import threading

import pytest

from lumendb.catalog.schema import Column, IndexDef, TableDef
from lumendb.datatypes import DataType, TypeSpec
from lumendb.errors import RowTooLargeError, StorageError, TransactionAbortedError
from lumendb.storage.bufferpool import BufferPoolManager
from lumendb.storage.btree import BPlusTree, KeyCodec
from lumendb.storage.heap import HeapFile
from lumendb.storage.pager import DiskManager
from lumendb.storage.txn import TransactionManager
from lumendb.storage.wal import WAL


def make_table(name="users"):
    return TableDef(
        name=name,
        columns=[
            Column("id", TypeSpec(DataType.INT), nullable=False, primary_key=True),
            Column("name", TypeSpec(DataType.TEXT)),
            Column("age", TypeSpec(DataType.INT)),
        ],
    )


@pytest.fixture
def env(tmp_path):
    dm = DiskManager(tmp_path / "data.db")
    wal = WAL(tmp_path / "wal.log")
    bp = BufferPoolManager(dm, wal, pool_size=16)
    txns = TransactionManager(dm, wal)
    table = make_table()
    heap = HeapFile(bp, table, txns)
    yield heap, txns, bp, table
    bp.close()
    wal.close()
    dm.close()


class TestInsertAndScan:
    def test_single_insert(self, env):
        heap, txns, bp, table = env
        txn = txns.begin()
        rid = heap.insert(txn, [1, "Ada", 36])
        txns.commit(txn)

        reader = txns.begin()
        rows = list(heap.scan(reader))
        txns.commit(reader)
        assert len(rows) == 1
        assert rows[0][0] == rid
        assert rows[0][1] == [1, "Ada", 36]

    def test_multiple_rows_preserve_order(self, env):
        heap, txns, bp, table = env
        txn = txns.begin()
        for i in range(50):
            heap.insert(txn, [i, f"user{i}", 20 + i % 30])
        txns.commit(txn)

        reader = txns.begin()
        rows = list(heap.scan(reader))
        txns.commit(reader)
        assert len(rows) == 50
        assert [r[1][0] for r in rows] == list(range(50))

    def test_null_values_roundtrip(self, env):
        heap, txns, bp, table = env
        txn = txns.begin()
        heap.insert(txn, [1, None, None])
        txns.commit(txn)

        reader = txns.begin()
        rows = list(heap.scan(reader))
        txns.commit(reader)
        assert rows[0][1] == [1, None, None]

    def test_oversized_row_rejected(self, env):
        heap, txns, bp, table = env
        txn = txns.begin()
        with pytest.raises(RowTooLargeError):
            heap.insert(txn, [1, "x" * 5000, 30])
        txns.abort(txn)

    def test_insert_after_abort_is_invisible(self, env):
        heap, txns, bp, table = env
        txn = txns.begin()
        heap.insert(txn, [1, "ghost", 1])
        txns.abort(txn)

        reader = txns.begin()
        assert list(heap.scan(reader)) == []
        txns.commit(reader)

    def test_get_by_root_rid(self, env):
        heap, txns, bp, table = env
        txn = txns.begin()
        rid = heap.insert(txn, [7, "Grace", 45])
        txns.commit(txn)

        reader = txns.begin()
        assert heap.get(reader, rid) == [7, "Grace", 45]
        txns.commit(reader)


class TestCrossPage:
    def test_rows_span_multiple_pages(self, env):
        heap, txns, bp, table = env
        txn = txns.begin()
        # 每行约 100 字节，页容量约 4000，因此必然跨页
        for i in range(300):
            heap.insert(txn, [i, "n" * 60, i])
        txns.commit(txn)

        # 断言真的跨了页：链尾不同于链头，且缓冲池里有多页
        assert table.last_page != table.root_page
        assert bp.size >= 3
        reader = txns.begin()
        rows = list(heap.scan(reader))
        txns.commit(reader)
        assert len(rows) == 300
        ids = [r[1][0] for r in rows]
        assert ids == list(range(300))
        assert len(set(ids)) == 300

    def test_page_chain_is_consistent(self, env):
        heap, txns, bp, table = env
        txn = txns.begin()
        for i in range(200):
            heap.insert(txn, [i, "x" * 80, i])
        txns.commit(txn)

        # 正向走一遍链，再反向走一遍，页数应一致
        page_id = table.root_page
        forward = []
        while page_id != 0xFFFFFFFF:
            page = bp.fetch_page(page_id)
            forward.append(page_id)
            nxt = page.next_page
            bp.unpin(page_id)
            page_id = nxt

        page_id = table.last_page
        backward = []
        while page_id != 0xFFFFFFFF:
            page = bp.fetch_page(page_id)
            backward.append(page_id)
            prv = page.prev_page
            bp.unpin(page_id)
            page_id = prv

        assert forward == list(reversed(backward))


def test_scan_stays_page_consistent_under_concurrent_updates(env):
    """扫描一页时写者不能把 slot 目录改到一半：每页在 latch 内整体解码。"""
    heap, txns, bp, table = env
    setup = txns.begin()
    rids = [heap.insert(setup, [i, f"n{i}", 0]) for i in range(40)]
    txns.commit(setup)

    stop = threading.Event()
    errors: list[str] = []
    start = threading.Barrier(6)

    def writer(offset: int) -> None:
        start.wait(timeout=10)
        n = 0
        while not stop.is_set():
            for rid in rids[offset::4]:
                txn = txns.begin()
                heap.update(txn, rid, [rid[1], f"v{n}", n])
                txns.commit(txn)
                n += 1

    def reader() -> None:
        start.wait(timeout=10)
        while not stop.is_set():
            txn = txns.begin()
            rows = list(heap.scan(txn))
            txns.commit(txn)
            if len(rows) != 40:
                errors.append(f"scan 看到 {len(rows)} 行，期望 40")

    workers = [threading.Thread(target=writer, args=(i,)) for i in range(4)]
    workers += [threading.Thread(target=reader) for _ in range(2)]
    for worker in workers:
        worker.start()
    import time

    time.sleep(0.25)
    stop.set()
    for worker in workers:
        worker.join(10)
    assert errors == []


class TestUpdateAndSnapshot:
    def test_update_is_visible_to_new_snapshot(self, env):
        heap, txns, bp, table = env
        t = txns.begin()
        rid = heap.insert(t, [1, "Ada", 36])
        txns.commit(t)

        t2 = txns.begin()
        heap.update(t2, rid, [1, "Ada", 37])
        txns.commit(t2)

        reader = txns.begin()
        assert heap.get(reader, rid) == [1, "Ada", 37]
        txns.commit(reader)

    def test_update_retries_when_chosen_page_fills_before_insert(self, env, monkeypatch):
        """选页之后、真正写入之前，别的写者可能把页占满。

        并发模式放开全局锁后这条窗口变宽了；不能把竞争造成的空间变化
        当成页损坏直接抛错，必须重新选页。
        """
        heap, txns, bp, table = env
        t = txns.begin()
        rid = heap.insert(t, [1, "Ada", 36])
        txns.commit(t)

        original = heap._insert_raw
        calls = {"n": 0}

        def flaky_insert_raw(txn, page, payload):
            calls["n"] += 1
            if calls["n"] == 1:
                return None
            return original(txn, page, payload)

        monkeypatch.setattr(heap, "_insert_raw", flaky_insert_raw)

        writer = txns.begin()
        heap.update(writer, rid, [1, "Ada", 37])
        txns.commit(writer)

        assert calls["n"] == 2
        reader = txns.begin()
        rows = list(heap.scan(reader))
        assert len(rows) == 1
        assert rows[0][1] == [1, "Ada", 37]
        txns.commit(reader)

    def test_old_snapshot_still_sees_old_version(self, env):
        """快照隔离的核心承诺：别人改了，我的事务里还是旧值。"""
        heap, txns, bp, table = env
        t = txns.begin()
        rid = heap.insert(t, [1, "Ada", 36])
        txns.commit(t)

        reader = txns.begin()  # 先开快照
        writer = txns.begin()
        heap.update(writer, rid, [1, "Ada", 37])
        txns.commit(writer)

        assert heap.get(reader, rid) == [1, "Ada", 36]
        # 同一快照下多次读，结果必须稳定
        assert heap.get(reader, rid) == [1, "Ada", 36]
        txns.commit(reader)

    def test_uncommitted_update_invisible_to_others(self, env):
        heap, txns, bp, table = env
        t = txns.begin()
        rid = heap.insert(t, [1, "Ada", 36])
        txns.commit(t)

        writer = txns.begin()
        heap.update(writer, rid, [1, "Ada", 99])

        reader = txns.begin()
        assert heap.get(reader, rid) == [1, "Ada", 36]
        rows = list(heap.scan(reader))
        assert len(rows) == 1  # 不能因为两个版本就数出两行
        txns.commit(reader)

        txns.abort(writer)
        reader2 = txns.begin()
        assert heap.get(reader2, rid) == [1, "Ada", 36]
        txns.commit(reader2)

    def test_update_after_aborted_update_keeps_single_row(self, env):
        """abort 后 newest 指针仍指向中止版本，下一次 update 不能从它继续。"""
        heap, txns, bp, table = env
        t = txns.begin()
        rid = heap.insert(t, [1, "v0", 0])
        txns.commit(t)

        first = txns.begin()
        heap.update(first, rid, [1, "aborted", 1])
        txns.abort(first)

        second = txns.begin()
        heap.update(second, rid, [1, "v2", 2])
        txns.commit(second)

        reader = txns.begin()
        rows = list(heap.scan(reader))
        assert len(rows) == 1
        assert rows[0][1] == [1, "v2", 2]
        assert heap.get(reader, rid) == [1, "v2", 2]
        txns.commit(reader)

    def test_multiple_updates_chain(self, env):
        heap, txns, bp, table = env
        t = txns.begin()
        rid = heap.insert(t, [1, "v0", 0])
        txns.commit(t)

        for i in range(1, 6):
            w = txns.begin()
            heap.update(w, rid, [1, f"v{i}", i])
            txns.commit(w)

        reader = txns.begin()
        assert heap.get(reader, rid) == [1, "v5", 5]
        rows = list(heap.scan(reader))
        assert len(rows) == 1
        txns.commit(reader)

    def test_update_then_delete(self, env):
        heap, txns, bp, table = env
        t = txns.begin()
        rid = heap.insert(t, [1, "Ada", 36])
        txns.commit(t)

        w = txns.begin()
        heap.update(w, rid, [1, "Ada", 37])
        txns.commit(w)

        d = txns.begin()
        assert heap.delete(d, rid) == 1
        txns.commit(d)

        reader = txns.begin()
        assert heap.get(reader, rid) is None
        assert list(heap.scan(reader)) == []
        txns.commit(reader)


class TestDelete:
    def test_delete_hides_row(self, env):
        heap, txns, bp, table = env
        t = txns.begin()
        rid = heap.insert(t, [1, "Ada", 36])
        txns.commit(t)

        d = txns.begin()
        heap.delete(d, rid)
        txns.commit(d)

        reader = txns.begin()
        assert list(heap.scan(reader)) == []
        txns.commit(reader)

    def test_delete_invisible_to_earlier_snapshot(self, env):
        heap, txns, bp, table = env
        t = txns.begin()
        rid = heap.insert(t, [1, "Ada", 36])
        txns.commit(t)

        reader = txns.begin()  # 快照早于删除
        d = txns.begin()
        heap.delete(d, rid)
        txns.commit(d)

        assert heap.get(reader, rid) == [1, "Ada", 36]
        rows = list(heap.scan(reader))
        assert len(rows) == 1
        txns.commit(reader)

    def test_double_delete_returns_zero(self, env):
        heap, txns, bp, table = env
        t = txns.begin()
        rid = heap.insert(t, [1, "Ada", 36])
        txns.commit(t)

        d1 = txns.begin()
        assert heap.delete(d1, rid) == 1
        txns.commit(d1)

        d2 = txns.begin()
        assert heap.delete(d2, rid) == 0
        txns.commit(d2)

    def test_delete_unknown_rid(self, env):
        heap, txns, bp, table = env
        t = txns.begin()
        assert heap.delete(t, (999, 999)) == 0
        txns.abort(t)


class TestVacuum:
    def test_reclaims_dead_versions_and_keeps_rows(self, env):
        heap, txns, bp, table = env
        txn = txns.begin()
        rids = [heap.insert(txn, [i, f"u{i}", i]) for i in range(40)]
        txns.commit(txn)

        txn = txns.begin()
        for rid in rids[:10]:
            heap.update(txn, rid, [rid[1], f"u{rid[1]}", 99])
        for rid in rids[10:15]:
            heap.delete(txn, rid)
        txns.commit(txn)

        txn = txns.begin()
        kept, dead, pages = heap.vacuum(txn)
        assert kept == 35
        assert dead == 15  # 10 个旧版本 + 5 个被删行
        txns.commit(txn)

        txn = txns.begin()
        rows = list(heap.scan(txn))
        assert len(rows) == 35
        ages = sorted(values[2] for _, values in rows)
        assert ages.count(99) == 10
        # 每行现在都只有一条根元组：prev 为空、newest 指向自己
        for root_rid, values in rows[:5]:
            page, rec = heap._read_rid(root_rid)
            assert rec.header.is_root
            assert rec.header.prev_rid is None
            assert rec.header.newest_rid == root_rid
            assert rec.header.xmin != 0
            bp.unpin(page.page_id)
        txns.commit(txn)

        # 再跑一次应该是空操作：没有死版本可回收
        txn = txns.begin()
        assert heap.vacuum(txn)[1] == 0
        txns.commit(txn)

    def test_vacuum_leaves_empty_table_consistent(self, env):
        heap, txns, bp, table = env
        txn = txns.begin()
        rids = [heap.insert(txn, [i, f"u{i}", i]) for i in range(12)]
        for rid in rids:
            heap.delete(txn, rid)
        txns.commit(txn)

        txn = txns.begin()
        kept, dead, _ = heap.vacuum(txn)
        assert (kept, dead) == (0, 12)
        assert list(heap.scan(txn)) == []
        txns.commit(txn)

    def test_vacuum_rejects_concurrent_transaction(self, env):
        heap, txns, bp, table = env
        txn1 = txns.begin()
        heap.insert(txn1, [1, "a", 1])
        txn2 = txns.begin()
        with pytest.raises(StorageError):
            heap.vacuum(txn2)
        txns.abort(txn2)
        txns.commit(txn1)

    def test_vacuum_online_keeps_active_snapshot_and_root_rids(self, env):
        """保 RID 回收：活跃快照仍能沿版本链看到旧值，根 RID 不变。"""
        heap, txns, bp, table = env
        txn = txns.begin()
        r1 = heap.insert(txn, [1, "a", 10])
        r2 = heap.insert(txn, [2, "b", 20])
        txns.commit(txn)

        snap = txns.begin()
        assert sorted(v[0] for _, v in heap.scan(snap)) == [1, 2]

        txn = txns.begin()
        heap.update(txn, r1, [1, "a2", 11])
        heap.delete(txn, r2)
        txns.commit(txn)

        vac = txns.begin()
        kept, dead, pages = heap.vacuum_online(
            vac, txns.active_transactions()
        )
        txns.commit(vac)
        # 活跃快照仍需要两条旧版本，不能回收；根记录也全部保留。
        assert (kept, dead, pages) == (1, 0, 0)
        assert sorted(v for _, v in heap.scan(snap)) == [
            [1, "a", 10],
            [2, "b", 20],
        ]

        txn = txns.begin()
        assert heap.get(txn, r1) == [1, "a2", 11]
        assert heap.get(txn, r2) is None
        txns.commit(txn)
        txns.abort(snap)

    def test_vacuum_online_reclaims_middle_version_without_moving_rids(self, env):
        heap, txns, bp, table = env
        txn = txns.begin()
        rid = heap.insert(txn, [1, "a", 1])
        txns.commit(txn)
        for age in (2, 3):
            txn = txns.begin()
            heap.update(txn, rid, [1, "a", age])
            txns.commit(txn)

        vac = txns.begin()
        kept, dead, pages = heap.vacuum_online(vac)
        assert (kept, dead, pages) == (1, 1, 1)
        assert heap.get(vac, rid) == [1, "a", 3]
        page, rec = heap._read_rid(rid)
        try:
            assert rec.header.is_root
            assert rec.header.newest_rid is not None
        finally:
            bp.unpin(page.page_id)
        txns.commit(vac)

    def test_vacuum_online_refuses_to_build_version_index_above_cap(
        self, env
    ):
        """超过版本上限时必须失败关闭，不能先删掉一部分再报错。"""
        heap, txns, bp, table = env
        txn = txns.begin()
        rid = heap.insert(txn, [1, "a", 1])
        txns.commit(txn)
        for age in (2, 3):
            txn = txns.begin()
            heap.update(txn, rid, [1, "a", age])
            txns.commit(txn)

        vac = txns.begin()
        with pytest.raises(StorageError) as exc:
            heap.vacuum_online(vac, max_versions=2)
        assert "版本数超过上限" in str(exc.value)
        txns.abort(vac)

        txn = txns.begin()
        assert heap.get(txn, rid) == [1, "a", 3]
        assert len(list(heap.scan(txn))) == 1
        txns.commit(txn)


class TestTxnGuard:
    def test_operations_require_active_txn(self, env):
        heap, txns, bp, table = env
        t = txns.begin()
        txns.abort(t)
        with pytest.raises(TransactionAbortedError):
            heap.insert(t, [1, "x", 1])


class TestLogicalSavepointUndo:
    def test_insert_update_delete_rollback_to_savepoint(self, env):
        """并发 DML 的行级逻辑 undo：不靠整页原像，也能逐条撤回堆写。"""
        heap, txns, bp, table = env
        seed = txns.begin()
        rids = [
            heap.insert(seed, [1, "a", 10]),
            heap.insert(seed, [2, "b", 20]),
            heap.insert(seed, [3, "c", 30]),
        ]
        txns.commit(seed)

        txn = txns.begin()
        txn.capture_row_undo = True
        txns.savepoint(txn, "s")
        heap.insert(txn, [4, "d", 40])
        heap.update(txn, rids[0], [1, "a2", 11])
        heap.delete(txn, rids[1])
        assert sorted(v[0] for _, v in heap.scan(txn)) == [1, 3, 4]
        assert table.row_count_hint == 3

        txns.rollback_to(txn, "s")
        rows = sorted(heap.scan(txn), key=lambda item: item[1][0])
        assert rows == [
            (rids[0], [1, "a", 10]),
            (rids[1], [2, "b", 20]),
            (rids[2], [3, "c", 30]),
        ]
        assert table.row_count_hint == 3
        txns.commit(txn)

    def test_nested_savepoints_undo_in_order(self, env):
        heap, txns, bp, table = env
        seed = txns.begin()
        rid = heap.insert(seed, [1, "a", 10])
        other = heap.insert(seed, [2, "b", 20])
        txns.commit(seed)

        txn = txns.begin()
        txn.capture_row_undo = True
        txns.savepoint(txn, "a")
        heap.insert(txn, [3, "c", 30])
        txns.savepoint(txn, "b")
        heap.update(txn, rid, [1, "a2", 11])
        heap.delete(txn, other)

        txns.rollback_to(txn, "b")
        rows = sorted(heap.scan(txn), key=lambda item: item[1][0])
        assert rows == [
            (rid, [1, "a", 10]),
            (other, [2, "b", 20]),
            (rows[2][0], [3, "c", 30]),
        ]
        txns.rollback_to(txn, "a")
        assert sorted(v[0] for _, v in heap.scan(txn)) == [1, 2]
        assert table.row_count_hint == 2
        txns.commit(txn)

        reader = txns.begin()
        assert sorted(v[0] for _, v in heap.scan(reader)) == [1, 2]
        txns.commit(reader)


def test_vacuum_online_reclaims_fully_dead_root_records(env):
    """没有活跃快照需要时，整条版本链都不可见的行可以连根记录一起回收。"""
    heap, txns, bp, table = env
    txn = txns.begin()
    r1 = heap.insert(txn, [1, "a", 10])
    r2 = heap.insert(txn, [2, "b", 20])
    txns.commit(txn)

    txn = txns.begin()
    heap.delete(txn, r1)
    heap.delete(txn, r2)
    txns.commit(txn)

    vac = txns.begin()
    kept, dead, pages = heap.vacuum_online(vac)
    assert (kept, dead, pages) == (0, 2, 1)
    assert list(heap.scan(vac)) == []
    # 槽位不重排，但根记录体已经没了；再插入同主键不会撞陈旧根。
    rid = heap.insert(vac, [1, "a-new", 11])
    assert heap.get(vac, rid) == [1, "a-new", 11]
    txns.commit(vac)


def test_vacuum_online_purges_stale_index_entries(env):
    """死版本的索引项必须按 (key, rid) 精确摘除，不能留给页复用。"""
    heap, txns, bp, table = env
    idx = IndexDef(name="idx_age", table=table.name, columns=("age",))
    table.indexes[idx.name] = idx
    tree = BPlusTree(
        bp,
        KeyCodec([table.column("age").type]),
        idx.root_page,
        name=idx.name,
        root_cell=idx,
    )

    txn = txns.begin()
    r1 = heap.insert(txn, [1, "a", 10])
    r2 = heap.insert(txn, [2, "b", 20])
    tree.insert(txn, [10], r1)
    tree.insert(txn, [20], r2)
    txns.commit(txn)

    txn = txns.begin()
    heap.delete(txn, r1)
    new_r2 = heap.update(txn, r2, [2, "b", 42])
    tree.insert(txn, [42], new_r2)
    txns.commit(txn)

    vac = txns.begin()
    # 根记录 r2 是逻辑行的长期句柄，必须保留；死的是 r1 根 + 旧版本。
    assert heap.vacuum_online(vac) == (1, 1, 1)
    txns.commit(vac)

    reader = txns.begin()
    entries = list(tree.scan_all(reader))
    # r1 已连根回收，指向它的索引项必须消失；r2 的根仍然保留。
    assert all(rid != r1 for _, rid in entries)
    assert any(rid == new_r2 for _, rid in entries)
    assert any(rid == r2 for _, rid in entries)
    txns.commit(reader)


def test_vacuum_pages_reuses_dead_slot_and_purges_its_index_entry(env):
    """增量回收后，死根连索引项一起消失，空出的槽位可被后续 INSERT 复用。"""
    heap, txns, bp, table = env
    idx = IndexDef(name="idx_age", table=table.name, columns=("age",))
    table.indexes[idx.name] = idx
    tree = BPlusTree(
        bp,
        KeyCodec([table.column("age").type]),
        idx.root_page,
        name=idx.name,
        root_cell=idx,
    )

    txn = txns.begin()
    dead = heap.insert(txn, [1, "a", 10])
    live = heap.insert(txn, [2, "b", 20])
    tree.insert(txn, [10], dead)
    tree.insert(txn, [20], live)
    txns.commit(txn)

    txn = txns.begin()
    heap.delete(txn, dead)
    txns.commit(txn)

    vac = txns.begin()
    visited, reclaimed, _follow = heap.vacuum_pages(vac, max_pages=64)
    assert (visited, reclaimed) == (1, 1)
    txns.commit(vac)

    reader = txns.begin()
    assert heap.get(reader, dead) is None
    assert tree.lookup(reader, [10]) == []
    txns.commit(reader)

    txn = txns.begin()
    # 槽位号没有增长：新行复用了死根留下的 tombstone。
    new_rid = heap.insert(txn, [3, "c", 30])
    assert new_rid == dead
    tree.insert(txn, [30], new_rid)
    txns.commit(txn)

    reader = txns.begin()
    assert heap.get(reader, new_rid) == [3, "c", 30]
    assert tree.lookup(reader, [10]) == []
    assert tree.lookup(reader, [30]) == [new_rid]
    assert tree.lookup(reader, [20]) == [live]
    txns.commit(reader)


def test_vacuum_online_reclaims_empty_page_without_stale_index_hits(env):
    """整页死链回收后，页从堆链摘掉；旧索引项不能命中新行。"""
    heap, txns, bp, table = env
    idx = IndexDef(name="idx_age", table=table.name, columns=("age",))
    table.indexes[idx.name] = idx
    tree = BPlusTree(
        bp,
        KeyCodec([table.column("age").type]),
        idx.root_page,
        name=idx.name,
        root_cell=idx,
    )

    txn = txns.begin()
    rids = []
    for i in range(18):
        rid = heap.insert(txn, [i, "x" * 900, i])
        rids.append(rid)
        tree.insert(txn, [i], rid)
    txns.commit(txn)

    page_of = {}
    txn = txns.begin()
    for rid in rids:
        page, _rec = heap._read_rid(rid)
        try:
            page_of.setdefault(page.page_id, []).append(rid)
        finally:
            bp.unpin(page.page_id)
    txns.commit(txn)
    assert len(page_of) >= 3
    target = next(pid for pid, rows in page_of.items() if len(rows) >= 2)

    txn = txns.begin()
    for rid in page_of[target]:
        heap.delete(txn, rid)
    txns.commit(txn)

    vac = txns.begin()
    kept, dead, pages = heap.vacuum_online(vac)
    txns.commit(vac)
    assert kept == len(rids) - len(page_of[target])
    assert dead == len(page_of[target])
    assert pages >= 1
    assert table.last_page != target

    reader = txns.begin()
    assert all(rid[0] != target for _key, rid in tree.scan_all(reader))
    new_rid = heap.insert(reader, [99, "y" * 100, 99])
    tree.insert(reader, [99], new_rid)
    txns.commit(reader)
    assert new_rid[0] != target
    reader = txns.begin()
    assert heap.get(reader, new_rid) == [99, "y" * 100, 99]
    txns.commit(reader)


def test_vacuum_online_all_dead_multipage_keeps_chain_walkable(env):
    """所有页都死时，链仍保持单链且可继续插入，不出现指针环。"""
    heap, txns, bp, table = env
    txn = txns.begin()
    rids = [heap.insert(txn, [i, "z" * 900, i]) for i in range(18)]
    txns.commit(txn)

    txn = txns.begin()
    for rid in rids:
        heap.delete(txn, rid)
    txns.commit(txn)

    vac = txns.begin()
    kept, dead, pages = heap.vacuum_online(vac)
    assert kept == 0
    assert dead == len(rids)
    assert pages >= 2
    assert list(heap.scan(vac)) == []
    txns.commit(vac)

    # 链没有断：新插入能落到被重置的尾页，扫描也只看到新行。
    txn = txns.begin()
    new_rid = heap.insert(txn, [100, "n" * 100, 1])
    assert list(heap.scan(txn)) == [(new_rid, [100, "n" * 100, 1])]
    txns.commit(txn)


def test_scan_at_uses_commit_lsn_boundaries(env):
    """历史扫描只看提交 LSN：插入、更新、删除三个边界各读到正确版本。"""
    heap, txns, bp, table = env
    ledger = {}

    txn = txns.begin()
    rid = heap.insert(txn, [1, "a", 10])
    txns.commit(txn)
    insert_lsn = txn.last_lsn
    ledger[txn.xid] = insert_lsn

    txn = txns.begin()
    heap.update(txn, rid, [1, "a2", 11])
    txns.commit(txn)
    update_lsn = txn.last_lsn
    ledger[txn.xid] = update_lsn

    txn = txns.begin()
    heap.delete(txn, rid)
    txns.commit(txn)
    delete_lsn = txn.last_lsn
    ledger[txn.xid] = delete_lsn

    assert list(heap.scan_at(ledger, insert_lsn - 1)) == []
    assert [v for _, v in heap.scan_at(ledger, insert_lsn)] == [[1, "a", 10]]
    assert [v for _, v in heap.scan_at(ledger, update_lsn - 1)] == [[1, "a", 10]]
    assert [v for _, v in heap.scan_at(ledger, update_lsn)] == [[1, "a2", 11]]
    assert [v for _, v in heap.scan_at(ledger, delete_lsn - 1)] == [[1, "a2", 11]]
    assert list(heap.scan_at(ledger, delete_lsn)) == []


def test_scan_at_ignores_uncommitted_versions(env):
    heap, txns, bp, table = env
    ledger = {}
    txn = txns.begin()
    heap.insert(txn, [1, "a", 10])
    txns.commit(txn)
    ledger[txn.xid] = txn.last_lsn

    pending = txns.begin()
    heap.insert(pending, [2, "b", 20])
    assert [v for _, v in heap.scan_at(ledger, 10**12)] == [[1, "a", 10]]
    txns.abort(pending)
    assert [v for _, v in heap.scan_at(ledger, 10**12)] == [[1, "a", 10]]
