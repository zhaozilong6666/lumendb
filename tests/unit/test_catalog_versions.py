"""版本化目录：只有 schema 形状变化才产生新版本，旧版本可回溯。"""

import json
import os

import pytest

from lumendb.catalog.store import (
    CATALOG_COMPRESS_MAGIC,
    CHAIN_HEADER_MAGIC,
    CHAIN_HEADER_SIZE,
    decode_catalog_payload,
    decode_chain_header,
    encode_catalog_payload,
    encode_chain_header,
    split_chain_blob,
)
from lumendb.engine.database import Database
from lumendb.errors import CatalogError, TableNotFoundError
from lumendb.storage.pager import PAGE_SIZE


def test_catalog_version_advances_only_on_schema_shape(tmp_path):
    db = Database(tmp_path)
    assert db.catalog.catalog_version == 0
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    assert db.catalog.catalog_version == 1
    db.execute_one("INSERT INTO t VALUES (1)")
    db.execute_one("ANALYZE t")
    assert db.catalog.catalog_version == 1, "纯页根/统计更新不能伪造 schema 版本"
    db.execute_one("ALTER TABLE t ADD COLUMN v INT")
    assert db.catalog.catalog_version == 2
    db.execute_one("TRUNCATE TABLE t")
    assert db.catalog.catalog_version == 2, "TRUNCATE 只换根页，不能新增 schema 版本"
    db.execute_one("REINDEX TABLE t")
    assert db.catalog.catalog_version == 2, "REINDEX 只重建索引页，不能新增 schema 版本"
    db.close()


def test_repeated_truncate_does_not_accumulate_catalog_versions(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)")
        pad = "v" * 900
        for i in range(80):
            db.execute_one("INSERT INTO t VALUES ($1, $2)", [i, pad])
        for _ in range(5):
            db.execute_one("TRUNCATE TABLE t")
            db.execute_one("INSERT INTO t VALUES (1, 'ok')")
        assert db.catalog.catalog_version == 1
        assert [h["catalog_version"] for h in db.catalog.history()] == [1]
    finally:
        db.close()

    data_file = tmp_path / "db" / "lumendb.data"
    assert data_file.stat().st_size // PAGE_SIZE <= 5
    reopened = Database(tmp_path / "db")
    try:
        assert reopened.catalog.catalog_version == 1
        assert [h["catalog_version"] for h in reopened.catalog.history()] == [1]
        assert reopened.execute_one("SELECT id FROM t").rows == [(1,)]
    finally:
        reopened.close()


def test_history_keeps_old_columns_and_survives_reopen(tmp_path):
    db = Database(tmp_path)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    db.execute_one("INSERT INTO t VALUES (1)")
    db.execute_one("ALTER TABLE t ADD COLUMN v INT")
    db.execute_one("CREATE INDEX ix_v ON t (v)")
    history = db.catalog.history()
    assert [item["catalog_version"] for item in history] == [3, 2, 1]
    assert db.catalog.table_at(1, "t").column_names == ["id"]
    assert db.catalog.table_at(2, "t").column_names == ["id", "v"]
    db.close()

    db = Database(tmp_path)
    assert db.catalog.catalog_version == 3
    assert [item["catalog_version"] for item in db.catalog.history()] == [3, 2, 1]
    assert db.catalog.table_at(1, "t").column_names == ["id"]
    db.close()


def test_show_catalog_versions(tmp_path):
    db = Database(tmp_path)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    db.execute_one("ALTER TABLE t ADD COLUMN v INT")
    result = db.execute_one("SHOW CATALOG VERSIONS")
    assert result.columns[0].name == "catalog_version"
    assert [(row[0], row[3], row[1], row[2]) for row in result.rows] == [
        (2, 1, "t", ""),
        (1, 1, "t", ""),
    ]
    db.close()


def test_rolled_back_ddl_does_not_leak_catalog_version(tmp_path):
    db = Database(tmp_path)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    db.execute_one("BEGIN")
    db.execute_one("ALTER TABLE t ADD COLUMN ghost INT")
    db.execute_one("ROLLBACK")
    assert db.catalog.catalog_version == 1
    assert [item["catalog_version"] for item in db.catalog.history()] == [1]

    db.execute_one("ALTER TABLE t ADD COLUMN real INT")
    assert db.catalog.catalog_version == 2
    assert db.catalog.table_at(2, "t").column_names == ["id", "real"]
    db.close()


def test_reopen_does_not_mistake_dml_for_schema_change(tmp_path):
    db = Database(tmp_path)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    db.execute_one("ALTER TABLE t ADD COLUMN v INT")
    db.close()

    db = Database(tmp_path)
    assert db.catalog.catalog_version == 2
    db.execute_one("INSERT INTO t VALUES (1, 2)")
    db.execute_one("ANALYZE t")
    assert db.catalog.catalog_version == 2
    db.execute_one("ALTER TABLE t ADD COLUMN w INT")
    assert db.catalog.catalog_version == 3
    assert [item["catalog_version"] for item in db.catalog.history()] == [3, 2, 1]
    db.close()


def test_history_keeps_view_definitions(tmp_path):
    db = Database(tmp_path)
    db.execute_one("CREATE TABLE t (id INT)")
    db.execute_one("CREATE VIEW v1 AS SELECT id FROM t")
    db.execute_one("ALTER TABLE t ADD COLUMN z INT")
    db.execute_one("DROP VIEW v1")
    view = db.catalog.view_at(2, "v1")
    assert view is not None
    assert view["dependencies"] == ["t"]
    assert [token[1] for token in view["tokens"]] == ["SELECT", "id", "FROM", "t"]
    assert db.catalog.view_at(3, "v1") is not None
    assert db.catalog.view_at(4, "v1") is None
    versions = db.execute_one("SHOW CATALOG VERSIONS").rows
    assert versions[1][2] == "v1", "删除前的历史版本仍应能看到视图名"
    db.close()


def test_show_columns_can_target_historical_catalog_version(tmp_path):
    db = Database(tmp_path)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
    db.execute_one("ALTER TABLE t ADD COLUMN z INT DEFAULT 7")
    assert db.execute_one("SHOW COLUMNS FROM t").rows == [
        ("id", "INT", "NO", "YES", ""),
        ("v", "TEXT", "YES", "NO", ""),
        ("z", "INT", "YES", "NO", "7"),
    ]
    assert db.execute_one("SHOW COLUMNS FROM t AT CATALOG VERSION 1").rows == [
        ("id", "INT", "NO", "YES", ""),
        ("v", "TEXT", "YES", "NO", ""),
    ]
    with pytest.raises(TableNotFoundError):
        db.execute_one("SHOW COLUMNS FROM t AT CATALOG VERSION 99")
    db.close()


def test_catalog_versions_carry_created_at_and_time_lookup(tmp_path):
    db = Database(tmp_path)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    first = db.catalog.catalog_created_at
    assert first
    db.execute_one("ALTER TABLE t ADD COLUMN v INT")
    second = db.catalog.catalog_created_at
    assert second
    history = db.catalog.history()
    assert [item["created_at"] for item in history][:2] == [second, first]
    result = db.execute_one("SHOW CATALOG VERSIONS")
    names = [column.name for column in result.columns]
    assert names == [
        "catalog_version",
        "tables",
        "views",
        "objects",
        "pages",
        "bytes",
        "created_at",
    ]
    assert result.rows[0][names.index("created_at")] == second
    assert db.catalog.version_at_or_before("2099-01-01T00:00:00+00:00") == 2
    assert db.catalog.version_at_or_before("1970-01-01T00:00:00+00:00") is None
    db.close()


def _fixed_catalog_clock(monkeypatch):
    from lumendb.catalog import catalog as catalog_module

    stamps = iter(
        f"2026-11-26T00:00:0{index}.000001+00:00" for index in range(10)
    )
    monkeypatch.setattr(catalog_module, "_utc_now_iso", lambda: next(stamps))


def test_show_columns_at_time_resolves_catalog_version(tmp_path, monkeypatch):
    from lumendb.errors import BinderError

    _fixed_catalog_clock(monkeypatch)
    db = Database(tmp_path)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    first = db.catalog.catalog_created_at
    db.execute_one("ALTER TABLE t ADD COLUMN v INT")
    second = db.catalog.catalog_created_at
    assert first != second
    assert db.execute_one(
        f"SHOW COLUMNS FROM t AT TIME '{first}'"
    ).rows == [("id", "INT", "NO", "YES", "")]
    assert db.execute_one(
        f"SHOW COLUMNS FROM t AT TIME '{second}'"
    ).rows == [
        ("id", "INT", "NO", "YES", ""),
        ("v", "INT", "YES", "NO", ""),
    ]
    with pytest.raises(TableNotFoundError):
        db.execute_one("SHOW COLUMNS FROM t AT TIME '1970-01-01T00:00:00+00:00'")
    with pytest.raises(BinderError):
        db.execute_one("SHOW COLUMNS FROM t AT TIME 'not-a-time'")
    db.close()


def test_show_tables_and_views_can_target_history(tmp_path, monkeypatch):
    from lumendb.errors import BinderError

    _fixed_catalog_clock(monkeypatch)
    db = Database(tmp_path)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    db.execute_one("CREATE VIEW v AS SELECT id FROM t")
    view_version = db.catalog.catalog_version
    view_time = db.catalog.catalog_created_at
    db.execute_one("ALTER TABLE t ADD COLUMN z INT")
    db.execute_one("DROP VIEW v")
    second = db.catalog.catalog_created_at
    assert view_time != second
    assert db.execute_one("SHOW TABLES").rows == [("t", 2, 0)]
    assert db.execute_one("SHOW VIEWS").rows == []
    assert db.execute_one(
        f"SHOW TABLES AT TIME '{view_time}'"
    ).rows == [("t", 1, 0)]
    assert db.execute_one(
        f"SHOW VIEWS AT TIME '{view_time}'"
    ).rows == [("v", "SELECT id FROM t")]
    assert db.execute_one("SHOW TABLES AT CATALOG VERSION 1").rows == [("t", 1, 0)]
    assert db.execute_one(
        f"SHOW VIEWS AT CATALOG VERSION {view_version}"
    ).rows == [("v", "SELECT id FROM t")]
    assert db.execute_one(
        "SHOW TABLES AT TIME '1970-01-01T00:00:00+00:00'"
    ).rows == []
    assert db.execute_one(
        "SHOW VIEWS AT TIME '1970-01-01T00:00:00+00:00'"
    ).rows == []
    with pytest.raises(BinderError):
        db.execute_one("SHOW TABLES AT CATALOG VERSION 99")
    db.close()


def test_show_statistics_can_target_history(tmp_path, monkeypatch):
    from lumendb.errors import BinderError

    _fixed_catalog_clock(monkeypatch)
    db = Database(tmp_path)
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY)")
    for value in range(10):
        db.execute_one(f"INSERT INTO t VALUES ({value})")
    db.execute_one("ANALYZE t")
    first = db.catalog.catalog_version
    db.execute_one("ALTER TABLE t ADD COLUMN z TEXT")
    second = db.catalog.catalog_version
    current = db.execute_one("SHOW STATISTICS FROM t")
    assert [row[1] for row in current.rows] == ["id", "z"]
    old = db.execute_one(f"SHOW STATISTICS FROM t AT CATALOG VERSION {first}")
    assert [row[1] for row in old.rows] == ["id"]
    assert old.rows[0][2:] == (10, 10, 0.0, "0.0", "9.0", 16, 0)
    assert "目录版本 1" in old.notice
    assert db.execute_one(
        "SHOW STATISTICS AT TIME '1970-01-01T00:00:00+00:00'"
    ).rows == []
    with pytest.raises(BinderError):
        db.execute_one("SHOW STATISTICS FROM t AT CATALOG VERSION 99")
    db.execute_one("CREATE TABLE u (id INT)")
    with pytest.raises(TableNotFoundError):
        db.execute_one(f"SHOW STATISTICS FROM u AT CATALOG VERSION {first}")
    db.close()


def _data_pages(tmp_path) -> int:
    return os.path.getsize(tmp_path / "lumendb.data") // PAGE_SIZE


def test_catalog_history_limit_prunes_old_versions_and_pages(tmp_path):
    db = Database(tmp_path)
    db.catalog._history_limit = 3
    db.execute_one("CREATE TABLE t (id INT)")
    for i in range(10):
        db.execute_one(f"ALTER TABLE t ADD COLUMN c{i} INT")
    assert db.catalog.catalog_version == 11
    assert [v["catalog_version"] for v in db.catalog.history()] == [11, 10, 9]
    assert not db.catalog.version_exists(8)
    assert db.catalog.table_at(8, "t") is None
    db.close()
    assert _data_pages(tmp_path) <= 5

    db = Database(tmp_path)
    db.catalog._history_limit = 3
    assert db.catalog.catalog_version == 11
    assert [v["catalog_version"] for v in db.catalog.history()] == [11, 10, 9]
    assert len(db.catalog.get_table("t").columns) == 11
    for i in range(10, 15):
        db.execute_one(f"ALTER TABLE t ADD COLUMN c{i} INT")
    assert [v["catalog_version"] for v in db.catalog.history()] == [16, 15, 14]
    db.close()
    assert _data_pages(tmp_path) <= 5


def test_catalog_history_prune_rolls_back_with_ddl(tmp_path):
    db = Database(tmp_path)
    db.catalog._history_limit = 3
    db.execute_one("CREATE TABLE t (id INT)")
    for i in range(4):
        db.execute_one(f"ALTER TABLE t ADD COLUMN c{i} INT")
    assert [v["catalog_version"] for v in db.catalog.history()] == [5, 4, 3]
    db.execute_one("BEGIN")
    db.execute_one("ALTER TABLE t ADD COLUMN discarded INT")
    assert [v["catalog_version"] for v in db.catalog.history()] == [6, 5, 4]
    db.execute_one("ROLLBACK")
    assert db.catalog.catalog_version == 5
    assert [v["catalog_version"] for v in db.catalog.history()] == [5, 4, 3]
    assert len(db.catalog.get_table("t").columns) == 5
    db.close()
    db = Database(tmp_path)
    assert [v["catalog_version"] for v in db.catalog.history()] == [5, 4, 3]
    assert len(db.catalog.get_table("t").columns) == 5
    db.close()


def test_catalog_history_limit_prunes_existing_long_chain(tmp_path):
    db = Database(tmp_path)
    db.execute_one("CREATE TABLE t (id INT)")
    for i in range(10):
        db.execute_one(f"ALTER TABLE t ADD COLUMN c{i} INT")
    assert len(db.catalog.history()) == 11
    db.catalog._history_limit = 3
    db.execute_one("ALTER TABLE t ADD COLUMN tail INT")
    assert db.catalog.catalog_version == 12
    assert [v["catalog_version"] for v in db.catalog.history()] == [12, 11, 10]
    assert not db.catalog.version_exists(9)
    db.close()
    assert _data_pages(tmp_path) <= 5


def test_catalog_prune_window_is_steady_o1_across_truncate(
    tmp_path, monkeypatch
):
    """稳态裁剪只弹窗口最老根，不再每次 DDL 扫完整 25 个版本链。"""
    db = Database(tmp_path)
    db.catalog._history_limit = 25
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    for i in range(40):
        db.execute_one(f"ALTER TABLE t ADD COLUMN c{i} INT")
    assert [h["catalog_version"] for h in db.catalog.history()] == list(
        range(41, 16, -1)
    )
    # TRUNCATE 不新增版本，但会换当前目录根页；窗口头必须跟着换，
    # 否则后续裁剪会把已释放的旧中间根当最老版本。
    db.execute_one("TRUNCATE TABLE t")

    calls = 0
    original = db.catalog._store.load_at_root

    def counting_load(root):
        nonlocal calls
        calls += 1
        return original(root)

    monkeypatch.setattr(db.catalog._store, "load_at_root", counting_load)
    for i in range(40, 45):
        db.execute_one(f"ALTER TABLE t ADD COLUMN c{i} INT")
    assert calls <= 5, f"稳态裁剪仍读取了 {calls} 个目录根"
    # history() 自己会回溯 25 个版本根；上面 5 次 DDL 不应额外扫链。
    assert [h["catalog_version"] for h in db.catalog.history()] == list(
        range(46, 21, -1)
    )
    db.close()
    assert _data_pages(tmp_path) <= 30


def test_catalog_payload_compression_envelope_is_backward_compatible():
    small = b'{"tables":[]}'
    assert encode_catalog_payload(small) == small
    assert decode_catalog_payload(small + b"\x00" * 8) == small

    tables = [
        {"name": f"t{i}", "columns": [{"name": "id", "type": "INT"}]}
        for i in range(80)
    ]
    raw = json.dumps({"tables": tables}, separators=(",", ":")).encode()
    packed = encode_catalog_payload(raw)
    assert packed.startswith(CATALOG_COMPRESS_MAGIC)
    assert len(packed) < len(raw)
    assert decode_catalog_payload(packed + b"\x00" * 8) == raw
    with pytest.raises(CatalogError):
        decode_catalog_payload(CATALOG_COMPRESS_MAGIC + b"\x03\x00\x00\x00abc")


def test_catalog_compression_and_close_relocation_shrink_many_versions(tmp_path):
    """40 个表版本压缩到约 40 页；DROP 大表释放的页足够目录搬迁缩尾。"""
    db = Database(tmp_path)
    for i in range(40):
        db.execute_one(f"CREATE TABLE t{i} (id INT, v TEXT)")
    db.execute_one("CREATE TABLE big (id INT PRIMARY KEY, v TEXT)")
    pad = "x" * 900
    for i in range(500):
        db.execute_one("INSERT INTO big VALUES ($1, $2)", [i, pad])
    assert len(db.catalog.history()) == 41
    db.execute_one("DROP TABLE big")
    before_close = db.bp._disk.num_pages
    assert before_close > 120
    db.close()
    assert _data_pages(tmp_path) <= 100

    db = Database(tmp_path)
    try:
        assert db.catalog.catalog_version == 42
        assert len(db.catalog.history()) == 42
        assert db.catalog.table_at(41, "big") is not None
        assert db.catalog.table_at(42, "big") is None
        with pytest.raises(TableNotFoundError):
            db.catalog.get_table("big")
        assert db.execute_one("SELECT id FROM t39").rows == []
    finally:
        db.close()


def test_chain_header_envelope_and_legacy_fallback():
    """链头编解码；没有链头的旧负载按原样当作 JSON。"""
    header = encode_chain_header(
        catalog_version=42,
        previous_root=17,
        history_floor_version=9,
        created_at="2026-11-30T01:02:03.456789+00:00",
    )
    assert len(header) == CHAIN_HEADER_SIZE
    assert header.startswith(CHAIN_HEADER_MAGIC)
    decoded = decode_chain_header(header)
    assert decoded == {
        "catalog_version": 42,
        "previous_root": 17,
        "history_floor_version": 9,
        "created_at": "2026-11-30T01:02:03.456789+00:00",
    }

    body = b'{"tables":[]}'
    parsed_header, payload = split_chain_blob(header + body)
    assert parsed_header == decoded
    assert payload == body

    # 旧格式：第一段就是 JSON，不能误判成链头。
    legacy_header, legacy_payload = split_chain_blob(body)
    assert legacy_header is None
    assert legacy_payload == body
    assert decode_chain_header(b"\x00" * 64) is None
    # 链头长度字段被改写后视为损坏，回退到旧格式分支。
    broken = bytearray(header)
    broken[4] = 0
    assert decode_chain_header(bytes(broken)) is None


def test_chain_header_persists_and_history_survives_reopen(tmp_path):
    """链头写入磁盘：重开后版本号/水位/创建时间仍可从第一页读到。"""
    db = Database(tmp_path)
    for i in range(3):
        db.execute_one(f"CREATE TABLE t{i} (id INT)")
    versions = [v["catalog_version"] for v in db.catalog.history()]
    assert versions == [3, 2, 1]
    db.close()

    reopened = Database(tmp_path)
    try:
        store = reopened.catalog._store
        for snapshot in reopened.catalog.history():
            header = store.read_chain_header(snapshot["root_page"])
            assert header is not None, "新写出的目录链必须带链头"
            assert header["catalog_version"] == snapshot["catalog_version"]
            assert header["created_at"] == snapshot["created_at"]
        assert [v["catalog_version"] for v in reopened.catalog.history()] == [3, 2, 1]
        assert reopened.catalog.version_exists(2)
        assert not reopened.catalog.version_exists(99)
    finally:
        reopened.close()


def test_version_lookup_reads_headers_not_payloads(tmp_path):
    """版本定位与历史投影都走缓存：预热后不再整链解压。"""
    db = Database(tmp_path, catalog_history_limit=64)
    try:
        for i in range(12):
            db.execute_one(f"CREATE TABLE t{i} (id INT PRIMARY KEY, v TEXT)")
        store = db.catalog._store
        calls = {"load": 0}
        original = store.load_at_root

        def counting(root):
            calls["load"] += 1
            return original(root)

        store.load_at_root = counting  # type: ignore[method-assign]

        # 清掉写路径预热的解析缓存，模拟冷读：定位一版只读目标版本的一份负载。
        db.catalog.invalidate_payload_cache()
        calls["load"] = 0
        assert db.catalog.table_at(5, "t1") is not None
        assert calls["load"] == 1, "按版本查表不应扫描/解压整条历史链"

        # 按时间定位只读内存窗口，不读负载。
        db.catalog.invalidate_payload_cache()
        calls["load"] = 0
        assert db.catalog.version_at_or_before("9999-01-01T00:00:00+00:00") == 12
        assert calls["load"] == 0, "按时间定位版本不应读取目录负载"

        # history 首次逐版解析，第二次全部命中投影缓存。
        db.catalog.invalidate_payload_cache()
        calls["load"] = 0
        first = db.catalog.history()
        first_calls = calls["load"]
        assert first_calls == 12
        calls["load"] = 0
        second = db.catalog.history()
        assert calls["load"] == 0, "重复 SHOW CATALOG VERSIONS 不应再解压负载"
        assert [row["catalog_version"] for row in second] == [
            row["catalog_version"] for row in first
        ]
        assert second[0]["tables"] == first[0]["tables"]
    finally:
        db.close()


def test_history_projection_cache_invalidated_on_ddl_and_rollback(tmp_path):
    """新 DDL 只补一版；回滚不能让缓存里留下不可达版本。"""
    db = Database(tmp_path, catalog_history_limit=16)
    try:
        for i in range(3):
            db.execute_one(f"CREATE TABLE t{i} (id INT)")
        assert [v["catalog_version"] for v in db.catalog.history()] == [3, 2, 1]
        db.execute_one("CREATE TABLE t3 (id INT)")
        assert [v["catalog_version"] for v in db.catalog.history()] == [4, 3, 2, 1]

        db.execute_one("BEGIN")
        db.execute_one("CREATE TABLE rolled_back (id INT)")
        assert db.catalog.catalog_version == 5
        db.execute_one("ROLLBACK")
        assert db.catalog.catalog_version == 4
        history = db.catalog.history()
        assert [v["catalog_version"] for v in history] == [4, 3, 2, 1]
        assert all(
            table["name"] != "rolled_back"
            for row in history
            for table in row["tables"]
        )
        with pytest.raises(TableNotFoundError):
            db.catalog.get_table("rolled_back")
    finally:
        db.close()


def test_close_relocation_rewrites_chain_headers(tmp_path):
    """目录搬迁后，新链头的 previous_root 必须指向新父链，而不是旧页号。"""
    db = Database(tmp_path)
    for i in range(12):
        db.execute_one(f"CREATE TABLE t{i} (id INT, v TEXT)")
    db.execute_one("CREATE TABLE big (id INT PRIMARY KEY, v TEXT)")
    pad = "y" * 900
    for i in range(300):
        db.execute_one("INSERT INTO big VALUES ($1, $2)", [i, pad])
    db.execute_one("DROP TABLE big")
    db.close()

    reopened = Database(tmp_path)
    try:
        store = reopened.catalog._store
        snapshots = reopened.catalog.history()
        assert len(snapshots) == 14
        by_version = {row["catalog_version"]: row for row in snapshots}
        for version, row in by_version.items():
            header = store.read_chain_header(row["root_page"])
            assert header is not None
            assert header["catalog_version"] == version
            parent = by_version.get(version - 1)
            if parent is None:
                # 水位版本以下没有可回溯的父链；指针可以指向已回收页或 0。
                continue
            assert header["previous_root"] == parent["root_page"], (
                "搬迁后链头必须改写成新父链页号"
            )
        # 搬迁后按版本查表仍可用。
        assert reopened.catalog.table_at(13, "t11") is not None
    finally:
        reopened.close()


def test_history_snapshot_skipped_when_window_does_not_fit(tmp_path):
    """整窗投影装不下时不做半份缓存：结果正确，且不会每次遍历都缺页。"""
    db = Database(tmp_path, catalog_history_limit=8, catalog_history_cache_bytes=1024)
    try:
        for i in range(6):
            db.execute_one(f"CREATE TABLE t{i} (id INT)")
        first = db.catalog.history()
        assert [row["catalog_version"] for row in first] == [6, 5, 4, 3, 2, 1]
        assert db.catalog._history_snapshot is None, "装不下时不应留下半份快照"
        second = db.catalog.history()
        assert [row["catalog_version"] for row in second] == [6, 5, 4, 3, 2, 1]
        assert second[3]["tables"] == first[3]["tables"]
    finally:
        db.close()


def test_show_catalog_versions_limit_caps_rows(tmp_path):
    """SHOW CATALOG VERSIONS LIMIT 只返回最新 n 版，按需解码。"""
    from lumendb.errors import SQLSyntaxError

    db = Database(tmp_path, catalog_history_limit=32)
    try:
        for i in range(6):
            db.execute_one(f"CREATE TABLE t{i} (id INT)")
        all_rows = db.execute_one("SHOW CATALOG VERSIONS").rows
        assert [row[0] for row in all_rows] == [6, 5, 4, 3, 2, 1]

        # 清掉写路径留下的快照，验证 LIMIT 只解码需要的版本。
        db.catalog.invalidate_payload_cache()
        store = db.catalog._store
        calls = {"load": 0}
        original = store.load_at_root

        def counting(root):
            calls["load"] += 1
            return original(root)

        store.load_at_root = counting  # type: ignore[method-assign]
        top2 = db.execute_one("SHOW CATALOG VERSIONS LIMIT 2")
        assert [row[0] for row in top2.rows] == [6, 5]
        assert calls["load"] == 2, "LIMIT 2 不应解码整条版本链"
        assert db.catalog._history_snapshot is None, "局部结果不进整窗快照"

        empty = db.execute_one("SHOW CATALOG VERSIONS LIMIT 0")
        assert empty.rows == []
        assert empty.tag == "CATALOG VERSIONS 0"
        with pytest.raises(SQLSyntaxError, match="非负整数"):
            db.execute_one("SHOW CATALOG VERSIONS LIMIT -1")
    finally:
        db.close()


def test_show_catalog_versions_default_is_bounded(tmp_path):
    """不带 LIMIT 只给最近若干版：整窗输出是“版本数 × 表数”，要全量得明说。"""
    db = Database(tmp_path)
    try:
        for i in range(130):
            db.execute_one(f"CREATE TABLE t{i} (id INT)")
        default = db.execute_one("SHOW CATALOG VERSIONS")
        assert len(default.rows) == 100
        assert default.tag == "CATALOG VERSIONS 100 of 130"
        assert "LIMIT ALL" in (default.notice or "")
        assert default.rows[0][0] == 130
        assert default.rows[-1][0] == 31
        everything = db.execute_one("SHOW CATALOG VERSIONS LIMIT ALL")
        assert len(everything.rows) == 130
        assert everything.tag == "CATALOG VERSIONS 130"
        assert not everything.notice
        few = db.execute_one("SHOW CATALOG VERSIONS LIMIT 5")
        assert [row[0] for row in few.rows] == [130, 129, 128, 127, 126]
    finally:
        db.close()
