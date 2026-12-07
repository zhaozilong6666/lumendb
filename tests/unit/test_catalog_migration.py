"""``SHOW CATALOG DIFF ... AS MIGRATION``：生成的迁移脚本必须可重放且等价。"""

import pytest

from lumendb.catalog.diff import diff_catalogs
from lumendb.catalog.migration import MANUAL_PREFIX, REVIEW_PREFIX
from lumendb.engine.database import Database
from lumendb.errors import SQLSyntaxError
from lumendb.sql.parser import parse_sql

SCHEMA_V1 = [
    "CREATE TABLE parent (id INT PRIMARY KEY, name TEXT)",
    "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT REFERENCES parent (id), v INT)",
    "CREATE TABLE legacy (id INT PRIMARY KEY, note TEXT)",
    "CREATE INDEX idx_child_v ON child (v)",
    "CREATE VIEW v_child AS SELECT id FROM child",
]

SCHEMA_V2 = [
    # parent 加列 + 改类型；child 换索引；legacy 删表；新增表带外键；视图改定义
    "ALTER TABLE parent ADD COLUMN age INT",
    "ALTER TABLE parent ALTER COLUMN name TYPE VARCHAR(20)",
    "DROP INDEX idx_child_v",
    "CREATE INDEX idx_child_parent ON child (parent_id)",
    "DROP TABLE legacy",
    "CREATE TABLE extra (id INT PRIMARY KEY, parent_id INT REFERENCES parent (id))",
    "DROP VIEW v_child",
    "CREATE VIEW v_child AS SELECT id, parent_id FROM child",
]


def _build(path, statements):
    db = Database(path)
    for statement in statements:
        db.execute_one(statement)
    return db


def _evolve(path, v1, v2):
    """先建 v1 再演进到 v2，返回 (db, v1 的版本号)。"""
    db = _build(path, v1)
    base = db.catalog.catalog_version
    for statement in v2:
        db.execute_one(statement)
    return db, base


def _migration(db, base, target):
    result = db.execute(
        f"SHOW CATALOG DIFF BETWEEN {base} AND {target} AS MIGRATION"
    )[-1]
    return [row[0] for row in result.rows]


def test_migration_statements_all_parse(tmp_path):
    db, base = _evolve(tmp_path / "db", SCHEMA_V1, SCHEMA_V2)
    try:
        statements = _migration(db, base, db.catalog.catalog_version)
        assert statements, "两版之间确实有差异，脚本不该为空"
        for statement in statements:
            if statement.startswith("--"):
                continue
            parse_sql(statement)  # 语法必须被解析器接受
    finally:
        db.close()


def test_migration_replay_reaches_target_schema(tmp_path):
    """把脚本重放到旧版 schema 上，结果必须与目标版 schema 完全一致。"""
    db, base = _evolve(tmp_path / "db", SCHEMA_V1, SCHEMA_V2)
    try:
        statements = _migration(db, base, db.catalog.catalog_version)
        assert not [line for line in statements if line.startswith(MANUAL_PREFIX)], (
            "这个场景里所有变更都应该能被脚本覆盖"
        )
        assert any(line.startswith(REVIEW_PREFIX) for line in statements), (
            "类型转换应当给出需要确认的提示"
        )
        replay = _build(tmp_path / "replay", SCHEMA_V1)
        try:
            for statement in statements:
                if statement.startswith("--"):
                    continue
                replay.execute_one(statement)
            version = replay.catalog.catalog_version
            remaining = diff_catalogs(
                replay.catalog.tables_at(version),
                replay.catalog.views_at(version),
                db.catalog.tables_at(db.catalog.catalog_version),
                db.catalog.views_at(db.catalog.catalog_version),
            )
            assert remaining == [], f"重放之后仍有差异：{remaining}"
        finally:
            replay.close()
    finally:
        db.close()


def test_migration_orders_child_before_parent_on_drop(tmp_path):
    """删表先删子表。"""
    v1 = [
        "CREATE TABLE parent (id INT PRIMARY KEY)",
        "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT REFERENCES parent (id))",
    ]
    db, base = _evolve(
        tmp_path / "db", v1, ["DROP TABLE child", "DROP TABLE parent"]
    )
    try:
        statements = _migration(db, base, db.catalog.catalog_version)
        assert statements.index("DROP TABLE child") < statements.index(
            "DROP TABLE parent"
        )
    finally:
        db.close()


def test_migration_orders_parent_before_child_on_create(tmp_path):
    """建表先建被引用表。"""
    v1 = ["CREATE TABLE unrelated (id INT PRIMARY KEY)"]
    v2 = [
        "CREATE TABLE parent (id INT PRIMARY KEY)",
        "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT REFERENCES parent (id))",
    ]
    db, base = _evolve(tmp_path / "db", v1, v2)
    try:
        statements = _migration(db, base, db.catalog.catalog_version)
        parent_at = next(
            index
            for index, line in enumerate(statements)
            if line.startswith("CREATE TABLE parent")
        )
        child_at = next(
            index
            for index, line in enumerate(statements)
            if line.startswith("CREATE TABLE child")
        )
        assert parent_at < child_at
    finally:
        db.close()


def test_migration_marks_manual_work_for_primary_key_change(tmp_path):
    """主键属性变化无法用 ALTER 表达，必须输出人工处理注释。"""
    v1 = ["CREATE TABLE t (id INT PRIMARY KEY, v INT)"]
    v2 = [
        "DROP TABLE t",
        "CREATE TABLE t (id INT, code INT PRIMARY KEY, v INT)",
    ]
    db, base = _evolve(tmp_path / "db", v1, v2)
    try:
        statements = _migration(db, base, db.catalog.catalog_version)
        manual = [line for line in statements if line.startswith(MANUAL_PREFIX)]
        assert manual, f"主键变更应当被标成人工处理：{statements}"
        assert any("code" in line for line in manual)
    finally:
        db.close()


def test_migration_empty_when_versions_match(tmp_path):
    db = _build(tmp_path / "db", SCHEMA_V1)
    try:
        result = db.execute("SHOW CATALOG DIFF BETWEEN HEAD AND HEAD AS MIGRATION")[-1]
        assert result.rows == []
        assert "不猜语法" in result.notice
    finally:
        db.close()


def test_migration_rejects_unknown_as_clause(tmp_path):
    db = _build(tmp_path / "db", ["CREATE TABLE t (id INT PRIMARY KEY)"])
    try:
        with pytest.raises(SQLSyntaxError):
            db.execute("SHOW CATALOG DIFF BETWEEN 1 AND HEAD AS SCRIPT")
    finally:
        db.close()


def test_migration_renders_string_literals_in_checks_and_views(tmp_path):
    """CHECK / 视图定义存的是 token，字符串字面量必须补回引号。"""
    v1 = ["CREATE TABLE t (id INT PRIMARY KEY, v TEXT)"]
    v2 = [
        "ALTER TABLE t ADD CONSTRAINT ck_v CHECK (v <> 'o''Brien')",
        "CREATE VIEW vw AS SELECT id FROM t WHERE v = 'x'",
    ]
    db, base = _evolve(tmp_path / "db", v1, v2)
    try:
        statements = _migration(db, base, db.catalog.catalog_version)
        check = next(line for line in statements if "CHECK" in line)
        assert "'o''Brien'" in check
        view = next(line for line in statements if line.startswith("CREATE VIEW"))
        assert "'x'" in view
        for statement in statements:
            if not statement.startswith("--"):
                parse_sql(statement)
    finally:
        db.close()
