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


# ---------------------------------------------------------------------------
# 依赖顺序：删除要"依赖者先走"，新增要"被依赖者先到"
#
# 这两个场景都是实测跑不通的（脚本号称可重放）：
#   * 给存量表加的外键排在"目标新表创建"之前 → TableNotFoundError: 表 'p' 不存在
#   * 删约束按表名顺序 → DROP CONSTRAINT a_code_key 报"仍被外键 z_code_fkey 依赖"
# ---------------------------------------------------------------------------


def _replay_and_compare(db, base, tmp_path, name: str) -> list[str]:
    """把迁移脚本重放到旧版 schema 上，返回脚本（顺带断言重放后无差异）。"""
    statements = _migration(db, base, db.catalog.catalog_version)
    replay = _build(tmp_path / name, [])
    try:
        # 在重放库上重建 base 版 schema：直接用 base 版的定义建表最稳。
        for table in db.catalog.tables_at(base):
            replay.execute_one(_create_from(db, table))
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
    return statements


def _create_from(db, table) -> str:
    from lumendb.catalog.migration import create_table_sql

    return create_table_sql(table)


def test_migration_creates_new_table_before_adding_foreign_key_to_it(tmp_path):
    """存量表新增外键、且被引用的表是**目标版新建**的：建表必须在加约束之前。"""
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE c (id INT PRIMARY KEY, pid INT)")
        base = db.catalog.catalog_version
        db.execute_one("CREATE TABLE p (id INT PRIMARY KEY)")
        db.execute_one(
            "ALTER TABLE c ADD CONSTRAINT c_pid_fk FOREIGN KEY (pid) REFERENCES p (id)"
        )
        statements = _migration(db, base, db.catalog.catalog_version)
        text = [s for s in statements if not s.startswith("--")]
        create_at = next(
            i for i, s in enumerate(text) if s.upper().startswith("CREATE TABLE P")
        )
        fk_at = next(
            i for i, s in enumerate(text) if "ADD CONSTRAINT c_pid_fk" in s
        )
        assert create_at < fk_at, "外键语句排在了被引用表创建之前"

        # 真的重放一遍：旧版库 + 脚本 = 目标版 schema
        replay = _build(tmp_path / "replay", ["CREATE TABLE c (id INT PRIMARY KEY, pid INT)"])
        try:
            for statement in text:
                replay.execute_one(statement)
            version = replay.catalog.catalog_version
            remaining = diff_catalogs(
                replay.catalog.tables_at(version),
                replay.catalog.views_at(version),
                db.catalog.tables_at(db.catalog.catalog_version),
                db.catalog.views_at(db.catalog.catalog_version),
            )
            assert remaining == []
        finally:
            replay.close()
    finally:
        db.close()


def test_migration_drops_dependent_foreign_key_before_unique_constraint(tmp_path):
    """删唯一约束时，别的表上依赖它的外键必须先删掉。"""
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE a (id INT PRIMARY KEY, code INT UNIQUE)")
        db.execute_one(
            "CREATE TABLE z (id INT PRIMARY KEY, code INT REFERENCES a (code))"
        )
        base = db.catalog.catalog_version
        db.execute_one("ALTER TABLE z DROP CONSTRAINT z_code_fkey")
        db.execute_one("ALTER TABLE a DROP CONSTRAINT a_code_key")
        db.execute_one("ALTER TABLE a DROP COLUMN code")

        statements = [
            s for s in _migration(db, base, db.catalog.catalog_version)
            if not s.startswith("--")
        ]
        drop_fk_at = next(
            i for i, s in enumerate(statements) if "DROP CONSTRAINT z_code_fkey" in s
        )
        drop_unique_at = next(
            i for i, s in enumerate(statements) if "DROP CONSTRAINT a_code_key" in s
        )
        assert drop_fk_at < drop_unique_at, (
            "删唯一约束排在了依赖它的外键之前——引擎会拒绝执行"
        )

        # 重放：顺序错了这里会直接抛 NotSupportedError
        replay = _build(
            tmp_path / "replay",
            [
                "CREATE TABLE a (id INT PRIMARY KEY, code INT UNIQUE)",
                "CREATE TABLE z (id INT PRIMARY KEY, code INT REFERENCES a (code))",
            ],
        )
        try:
            for statement in statements:
                replay.execute_one(statement)
        finally:
            replay.close()
    finally:
        db.close()


# ---------------------------------------------------------------------------
# 静默丢数据是这类脚本最坏的失败方式：语句**执行成功**，数据没了
# ---------------------------------------------------------------------------


def test_column_rename_is_flagged_as_possible_data_loss(tmp_path):
    """``RENAME COLUMN`` 在 schema 层面等于"删一列 + 加一列"。"""
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, old_name TEXT)")
        base = db.catalog.catalog_version
        db.execute_one("ALTER TABLE t RENAME COLUMN old_name TO new_name")
        statements = _migration(db, base, db.catalog.catalog_version)

        warnings = [s for s in statements if "RENAME COLUMN" in s]
        assert warnings, statements
        assert warnings[0].startswith(REVIEW_PREFIX)
        assert "old_name" in warnings[0] and "new_name" in warnings[0]
        # 脚本本身仍然是"删 + 加"（我们不知道该不该改名，只知道 schema 变了）
        assert any("DROP COLUMN old_name" in s for s in statements)
        assert any("ADD COLUMN new_name" in s for s in statements)
    finally:
        db.close()


def test_table_rename_is_flagged_as_possible_data_loss(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE old_t (id INT PRIMARY KEY, v TEXT)")
        base = db.catalog.catalog_version
        db.execute_one("ALTER TABLE old_t RENAME TO new_t")
        statements = _migration(db, base, db.catalog.catalog_version)

        warnings = [s for s in statements if "RENAME TO" in s]
        assert warnings, statements
        assert warnings[0].startswith(REVIEW_PREFIX)
        assert "old_t" in warnings[0] and "new_t" in warnings[0]
    finally:
        db.close()
