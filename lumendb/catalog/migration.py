"""把两版 catalog 的差异渲染成**可执行的迁移脚本**。

``SHOW CATALOG DIFF ... AS MIGRATION`` 走这里：输入是两侧的表/视图定义，输出
是一串按依赖顺序排好的 SQL 语句（外加 ``--`` 注释标出必须人工处理的部分）。

设计取向是「宁可少做、不可做错」：

* 只生成当前解析器**确实支持**的语句形态；不支持的（主键变更、需要 ``USING``
  的类型转换、``ON DELETE SET NULL (col)`` 这类列级动作）一律输出注释说明，
  不猜语法；
* 顺序按依赖排：先删视图 → 删约束/索引 → 删列 → 加列 → 改列 → 加约束/索引 →
  删表（子表先删）→ 建表（被引用表先建）→ 最后重建视图；
* 渲染出来的每条语句都必须能被 ``parse_sql`` 接受（测试里逐条验证），并且把
  脚本重放到「旧版 schema」的库上之后，新旧 catalog 的差异必须为空。

所有文本都从 catalog 里的结构化定义生成，不依赖原始 SQL 文本：CHECK 与视图
定义存的是 token，重新拼文本时字符串字面量要补回引号并转义。
"""

from __future__ import annotations

import re
from typing import Any, Iterable, Optional

#: 注释行前缀：调用方据此判断哪些行不是可执行语句。
COMMENT_PREFIX = "--"
#: 没有任何语句能覆盖、必须人工处理的注释。
MANUAL_PREFIX = "-- 需要人工处理"
#: 语句已经生成、但执行前需要人工确认的注释（例如类型转换可能要 USING）。
REVIEW_PREFIX = "-- 需要人工确认"


def tokens_to_sql(tokens: Iterable[tuple[str, str]]) -> str:
    """把 ``(kind, value)`` token 序列拼回 SQL 文本。

    字符串字面量的 token 值是**去掉引号**的原始内容，这里补回单引号并把内部
    单引号翻倍；标点前后不留多余空格，输出尽量接近人写的 SQL。
    """
    parts: list[str] = []
    for kind, value in tokens:
        if kind == "string":
            parts.append("'" + value.replace("'", "''") + "'")
        else:
            parts.append(value)
    text = " ".join(parts)
    text = re.sub(r"\(\s+", "(", text)
    text = re.sub(r"\s+\)", ")", text)
    text = re.sub(r"\s+,", ",", text)
    return text.strip()


def render_literal(value: Any) -> str:
    """把列默认值（只可能是字面常量）渲染成 SQL 字面量。"""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, float):
        return repr(value)
    return str(value)


def column_def_sql(column, *, inline_primary_key: bool = True) -> str:
    """列定义：类型 + NOT NULL + 主键 + DEFAULT。"""
    parts = [column.name, column.type.name]
    if not column.nullable:
        parts.append("NOT NULL")
    if column.primary_key and inline_primary_key:
        parts.append("PRIMARY KEY")
    if column.default is not None:
        parts.append(f"DEFAULT {render_literal(column.default)}")
    return " ".join(parts)


def _primary_key_columns(table) -> list[str]:
    return [column.name for column in table.columns if column.primary_key]


def check_sql(name: str, check) -> str:
    return f"CONSTRAINT {name} CHECK ({tokens_to_sql(check.tokens)})"


def foreign_key_sql(name: str, fk) -> Optional[str]:
    """外键约束文本；带列级动作（``SET NULL (col)``）时返回 None 交给人工。"""
    if fk.on_delete_columns or fk.on_update_columns:
        return None
    parts = [
        f"CONSTRAINT {name} FOREIGN KEY ({', '.join(fk.columns)})",
        f"REFERENCES {fk.ref_table} ({', '.join(fk.ref_columns)})",
    ]
    if fk.match_type and fk.match_type != "SIMPLE":
        parts.append(f"MATCH {fk.match_type}")
    parts.append(f"ON DELETE {fk.on_delete}")
    parts.append(f"ON UPDATE {fk.on_update}")
    if fk.deferrable:
        parts.append("DEFERRABLE")
    if fk.initially_deferred:
        parts.append("INITIALLY DEFERRED")
    if not fk.validated:
        parts.append("NOT VALID")
    return " ".join(parts)


def _index_constraint_sql(table_name: str, index) -> Optional[str]:
    """约束型索引（PRIMARY KEY / UNIQUE）渲染成表约束。"""
    kind = (index.constraint_kind or "").upper()
    if kind == "PRIMARY KEY":
        return None  # 主键由列定义或表级 PRIMARY KEY 表达
    if kind == "UNIQUE":
        return f"CONSTRAINT {index.name} UNIQUE ({', '.join(index.columns)})"
    return None


def create_index_sql(table_name: str, index) -> Optional[str]:
    """普通索引渲染成 ``CREATE [UNIQUE] INDEX``；约束型索引返回 None。"""
    if index.constraint_kind:
        return None
    unique = "UNIQUE " if index.unique else ""
    return f"CREATE {unique}INDEX {index.name} ON {table_name} ({', '.join(index.columns)})"


def create_table_sql(table) -> str:
    """整表建表语句：列 + 主键 + UNIQUE/CHECK/外键约束。"""
    pk_columns = _primary_key_columns(table)
    inline_pk = len(pk_columns) == 1
    items = [
        column_def_sql(column, inline_primary_key=inline_pk) for column in table.columns
    ]
    if len(pk_columns) > 1:
        items.append(f"PRIMARY KEY ({', '.join(pk_columns)})")
    for name in sorted(table.indexes):
        constraint = _index_constraint_sql(table.name, table.indexes[name])
        if constraint:
            items.append(constraint)
    for name in sorted(table.checks):
        items.append(check_sql(name, table.checks[name]))
    for name in sorted(table.foreign_keys):
        rendered = foreign_key_sql(name, table.foreign_keys[name])
        if rendered:
            items.append(rendered)
    body = ",\n  ".join(items)
    return f"CREATE TABLE {table.name} (\n  {body}\n)"


def _drop_order(tables: dict[str, Any]) -> list[str]:
    """被删表的顺序：子表（持有外键的）先删，避免 DROP TABLE 被外键挡住。"""
    remaining = dict(tables)
    order: list[str] = []
    while remaining:
        # 这一轮可以安全删掉的：**没有别的待删表还引用它**的表。
        # 注意方向：要看别人的外键是否指向自己，而不是自己的外键指向谁。
        ready = [
            name
            for name in remaining
            if not any(
                fk.ref_table == name
                for other_name, other in remaining.items()
                if other_name != name
                for fk in other.foreign_keys.values()
            )
        ]
        if not ready:
            # 环：按名字顺序硬删，剩下的交给数据库报错或人工处理。
            ready = sorted(remaining)
        for name in sorted(ready):
            order.append(name)
            remaining.pop(name)
    return order


def _create_order(tables: dict[str, Any]) -> list[str]:
    """新建表的顺序：被引用表先建。"""
    remaining = dict(tables)
    order: list[str] = []
    while remaining:
        ready = [
            name
            for name, table in remaining.items()
            if not any(
                fk.ref_table in remaining and fk.ref_table != name
                for fk in table.foreign_keys.values()
            )
        ]
        if not ready:
            ready = sorted(remaining)
        for name in sorted(ready):
            order.append(name)
            remaining.pop(name)
    return order


def _column_changes(
    table_name: str, before, after, out: list[str]
) -> None:
    """同一张表上列的增删改。"""
    before_columns = {column.name: column for column in before.columns}
    after_columns = {column.name: column for column in after.columns}
    for name in sorted(set(before_columns) - set(after_columns)):
        out.append(f"ALTER TABLE {table_name} DROP COLUMN {name}")
    for name in sorted(set(after_columns) - set(before_columns)):
        column = after_columns[name]
        if column.primary_key:
            out.append(
                f"{MANUAL_PREFIX}：{table_name}.{name} 是新增主键列，"
                "ALTER TABLE ADD COLUMN 不支持主键，请重建表或先加普通列再迁移数据"
            )
            continue
        out.append(f"ALTER TABLE {table_name} ADD COLUMN {column_def_sql(column)}")
    for name in sorted(set(before_columns) & set(after_columns)):
        old = before_columns[name]
        new = after_columns[name]
        if old.type.name != new.type.name:
            out.append(
                f"ALTER TABLE {table_name} ALTER COLUMN {name} TYPE {new.type.name}"
            )
            out.append(
                f"{REVIEW_PREFIX}：{table_name}.{name} 的类型转换可能"
                "需要 USING 表达式，请先在数据上验证"
            )
        if old.nullable != new.nullable:
            out.append(
                f"ALTER TABLE {table_name} ALTER COLUMN {name} "
                + ("SET NOT NULL" if not new.nullable else "DROP NOT NULL")
            )
        if old.default != new.default:
            if new.default is None:
                out.append(f"ALTER TABLE {table_name} ALTER COLUMN {name} DROP DEFAULT")
            else:
                out.append(
                    f"ALTER TABLE {table_name} ALTER COLUMN {name} "
                    f"SET DEFAULT {render_literal(new.default)}"
                )
        if old.primary_key != new.primary_key:
            out.append(
                f"{MANUAL_PREFIX}：{table_name}.{name} 的主键属性变化，"
                "不支持原地修改，请重建表"
            )


def _object_changes(table_name: str, before, after, out: list[str]) -> None:
    """同一张表上索引 / CHECK / 外键的增删改（先删后加）。"""
    # 删：外键 → CHECK → 索引
    for name in sorted(set(before.foreign_keys) - set(after.foreign_keys)):
        out.append(f"ALTER TABLE {table_name} DROP CONSTRAINT {name}")
    for name in sorted(set(before.checks) - set(after.checks)):
        out.append(f"ALTER TABLE {table_name} DROP CONSTRAINT {name}")
    for name in sorted(set(before.indexes) - set(after.indexes)):
        index = before.indexes[name]
        if index.constraint_kind:
            out.append(f"ALTER TABLE {table_name} DROP CONSTRAINT {name}")
        else:
            out.append(f"DROP INDEX {name}")
    # 改：同名但定义变了
    for name in sorted(set(before.indexes) & set(after.indexes)):
        old = before.indexes[name]
        new = after.indexes[name]
        if (
            tuple(old.columns) == tuple(new.columns)
            and bool(old.unique) == bool(new.unique)
            and (old.constraint_kind or "") == (new.constraint_kind or "")
        ):
            continue
        if old.constraint_kind:
            out.append(f"ALTER TABLE {table_name} DROP CONSTRAINT {name}")
        else:
            out.append(f"DROP INDEX {name}")
        if new.constraint_kind:
            constraint = _index_constraint_sql(table_name, new)
            if constraint:
                out.append(f"ALTER TABLE {table_name} ADD {constraint}")
            else:
                out.append(
                    f"{MANUAL_PREFIX}：{table_name}.{name} 变成主键约束，"
                    "不支持原地添加主键"
                )
        else:
            statement = create_index_sql(table_name, new)
            if statement:
                out.append(statement)
    for name in sorted(set(before.checks) & set(after.checks)):
        if before.checks[name].tokens != after.checks[name].tokens or (
            before.checks[name].validated != after.checks[name].validated
        ):
            out.append(f"ALTER TABLE {table_name} DROP CONSTRAINT {name}")
            out.append(f"ALTER TABLE {table_name} ADD {check_sql(name, after.checks[name])}")
    for name in sorted(set(before.foreign_keys) & set(after.foreign_keys)):
        old = before.foreign_keys[name]
        new = after.foreign_keys[name]
        if (
            tuple(old.columns) == tuple(new.columns)
            and old.ref_table == new.ref_table
            and tuple(old.ref_columns) == tuple(new.ref_columns)
            and old.on_delete == new.on_delete
            and old.on_update == new.on_update
            and old.match_type == new.match_type
            and bool(old.deferrable) == bool(new.deferrable)
            and bool(old.initially_deferred) == bool(new.initially_deferred)
            and bool(old.validated) == bool(new.validated)
        ):
            continue
        out.append(f"ALTER TABLE {table_name} DROP CONSTRAINT {name}")
        rendered = foreign_key_sql(name, new)
        if rendered:
            out.append(f"ALTER TABLE {table_name} ADD {rendered}")
        else:
            out.append(
                f"{MANUAL_PREFIX}：{table_name}.{name} 的外键带列级动作，"
                "请手写 ALTER TABLE"
            )
    # 加：索引 → CHECK → 外键
    for name in sorted(set(after.indexes) - set(before.indexes)):
        index = after.indexes[name]
        if index.constraint_kind:
            constraint = _index_constraint_sql(table_name, index)
            if constraint:
                out.append(f"ALTER TABLE {table_name} ADD {constraint}")
            else:
                out.append(
                    f"{MANUAL_PREFIX}：{table_name}.{name} 是新增主键约束，"
                    "不支持原地添加主键"
                )
        else:
            statement = create_index_sql(table_name, index)
            if statement:
                out.append(statement)
    for name in sorted(set(after.checks) - set(before.checks)):
        out.append(f"ALTER TABLE {table_name} ADD {check_sql(name, after.checks[name])}")
    for name in sorted(set(after.foreign_keys) - set(before.foreign_keys)):
        rendered = foreign_key_sql(name, after.foreign_keys[name])
        if rendered:
            out.append(f"ALTER TABLE {table_name} ADD {rendered}")
        else:
            out.append(
                f"{MANUAL_PREFIX}：{table_name}.{name} 的外键带列级动作，"
                "请手写 ALTER TABLE"
            )


def _view_sql(name: str, view: dict, *, or_replace: bool) -> str:
    prefix = "CREATE OR REPLACE VIEW" if or_replace else "CREATE VIEW"
    body = tokens_to_sql(view.get("tokens", []))
    return f"{prefix} {name} AS {body}"


def render_migration(
    base_tables: Iterable,
    base_views: Iterable[dict],
    target_tables: Iterable,
    target_views: Iterable[dict],
) -> list[str]:
    """生成从 base 版本迁移到 target 版本的语句序列（不含分号）。"""
    base = {table.name: table for table in base_tables}
    target = {table.name: table for table in target_tables}
    base_view_map = {str(view.get("name", "")).lower(): view for view in base_views}
    target_view_map = {str(view.get("name", "")).lower(): view for view in target_views}

    out: list[str] = []

    # 1) 先删视图：视图可能依赖即将被删/被改的表。
    for name in sorted(set(base_view_map) - set(target_view_map)):
        out.append(f"DROP VIEW {name}")

    # 2) 存量表上的对象与列变更。
    for name in sorted(set(base) & set(target)):
        _object_changes(name, base[name], target[name], out)
        _column_changes(name, base[name], target[name], out)

    # 3) 删表：子表先删。
    dropped = {name: base[name] for name in set(base) - set(target)}
    for name in _drop_order(dropped):
        out.append(f"DROP TABLE {name}")

    # 4) 建表：被引用表先建，随后补普通索引。
    created = {name: target[name] for name in set(target) - set(base)}
    for name in _create_order(created):
        out.append(create_table_sql(created[name]))
    for name in _create_order(created):
        for index_name in sorted(created[name].indexes):
            statement = create_index_sql(name, created[name].indexes[index_name])
            if statement:
                out.append(statement)

    # 5) 视图最后重建：新增用 CREATE VIEW，变更用 CREATE OR REPLACE VIEW。
    for name in sorted(set(target_view_map) - set(base_view_map)):
        out.append(_view_sql(name, target_view_map[name], or_replace=False))
    for name in sorted(set(target_view_map) & set(base_view_map)):
        before = base_view_map[name]
        after = target_view_map[name]
        if tokens_to_sql(before.get("tokens", [])) == tokens_to_sql(
            after.get("tokens", [])
        ) and list(before.get("columns", [])) == list(after.get("columns", [])):
            continue
        out.append(_view_sql(name, after, or_replace=True))

    return out
