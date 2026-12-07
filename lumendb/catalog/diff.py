"""两个 catalog 版本之间的 schema 差异。

只比 DDL 形状：``root_page`` / ``last_page`` / ``row_count_hint`` /
``column_stats`` / ``stats_rows`` 这些字段会被 ANALYZE、TRUNCATE、REINDEX
原地改写，它们变了不算 schema 变化（版本链本身也只在形状变化时才前进）。
这里把所有比较都收敛成「签名字符串」，签名不同才报 ``changed``，签名里
只放 DDL 语义字段，天然把易变字段排除在外。

输出是扁平的 ``(object_kind, object_name, change, detail)``，按
「表 → 列 → 索引 → CHECK → 外键 → 视图」加名字排序，结果稳定可 diff。
"""

from __future__ import annotations

from typing import Iterable, Optional

#: 差异行的固定列顺序，executor 直接按这个顺序装 Result。
DIFF_COLUMNS = ("object_kind", "object_name", "change", "detail")

_KIND_ORDER = {
    "table": 0,
    "column": 1,
    "index": 2,
    "check": 3,
    "foreign_key": 4,
    "view": 5,
}


def column_signature(column) -> str:
    """列的 DDL 签名：类型 + 非空 + 主键 + 默认值。"""
    parts = [str(column.type.name)]
    if not column.nullable:
        parts.append("NOT NULL")
    if column.primary_key:
        parts.append("PRIMARY KEY")
    if column.default is not None:
        parts.append(f"DEFAULT {column.default}")
    return " ".join(parts)


def index_signature(index) -> str:
    """索引签名：列序 + 唯一性 + 约束来源；``root_page`` 不参与。"""
    columns = ", ".join(index.columns)
    parts = [f"({columns})"]
    if index.unique:
        parts.append("UNIQUE")
    if index.constraint_kind:
        parts.append(str(index.constraint_kind))
    if index.deferrable:
        parts.append("DEFERRABLE")
    if index.initially_deferred:
        parts.append("INITIALLY DEFERRED")
    return " ".join(parts)


def check_signature(check) -> str:
    """CHECK 签名：token 文本 + 是否已校验。"""
    text = " ".join(value for _kind, value in check.tokens)
    return f"{text} VALIDATED" if check.validated else text


def foreign_key_signature(fk) -> str:
    """外键签名：列、引用、动作与延迟属性。"""
    columns = ", ".join(fk.columns)
    ref_columns = ", ".join(fk.ref_columns)
    parts = [
        f"({columns}) REFERENCES {fk.ref_table} ({ref_columns})",
        f"ON DELETE {fk.on_delete}",
        f"ON UPDATE {fk.on_update}",
    ]
    if fk.on_delete_columns:
        parts.append(f"ON DELETE COLUMNS ({', '.join(fk.on_delete_columns)})")
    if fk.on_update_columns:
        parts.append(f"ON UPDATE COLUMNS ({', '.join(fk.on_update_columns)})")
    if fk.match_type != "SIMPLE":
        parts.append(f"MATCH {fk.match_type}")
    if fk.deferrable:
        parts.append("DEFERRABLE")
    if fk.initially_deferred:
        parts.append("INITIALLY DEFERRED")
    if not fk.validated:
        parts.append("NOT VALIDATED")
    return " ".join(parts)


def view_signature(view: dict) -> str:
    """视图签名：定义 token + 输出列 + 依赖。"""
    tokens = " ".join(value for _kind, value in view.get("tokens", []))
    columns = ", ".join(view.get("columns", []))
    dependencies = ", ".join(view.get("dependencies", []))
    return f"{tokens} | columns: {columns} | depends: {dependencies}"


def _table_summary(table) -> str:
    columns = ", ".join(f"{c.name} {column_signature(c)}" for c in table.columns)
    return f"columns: {columns}"


def _diff_named(
    kind: str,
    table_name: str,
    base: dict,
    target: dict,
    rows: list[tuple[str, str, str, str]],
) -> None:
    """比较同一张表里的一类命名对象（列/索引/CHECK/外键）。"""
    for name in sorted(set(base) | set(target)):
        before: Optional[str] = base.get(name)
        after: Optional[str] = target.get(name)
        qualified = f"{table_name}.{name}"
        if before is None:
            rows.append((kind, qualified, "added", after or ""))
        elif after is None:
            rows.append((kind, qualified, "removed", before))
        elif before != after:
            rows.append((kind, qualified, "changed", f"{before} -> {after}"))


def diff_tables(
    base_tables: Iterable, target_tables: Iterable
) -> list[tuple[str, str, str, str]]:
    """比较两版表定义，返回差异行。"""
    base = {table.name: table for table in base_tables}
    target = {table.name: table for table in target_tables}
    rows: list[tuple[str, str, str, str]] = []
    for name in sorted(set(base) | set(target)):
        before = base.get(name)
        after = target.get(name)
        if before is None:
            rows.append(("table", name, "added", _table_summary(after)))
            continue
        if after is None:
            rows.append(("table", name, "removed", _table_summary(before)))
            continue
        _diff_named(
            "column",
            name,
            {c.name: column_signature(c) for c in before.columns},
            {c.name: column_signature(c) for c in after.columns},
            rows,
        )
        _diff_named(
            "index",
            name,
            {key: index_signature(value) for key, value in before.indexes.items()},
            {key: index_signature(value) for key, value in after.indexes.items()},
            rows,
        )
        _diff_named(
            "check",
            name,
            {key: check_signature(value) for key, value in before.checks.items()},
            {key: check_signature(value) for key, value in after.checks.items()},
            rows,
        )
        _diff_named(
            "foreign_key",
            name,
            {key: foreign_key_signature(value) for key, value in before.foreign_keys.items()},
            {key: foreign_key_signature(value) for key, value in after.foreign_keys.items()},
            rows,
        )
    return rows


def diff_views(
    base_views: Iterable[dict], target_views: Iterable[dict]
) -> list[tuple[str, str, str, str]]:
    """比较两版视图定义，返回差异行。"""
    base = {str(view.get("name", "")).lower(): view for view in base_views}
    target = {str(view.get("name", "")).lower(): view for view in target_views}
    rows: list[tuple[str, str, str, str]] = []
    for name in sorted(set(base) | set(target)):
        before = base.get(name)
        after = target.get(name)
        if before is None:
            rows.append(("view", name, "added", view_signature(after or {})))
        elif after is None:
            rows.append(("view", name, "removed", view_signature(before)))
        else:
            before_sig = view_signature(before)
            after_sig = view_signature(after)
            if before_sig != after_sig:
                rows.append(("view", name, "changed", f"{before_sig} -> {after_sig}"))
    return rows


def diff_catalogs(
    base_tables: Iterable,
    base_views: Iterable[dict],
    target_tables: Iterable,
    target_views: Iterable[dict],
) -> list[tuple[str, str, str, str]]:
    """两版目录的完整差异，按「对象类别 + 名字」稳定排序。"""
    rows = diff_tables(base_tables, target_tables) + diff_views(base_views, target_views)
    rows.sort(key=lambda row: (_KIND_ORDER.get(row[0], 99), row[1], row[2]))
    return rows
