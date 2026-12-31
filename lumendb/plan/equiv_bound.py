"""Few Rows Tell Them Apart：混合 set/bag 语义等价的有界完备判定。

文献依据：Cohen, S. (2026). *Few Rows Tell Them Apart: Equivalence of
Queries Mixing Set and Bag Semantics*. arXiv:2609.09978v1。

核心定理（无约束 schema、关系合取查询、combined semantics）：
- Thm 7 反例界：不等价查询已在某数据库上分歧，且
  ``|D| ≤ 2^w · max(|Q|,|Q'|)``，每关系
  ``size(p,D) ≤ 2^{w_p} · max(sj(Q,p), sj(Q',p))``；
  ``w`` 只统计查询实际读出的多重集列宽，``sj(p)`` 是谓词自连接规模。
- Prop 5 + Alon 组合零点定理：分离点落在 ``{1,2}^m`` 角点族
  ``D_a[Q]``（每个多重集变量域大小 1 或 2）上，因此枚举两族角点
  即可把「抽样无差异」升级为「B 内完备等价判定」。
- Lemma 9（折叠）：双方都未观察的属性可合并为一列，保持等价性
  与每关系规模——本模块把未观察列合并成每个别名一个共享变量，
  无 schema 时自动追加一个合并列。

片段之外（聚合、GROUP BY、非等值比较、外连接、子查询、UNION、
LIMIT 等）一律返回 ``equivalent=None``（fail-closed，拒绝伪完备）。
"""

from __future__ import annotations

import itertools
import re
import uuid
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional

from lumendb.sql.ast import BinaryOp, ColumnRef, Literal, Query, Select
from lumendb.sql.parser import parse_sql

__all__ = [
    "CombinedQuery",
    "RefuteResult",
    "bounded_refute",
    "corner_databases",
    "multiset_width",
    "padded_pair",
    "parse_combined_query",
    "witness_bound",
]

# 无 schema 时自动追加的合并列名：双方 SQL 都不会引用它，代表该关系
# 全部未观察属性（Lemma 9 折叠）。
_MERGED = "zz_unobserved_merged"

# term：str = 变量名；("const", value) = 常量。


@dataclass(frozen=True)
class CombinedQuery:
    """combined semantics 合取查询：原子、头项与多重集变量。"""

    #: (relation, alias, cols, terms)；cols[i] 是 terms[i] 对应的列名。
    atoms: tuple[tuple[str, str, tuple[str, ...], tuple], ...]
    head: tuple
    multiset: frozenset[str]
    distinct: bool = False


@dataclass(frozen=True)
class RefuteResult:
    """有界判定结果；``equivalent=None`` 表示片段外或超出容量。"""

    equivalent: Optional[bool]
    bound: Optional[int]
    checked: int
    witness_db: Optional[dict]
    witness_family: Optional[str]
    reason: Optional[str]


class _Unsupported(Exception):
    pass


def _flatten_and(expr) -> list:
    if expr is None:
        return []
    out = []
    stack = [expr]
    while stack:
        node = stack.pop()
        if isinstance(node, BinaryOp) and node.op.upper() == "AND":
            stack.append(node.left)
            stack.append(node.right)
        else:
            out.append(node)
    return out


def _collect_tables(select) -> list[tuple[str, str]]:
    """展开 FROM：仅内连接 ON 的扁平表列表，返回 ((relation, alias) 列表, ON 条件列表)。"""
    tables: list[tuple[str, str]] = []
    on_exprs = []

    def visit(ref) -> None:
        if (
            ref.csv_path
            or ref.as_of_lsn
            or ref.as_of_time
            or ref.valid_time_as_of
            or ref.valid_time_from
            or ref.valid_time_to
        ):
            raise _Unsupported("FROM 含表函数 / 时间旅行")
        for j in ref.joins:
            if j.kind != "INNER" or j.using_cols or j.natural or j.on is None:
                raise _Unsupported("仅支持 INNER JOIN ... ON")
            on_exprs.append(j.on)
            visit(j.table)
        tables.append((ref.name.lower(), (ref.alias or ref.name).lower()))

    for ref in select.from_:
        visit(ref)
    aliases = [a for _r, a in tables]
    if len(set(aliases)) != len(aliases):
        raise _Unsupported("别名重复")
    return tables, on_exprs


def parse_combined_query(sql: str) -> Optional[CombinedQuery]:
    """把片段内的 SELECT 解析成 combined semantics 查询；否则 None。"""
    try:
        # 解析器会把 FROM (SELECT ...) 折叠成以其别名为名的普通表，
        # 丢失内层语义——片段必须先拒绝任何括号子查询 / VALUES 数据源。
        if _FROM_PAREN.search(sql):
            return None
        return _parse_combined_query(sql)
    except Exception:
        return None


def _parse_combined_query(sql: str) -> CombinedQuery:
    stmts = parse_sql(sql)
    if len(stmts) != 1 or not isinstance(stmts[0], Query):
        raise _Unsupported("非单条查询")
    q = stmts[0]
    if q.ctes or q.recursive:
        raise _Unsupported("含 CTE")
    sel = q.select
    if not isinstance(sel, Select):
        raise _Unsupported("复合查询")
    if (
        sel.group_by
        or sel.having
        or sel.order_by
        or sel.limit is not None
        or sel.offset is not None
        or sel.distinct_on
        or sel.with_ties
        or sel.windows
        or sel.qualify
        or sel.group_by_all
        or sel.order_by_all
    ):
        return None
    try:
        tables, on_exprs = _collect_tables(sel)
    except _Unsupported:
        return None
    if not tables or not sel.items:
        return None

    # ---- 收集列引用：SELECT 项必须为纯列 ----
    head_refs: list[ColumnRef] = []
    for item in sel.items:
        if item.alias or not isinstance(item.expr, ColumnRef):
            return None
        head_refs.append(item.expr)
    cond_refs: list[ColumnRef] = []
    pins: list[tuple[ColumnRef, Literal]] = []
    conds = _flatten_and(sel.where)
    for on in on_exprs:
        conds.extend(_flatten_and(on))
    for cond in conds:
        if not isinstance(cond, BinaryOp) or cond.op != "=":
            return None
        left, right = cond.left, cond.right
        if isinstance(left, ColumnRef) and isinstance(right, ColumnRef):
            cond_refs.extend((left, right))
        elif isinstance(left, ColumnRef) and isinstance(right, Literal):
            if not isinstance(right.value, (str, int)) or isinstance(right.value, bool):
                return None
            pins.append((left, right))
        elif isinstance(left, Literal) and isinstance(right, ColumnRef):
            if not isinstance(left.value, (str, int)) or isinstance(left.value, bool):
                return None
            pins.append((right, left))
        else:
            return None

    aliases = [a for _r, a in tables]
    alias_set = set(aliases)

    def key_of(ref: ColumnRef) -> Optional[tuple[str, str]]:
        name = ref.name.lower()
        if ref.table is not None:
            alias = ref.table.lower()
            return (alias, name) if alias in alias_set else None
        if len(aliases) == 1:
            return (aliases[0], name)
        # 多表：未限定列必须恰好落在一个已限定引用过的别名上
        cands = [a for a in aliases if name in qualified_by_alias.get(a, ())]
        return (cands[0], name) if len(cands) == 1 else None

    _qualified_cols = {
        (ref.table.lower(), ref.name.lower())
        for ref in list(head_refs) + cond_refs
        if ref.table is not None
    }
    qualified_by_alias: dict[str, set[str]] = {}
    for a, c in _qualified_cols:
        qualified_by_alias.setdefault(a, set()).add(c)

    all_refs = list(head_refs) + cond_refs + [c for c, _v in pins]
    keys: list[tuple[str, str]] = []
    for ref in all_refs:
        k = key_of(ref)
        if k is None:
            return None
        keys.append(k)

    # ---- 并查集统一等值连接变量 ----
    parent: dict[tuple[str, str], tuple[str, str]] = {}

    def find(k):
        parent.setdefault(k, k)
        while parent[k] != k:
            parent[k] = parent[parent[k]]
            k = parent[k]
        return k

    base = len(head_refs)
    for i in range(base, base + len(cond_refs), 2):
        a, b = find(keys[i]), find(keys[i + 1])
        if a != b:
            parent[b] = a

    consts: dict[tuple[str, str], object] = {}
    for ref, lit in pins:
        k = find(key_of(ref))
        if k in consts and consts[k][1] != lit.value:
            return None  # 同一变量被钉到不同常量：矛盾
        consts[k] = ("const", lit.value)

    # ---- 每关系的列集合（本查询引用到的）----
    rel_of = {alias: rel for rel, alias in tables}
    query_cols: dict[str, set[str]] = {}
    for alias, col in keys:
        rel = rel_of[alias]
        query_cols.setdefault(rel, set()).add(col)

    atoms = []
    for rel, alias in tables:
        cols = sorted(query_cols.get(rel, ())) or [_MERGED]
        terms = []
        for col in cols:
            k = find((alias, col))
            terms.append(consts[k] if k in consts else f"{k[0]}.{k[1]}")
        atoms.append((rel, alias, tuple(cols), tuple(terms)))
    atoms_tuple = tuple(atoms)

    head_terms = []
    for ref in head_refs:
        k = find(key_of(ref))
        head_terms.append(consts[k] if k in consts else f"{k[0]}.{k[1]}")

    all_vars = {t for _r, _a, _c, terms in atoms_tuple for t in terms if isinstance(t, str)}
    head_vars = {t for t in head_terms if isinstance(t, str)}
    multiset = frozenset(all_vars - head_vars) if not sel.distinct else frozenset()
    return CombinedQuery(
        atoms=atoms_tuple, head=tuple(head_terms), multiset=multiset, distinct=sel.distinct
    )


_FROM_PAREN = re.compile(r"\b(?:from|join)\s*\(", re.IGNORECASE)


def padded_pair(qa: CombinedQuery, qb: CombinedQuery, schema=None):
    """把一对查询补齐到共享 schema（含未观察属性折叠列）。"""
    observed: dict[str, set[str]] = {}
    for q in (qa, qb):
        for rel, _alias, cols, _terms in q.atoms:
            observed.setdefault(rel, set()).update(cols)
    columns: dict[str, list[str]] = {}
    for rel in sorted(observed):
        cols = set(observed[rel])
        if schema and rel in schema:
            cols.update(c.lower() for c in schema[rel])
        else:
            cols.add(_MERGED)
        columns[rel] = sorted(cols)
    return _pad(qa, columns), _pad(qb, columns), columns


def _pad(q: CombinedQuery, columns: dict[str, list[str]]) -> CombinedQuery:
    atoms = []
    for rel, alias, cols, terms in q.atoms:
        binding = dict(zip(cols, terms))
        merged = f"~{alias}~{_MERGED}"
        new_terms = tuple(binding.get(c, merged) for c in columns[rel])
        atoms.append((rel, alias, tuple(columns[rel]), new_terms))
    all_vars = {t for _r, _a, _c, ts in atoms for t in ts if isinstance(t, str)}
    head_vars = {t for t in q.head if isinstance(t, str)}
    multiset = frozenset(all_vars - head_vars) if not q.distinct else frozenset()
    return CombinedQuery(atoms=tuple(atoms), head=q.head, multiset=multiset)


def _m_count(q: CombinedQuery, terms) -> int:
    return len({t for t in terms if isinstance(t, str) and t in q.multiset})


def multiset_width(q: CombinedQuery) -> int:
    """多重集宽度 w(Q)：原子携带的不同多重集变量数的最大值。"""
    return max((_m_count(q, terms) for _r, _a, _c, terms in q.atoms), default=0)


def witness_bound(pa: CombinedQuery, pb: CombinedQuery):
    """Thm 7 界：返回 (w, total, per_rel)；per_rel[rel] = 2^{w_p}·max(sj)。"""
    rels = sorted({rel for q in (pa, pb) for rel, _a, _c, _t in q.atoms})
    per_rel: dict[str, int] = {}
    for rel in rels:
        counts_a = [(r, terms) for r, _a, _c, terms in pa.atoms if r == rel]
        counts_b = [(r, terms) for r, _a, _c, terms in pb.atoms if r == rel]
        wp = max([_m_count(pa, t) for _r, t in counts_a] + [_m_count(pb, t) for _r, t in counts_b], default=0)
        sj = max(len(counts_a), len(counts_b))
        per_rel[rel] = (1 << wp) * sj
    w = max(
        [_m_count(pa, t) for _r, _a, _c, t in pa.atoms]
        + [_m_count(pb, t) for _r, _a, _c, t in pb.atoms],
        default=0,
    )
    total = (1 << w) * max(len(pa.atoms), len(pb.atoms))
    return w, total, per_rel


def corner_databases(q: CombinedQuery, columns: dict[str, list[str]]):
    """枚举 {1,2}^m 角点族 D_a[Q]：产出 {relation: [行]}。"""
    ms = sorted(q.multiset)
    all_vars = {t for _r, _a, _c, terms in q.atoms for t in terms if isinstance(t, str)}
    fixed = {v: [f"s#{v}"] for v in all_vars - q.multiset}
    for bits in itertools.product((1, 2), repeat=len(ms)):
        dom = dict(fixed)
        for v, b in zip(ms, bits):
            dom[v] = [f"m#{v}#1"] if b == 1 else [f"m#{v}#1", f"m#{v}#2"]
        db: dict[str, set] = {}
        for rel, _alias, _cols, terms in q.atoms:
            var_terms = [t for t in terms if isinstance(t, str)]
            rows = db.setdefault(rel, set())
            for values in itertools.product(*(dom[t] for t in var_terms)):
                binding = dict(zip(var_terms, values))
                rows.add(tuple(binding[t] if isinstance(t, str) else t[1] for t in terms))
        yield {rel: sorted(rows) for rel, rows in db.items()}


def _database_for(corner, columns, root, idx: int):
    from lumendb.engine.database import Database

    db = Database(Path(root) / f"corner_{idx:04d}")
    for rel in sorted(columns):
        cols = columns[rel]
        db.execute_one(
            f"CREATE TABLE {rel} ({', '.join(f'{c} TEXT' for c in cols)})"
        )
        for row in corner.get(rel, ()):
            values = ", ".join(Literal(v).render() for v in row)
            db.execute_one(f"INSERT INTO {rel} VALUES ({values})")
    return db


def _run_rows(db, sql: str) -> list[tuple]:
    return [tuple(r) for r in db.execute_one(sql).rows]


def bounded_refute(
    sql_a: str,
    sql_b: str,
    *,
    workdir,
    schema=None,
    max_corners: int = 256,
) -> RefuteResult:
    """枚举两族角点并比对 bag 结果；片段外 / 超限时 equivalent=None。"""
    run_root = Path(workdir) / f"run_{uuid.uuid4().hex[:12]}"
    run_root.mkdir(parents=True, exist_ok=True)
    qa = parse_combined_query(sql_a)
    qb = parse_combined_query(sql_b)
    if qa is None or qb is None:
        return RefuteResult(None, None, 0, None, None, "fragment-unsupported")
    pa, pb, columns = padded_pair(qa, qb, schema)
    _w, total, per_rel = witness_bound(pa, pb)
    corners = [("A", c) for c in corner_databases(pa, columns)]
    corners += [("B", c) for c in corner_databases(pb, columns)]
    if len(corners) > max_corners:
        return RefuteResult(None, total, 0, None, None, "too-many-corners")
    checked = 0
    for family, corner in corners:
        for rel, rows in corner.items():
            if len(rows) > per_rel.get(rel, 0):
                return RefuteResult(None, total, checked, None, None, "lemma6-violated")
        db = _database_for(corner, columns, run_root, checked)
        rows_a = _run_rows(db, sql_a)
        rows_b = _run_rows(db, sql_b)
        checked += 1
        if Counter(rows_a) != Counter(rows_b):
            return RefuteResult(False, total, checked, corner, family, None)
    return RefuteResult(True, total, checked, None, None, None)
