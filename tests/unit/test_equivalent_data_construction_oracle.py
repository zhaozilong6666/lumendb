"""等价数据构造（Equivalent Data Construction）oracle。

文献依据：Deng, W., Liang, J., Wu, Z., Fu, J., Jiang, Y. (2025).
*Detecting Logic Bugs in DBMSs via Equivalent Data Construction*.
Proc. ACM Manag. Data (PACMMOD) 3(6), Article 314 (SIGMOD 2026).
doi:10.1145/3769779。

判据：把 SQL 数据操作表达式替换为「独立 Python 精确求值器预先算好、落进
等价表列」的结果值后，基查询与变换查询必须逐行等价（值、行序、错误类型）。
与查询结构层等价改写不同，本 oracle 作用于**数据层**，专门暴露隐式类型
提升、溢出与精度损失等表达式实现缺陷。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database

# 表达式族：(名称, SQL 表达式, 等价列类型, 等价列名, 需要的列)
EXPRS = (
    ("add", "a + b", "BIGINT", "e_add", ("a", "b")),
    ("sub", "a - b", "BIGINT", "e_sub", ("a", "b")),
    ("mul", "a * b", "BIGINT", "e_mul", ("a", "b")),
    ("mod", "a % b", "BIGINT", "e_mod", ("a", "b")),
    ("div", "a / b", "FLOAT", "e_div", ("a", "b")),
    ("add_float", "a + f", "FLOAT", "e_addf", ("a", "f")),
    ("cast_add", "CAST(a AS FLOAT) + f", "FLOAT", "e_cast_add", ("a", "f")),
    ("concat", "s || CAST(a AS TEXT)", "TEXT", "e_concat", ("s", "a")),
    ("substr", "SUBSTR(s, 2, 3)", "TEXT", "e_substr", ("s",)),
    ("upper", "UPPER(s)", "TEXT", "e_upper", ("s",)),
    ("trim", "TRIM(s)", "TEXT", "e_trim", ("s",)),
    ("coalesce", "COALESCE(a, b)", "BIGINT", "e_coalesce", ("a", "b")),
)


def eval_expr(name: str, row: dict) -> object:
    """独立参照求值器：按 LumenDB 精确数值/字符串语义计算表达式值。"""
    a, b, f, s = row["a"], row["b"], row["f"], row["s"]
    if name == "add":
        return None if a is None or b is None else a + b
    if name == "sub":
        return None if a is None or b is None else a - b
    if name == "mul":
        return None if a is None or b is None else a * b
    if name == "mod":
        if a is None or b is None or b == 0:
            return None
        # SQL 截断除法的余数符号跟随被除数（与 PostgreSQL 一致）
        r = abs(a) % abs(b)
        return -r if a < 0 else r
    if name == "div":
        if a is None or b is None or b == 0:
            return None
        return float(a / b)
    if name == "add_float":
        return None if a is None or f is None else float(a) + float(f)
    if name == "cast_add":
        return None if a is None or f is None else float(a) + float(f)
    if name == "concat":
        return None if s is None or a is None else str(s) + str(a)
    if name == "substr":
        return None if s is None else s[1:4]
    if name == "upper":
        return None if s is None else s.upper()
    if name == "trim":
        return None if s is None else s.strip()
    if name == "coalesce":
        return a if a is not None else b
    raise AssertionError(name)


DATASETS = {
    "clean": [
        (1, 10, 1.5, "  abcd  "),
        (2, 3, 2.25, "xyz"),
        (3, -7, -0.5, "hello"),
    ],
    "nulls": [
        (1, None, 1.5, "ab"),
        (2, 5, None, None),
        (None, 3, 0.5, "  "),
        (4, 2, 1.0, "q"),
    ],
    "boundary": [
        (2147483647, 1, 0.5, "a"),
        (9007199254740993, 3, 1.25, "0123456789"),
        (-(2**53) - 1, -3, -0.25, "Z"),
        (0, 7, 2.0, "  trim  "),
    ],
}


def _coerce_for_column(value: object, col_type: str) -> object:
    if value is None:
        return None
    if col_type == "FLOAT":
        return float(value)
    return value


def _setup(db: Database, rows: list[tuple]) -> None:
    db.execute_one("CREATE TABLE base (id INT, a BIGINT, b BIGINT, f FLOAT, s VARCHAR(64))")
    equiv_cols = ", ".join(f"{c} {t}" for _, _, t, c, _ in EXPRS)
    db.execute_one(
        f"CREATE TABLE equiv (id INT, a BIGINT, b BIGINT, f FLOAT, s VARCHAR(64), {equiv_cols})"
    )
    for idx, (a, b, f, s) in enumerate(rows, 1):
        row = {"a": a, "b": b, "f": f, "s": s}
        extras = [
            _coerce_for_column(eval_expr(name, row), col_type)
            for name, _, col_type, _, _ in EXPRS
        ]
        base_vals = ", ".join(_sql_lit(v) for v in (idx, a, b, f, s))
        equiv_vals = ", ".join(_sql_lit(v) for v in (idx, a, b, f, s, *extras))
        db.execute_one(f"INSERT INTO base VALUES ({base_vals})")
        db.execute_one(f"INSERT INTO equiv VALUES ({equiv_vals})")


def _sql_lit(v: object) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    return repr(v)


def _query(db: Database, sql: str):
    try:
        return ("ok", db.execute_one(sql).rows)
    except Exception as exc:  # noqa: BLE001 — 错误类型也属于 oracle 比对对象
        return ("err", type(exc).__name__)


@pytest.mark.parametrize("dataset", sorted(DATASETS))
def test_equivalent_data_construction(tmp_path, dataset):
    """每个表达式族在投影和过滤两种形状下与预计算等价列逐行一致。"""
    db = Database(tmp_path / "db")
    _setup(db, DATASETS[dataset])
    for name, sql_expr, _, col, _ in EXPRS:
        for shape in ("project", "filter"):
            if shape == "project":
                base_sql = f"SELECT {sql_expr} FROM base ORDER BY id"
                equiv_sql = f"SELECT {col} FROM equiv ORDER BY id"
            else:
                base_sql = f"SELECT id FROM base WHERE ({sql_expr}) > 10 ORDER BY id"
                equiv_sql = f"SELECT id FROM equiv WHERE {col} > 10 ORDER BY id"
            base = _query(db, base_sql)
            equiv = _query(db, equiv_sql)
            assert base == equiv, (
                f"[{dataset}/{name}/{shape}] {base_sql} vs {equiv_sql}: {base} != {equiv}"
            )
    db.close()


@pytest.mark.parametrize("name,sql_expr,col_type,col,needed", EXPRS)
def test_negative_controls_corrupted_precomputed_column(tmp_path, name, sql_expr, col_type, col, needed):
    """负向对照：破坏预计算列（精度截断/回绕/置空）后判据必须检出分歧。"""
    db = Database(tmp_path / "db")
    rows = DATASETS["clean"]
    _setup(db, rows)
    # 篡改第一条记录的预计算值，保证 oracle 能捕获数据层不等价
    corrupt = "NULL" if col_type == "FLOAT" else ("'corrupt'" if col_type == "TEXT" else "-999999999")
    db.execute_one(f"UPDATE equiv SET {col} = {corrupt} WHERE id = 1")
    base = _query(db, f"SELECT {sql_expr} FROM base ORDER BY id")
    equiv = _query(db, f"SELECT {col} FROM equiv ORDER BY id")
    assert base != equiv, f"[{name}] 负向对照未检出预计算列损坏"
    db.close()
