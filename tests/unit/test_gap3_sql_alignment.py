"""DuckDB 标量函数/ORDER BY 语义对齐（gap3 差分用例）。"""

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError, TypeMismatchError


def _check(sql: str, tmp_path):
    import duckdb

    expected = duckdb.sql(sql).fetchall()
    db = Database(tmp_path / "db")
    try:
        assert db.execute_one(sql).rows == expected
    finally:
        db.close()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT TRIM('  a  '), TRIM('xxaxxx', 'x'), LTRIM('xxax', 'x'), RTRIM('axxx', 'x')",
        "SELECT LTRIM('  a  '), RTRIM('  a  '), TRIM(NULL, 'x'), LTRIM('ax', NULL)",
        "SELECT LPAD('a', 4, '0'), RPAD('a', 4, '0'), LPAD('a', 4, 'xy'), RPAD('a', 4, 'xy')",
        "SELECT LPAD('abcdef', 3, 'x'), RPAD('abcdef', 3, 'x'), LPAD('a', -1, 'x'), LPAD(NULL, 4, 'x')",
        "SELECT LIST_FIRST([1, 2, 3]), LIST_LAST([1, 2, 3]), LIST_FIRST([NULL, 2, 3]), LIST_LAST([1, 2, NULL])",
        "SELECT LIST_ANY_VALUE([NULL, 2, 3]), LIST_ANY_VALUE([NULL]), LIST_ANY_VALUE([])",
        "SELECT LIST_SORT([3, 1, 2], 'DESC'), LIST_SORT([3, NULL, 1], 'DESC'), LIST_SORT([3, 1, 2], 'ASC')",
        "SELECT STRPOS('abcbc', 'b'), STRPOS('abc', 'z'), INSTR('abcbc', 'b')",
    ],
)
def test_duckdb_scalar_alignment(sql, tmp_path):
    _check(sql, tmp_path)


def test_pad_empty_fill_and_bad_sort_direction(tmp_path):
    db = Database(tmp_path / "db")
    try:
        with pytest.raises(TypeMismatchError, match="Insufficient padding"):
            db.execute_one("SELECT LPAD('a', 4, '')")
        with pytest.raises(TypeMismatchError):
            db.execute_one("SELECT LIST_SORT([3, 1], 'SIDEWAYS')")
    finally:
        db.close()


def test_order_by_non_integer_literal_rejected(tmp_path):
    db = Database(tmp_path / "db")
    try:
        db.execute_one("CREATE TABLE t (id INT)")
        db.execute_one("INSERT INTO t VALUES (1), (2)")
        with pytest.raises(BinderError, match="non-integer literal"):
            db.execute_one("SELECT id FROM t ORDER BY NULL, id")
        with pytest.raises(BinderError, match="non-integer literal"):
            db.execute_one("SELECT id FROM t ORDER BY 'x'")
        assert db.execute_one("SELECT id FROM t ORDER BY 1").rows == [(1,), (2,)]
    finally:
        db.close()
