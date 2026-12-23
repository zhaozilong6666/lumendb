"""FROM read_csv('file.csv') 表函数：类型推断、NULL、JOIN 与错误路径。"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database
from lumendb.errors import BinderError, NotSupportedError


@pytest.fixture
def csv_path(tmp_path):
    path = tmp_path / "people.csv"
    path.write_text(
        "id,name,score,note\n"
        "1,Alice,9.5,ok\n"
        "2,Bob,,hi\n"
        "3,Carol,7.25,\n",
        encoding="utf-8",
    )
    return path


def _db(tmp_path) -> Database:
    return Database(tmp_path / "csvdb")


def test_read_csv_basic_and_types(tmp_path, csv_path):
    db = _db(tmp_path)
    try:
        assert db.execute_one(
            f"SELECT id, name, score, note FROM read_csv('{csv_path.as_posix()}') "
            "ORDER BY id"
        ).rows == [
            (1, "Alice", 9.5, "ok"),
            (2, "Bob", None, "hi"),
            (3, "Carol", 7.25, None),
        ]
        assert db.execute_one(
            f"SELECT SUM(id), AVG(score), COUNT(*) FROM read_csv('{csv_path.as_posix()}')"
        ).rows == [(6, 8.375, 3)]
    finally:
        db.close()


def test_read_csv_alias_and_column_aliases(tmp_path, csv_path):
    db = _db(tmp_path)
    try:
        assert db.execute_one(
            f"SELECT p.uid, p.score FROM read_csv('{csv_path.as_posix()}') "
            "AS p (uid, label, score, note) WHERE p.uid = 2"
        ).rows == [(2, None)]
    finally:
        db.close()


def test_read_csv_join_with_base_table(tmp_path, csv_path):
    db = _db(tmp_path)
    try:
        db.execute_one("CREATE TABLE bonus (id INT PRIMARY KEY, b INT)")
        db.execute_one("INSERT INTO bonus VALUES (1, 10), (3, 30)")
        assert db.execute_one(
            f"SELECT c.name, c.score + b.b FROM read_csv('{csv_path.as_posix()}') c "
            "JOIN bonus b ON c.id = b.id ORDER BY c.id"
        ).rows == [("Alice", 19.5), ("Carol", 37.25)]
    finally:
        db.close()


def test_read_csv_all_null_column_and_int_inference(tmp_path):
    path = tmp_path / "ints.csv"
    path.write_text("a,b\n1,\n2,\n", encoding="utf-8")
    db = _db(tmp_path)
    try:
        assert db.execute_one(
            f"SELECT SUM(a), COUNT(b) FROM read_csv('{path.as_posix()}')"
        ).rows == [(3, 0)]
    finally:
        db.close()


def test_read_csv_errors(tmp_path, csv_path):
    db = _db(tmp_path)
    try:
        with pytest.raises(BinderError):
            db.execute_one("SELECT * FROM read_csv('no_such_file.csv')")
        with pytest.raises(NotSupportedError):
            db.execute_one(
                f"SELECT * FROM read_csv('{csv_path.as_posix()}') "
                "AS OF SYSTEM TIME LSN 1"
            )
        bad = tmp_path / "ragged.csv"
        bad.write_text("a,b\n1,2,3\n", encoding="utf-8")
        with pytest.raises(BinderError):
            db.execute_one(f"SELECT * FROM read_csv('{bad.as_posix()}')")
    finally:
        db.close()
