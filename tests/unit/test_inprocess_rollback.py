"""整事务 ROLLBACK 的进程内 undo（并发 DML 逻辑回滚路径）。

页写不记物理原像，ROLLBACK 只能靠行级 undo 闭包真正撤回旧版本——
不撤的话中止版本一直挂在版本链上占空间，还要等重启恢复才回滚。
这里钉住三种 DML 的撤回结果与"回滚后重写同一行"的可重入性。
"""

from __future__ import annotations

import pytest

from lumendb.engine.database import Database


def _rows(db, sql, params=()):
    return [tuple(row) for row in db.execute(sql, list(params))[0].rows]


def test_rollback_insert_in_process(db):
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    db.execute_one("BEGIN")
    db.execute_one("INSERT INTO t VALUES (1, 10), (2, 20)")
    db.execute_one("ROLLBACK")
    assert _rows(db, "SELECT * FROM t") == []
    # 撤回后同一主键可重入：没有残留的中止版本占着唯一索引
    db.execute_one("INSERT INTO t VALUES (1, 99)")
    assert _rows(db, "SELECT * FROM t") == [(1, 99)]


def test_rollback_update_restores_old_values(db):
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    db.execute_one("INSERT INTO t VALUES (1, 10)")
    db.execute_one("BEGIN")
    db.execute_one("UPDATE t SET v = v + 100 WHERE id = 1")
    db.execute_one("ROLLBACK")
    assert _rows(db, "SELECT * FROM t") == [(1, 10)]


def test_rollback_delete_restores_rows(db):
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    db.execute_one("INSERT INTO t VALUES (1, 10), (2, 20)")
    db.execute_one("BEGIN")
    db.execute_one("DELETE FROM t WHERE id > 0")
    db.execute_one("ROLLBACK")
    assert _rows(db, "SELECT * FROM t") == [(1, 10), (2, 20)]


def test_rollback_mixed_dml_then_rewrite(db):
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    db.execute_one("INSERT INTO t VALUES (1, 1), (2, 2)")
    db.execute_one("BEGIN")
    db.execute_one("INSERT INTO t VALUES (3, 3)")
    db.execute_one("UPDATE t SET v = 5 WHERE id = 1")
    db.execute_one("DELETE FROM t WHERE id = 2")
    db.execute_one("ROLLBACK")
    assert _rows(db, "SELECT * FROM t ORDER BY id") == [(1, 1), (2, 2)]
    # 撤回的 INSERT（id=3）可重入；撤回的 UPDATE 留下的是活行（1,1），
    # 重写它走正常 UPDATE 路径
    db.execute_one("INSERT INTO t VALUES (3, 3)")
    db.execute_one("UPDATE t SET v = 7 WHERE id = 1")
    assert _rows(db, "SELECT * FROM t ORDER BY id") == [(1, 7), (2, 2), (3, 3)]


def test_rollback_with_secondary_index(db):
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    db.execute_one("CREATE INDEX idx ON t(v)")
    db.execute_one("BEGIN")
    db.execute_one("INSERT INTO t VALUES (1, 10)")
    db.execute_one("ROLLBACK")
    assert _rows(db, "SELECT * FROM t WHERE v = 10") == []
    db.execute_one("INSERT INTO t VALUES (2, 10)")
    assert _rows(db, "SELECT * FROM t WHERE v = 10") == [(2, 10)]


def test_rollback_after_ddl_restores_rows(db):
    """DDL 改过列序后回滚：行 undo 必须在目录 undo 之前跑。

    闭包按事务进行时的 schema 解码行；目录 undo 一恢复旧 schema，同一条
    记录按旧列序解码就错位（曾实测报"字符串截断"）。
    """
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT, note TEXT)")
    db.execute_one("INSERT INTO t VALUES (1, 10, 'a')")
    db.execute_one("BEGIN")
    db.execute_one("ALTER TABLE t DROP COLUMN note")
    db.execute_one("INSERT INTO t VALUES (2, 20)")
    db.execute_one("ROLLBACK")
    assert _rows(db, "SELECT * FROM t ORDER BY id") == [(1, 10, "a")]
    # 旧 schema 回来了，行也还在
    assert _rows(db, "SELECT note FROM t WHERE id = 1") == [("a",)]


def test_savepoint_rollback_after_ddl_restores_rows(db):
    """保存点路径同样要行 undo 先于目录 undo：DROP COLUMN 后插的行按
    新列序写，ROLLBACK TO 一旦先恢复旧 schema，行 undo 解码它就错位。"""
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT, note TEXT)")
    db.execute_one("INSERT INTO t VALUES (1, 10, 'a')")
    db.execute_one("BEGIN")
    db.execute_one("SAVEPOINT sp")
    db.execute_one("ALTER TABLE t DROP COLUMN note")
    db.execute_one("INSERT INTO t VALUES (2, 20)")
    db.execute_one("ROLLBACK TO sp")
    assert _rows(db, "SELECT * FROM t ORDER BY id") == [(1, 10, "a")]
    db.execute_one("COMMIT")


def test_commit_after_dml_clears_row_undo(db):
    """提交后行 undo 必须清空：闭包留着只占内存，也可能被误当未提交变更。"""
    db.execute_one("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
    db.execute_one("BEGIN")
    db.execute_one("INSERT INTO t VALUES (1, 10)")
    db.execute_one("COMMIT")
    assert _rows(db, "SELECT * FROM t") == [(1, 10)]
    # 提交后同一主键重写走正常路径（不与自己的中止版本冲突）
    db.execute_one("UPDATE t SET v = 20 WHERE id = 1")
    assert _rows(db, "SELECT * FROM t") == [(1, 20)]


@pytest.fixture
def db(tmp_path):
    db = Database(
        tmp_path / "inprocess_rollback",
        concurrent_dml=True,
        logical_savepoints=True,
    )
    yield db
    db.close()
