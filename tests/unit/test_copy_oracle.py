"""COPY table TO/FROM CSV 的返回行数、文件内容与导入结果差分 oracle。"""
from __future__ import annotations

import tempfile
from pathlib import Path

import duckdb
import pytest

from lumendb.engine.database import Database

OPTIONS = [
    "",
    "(HEADER, DELIMITER ',')",
    "(HEADER, DELIMITER '|')",
    "(HEADER FALSE)",
    "(DELIMITER '|')",
]

SETUP = [
    "CREATE TABLE t(id INT, v VARCHAR(64))",
    "INSERT INTO t VALUES (1, 'a'), (2, NULL), (3, 'b,c')",
]


@pytest.mark.parametrize("opts", OPTIONS)
def test_copy_to_from_matches_duckdb(opts):
    """COPY 导出 CSV 内容、导入结果与影响行数都对齐 DuckDB。"""
    root = Path(tempfile.mkdtemp())
    duck = duckdb.connect(str(root / "duckdb"))
    lum = Database(root / "lumdb")
    try:
        for s in SETUP:
            duck.execute(s)
            lum.execute_one(s)
        duck_path = root / "duck.csv"
        lum_path = root / "lum.csv"
        to = f"COPY t TO '{duck_path}' {opts}"
        assert lum.execute_one(to.replace(str(duck_path), str(lum_path))).rows == (
            duck.execute(to).fetchall()
        )
        assert lum_path.read_text(encoding="utf-8") == duck_path.read_text(
            encoding="utf-8"
        )
        duck.execute("CREATE TABLE u(id INT, v VARCHAR(64))")
        lum.execute_one("CREATE TABLE u(id INT, v VARCHAR(64))")
        frm = f"COPY u FROM '{duck_path}' {opts}"
        assert lum.execute_one(frm.replace(str(duck_path), str(lum_path))).rows == (
            duck.execute(frm).fetchall()
        )
        assert lum.execute_one("SELECT * FROM u ORDER BY id").rows == duck.execute(
            "SELECT * FROM u ORDER BY id"
        ).fetchall()
    finally:
        duck.close()
