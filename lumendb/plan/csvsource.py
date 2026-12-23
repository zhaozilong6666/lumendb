"""FROM read_csv('file.csv') 的 CSV 数据源：按表头推断 INT/FLOAT/VARCHAR。"""

from __future__ import annotations

import csv
import re
from pathlib import Path
from typing import Optional

from lumendb.datatypes import DataType, TypeSpec
from lumendb.errors import BinderError

_INT_RE = re.compile(r"^[+-]?\d+$")
_FLOAT_RE = re.compile(r"^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$")


def _infer(values: list[str]) -> TypeSpec:
    """空串视作 NULL；全整型 → INT，全数值 → FLOAT，否则 VARCHAR。"""
    non_null = [v for v in values if v != ""]
    if non_null and all(_INT_RE.match(v) for v in non_null):
        return TypeSpec(DataType.INT)
    if non_null and all(_FLOAT_RE.match(v) for v in non_null):
        return TypeSpec(DataType.FLOAT)
    return TypeSpec(DataType.TEXT)


def load_csv(path: str) -> tuple[list[tuple[str, TypeSpec]], list[tuple]]:
    """读取 CSV 文件，返回 (列名与类型, 数据行)。"""
    file_path = Path(path)
    if not file_path.is_file():
        raise BinderError(
            f"read_csv 找不到文件：{path}",
            hint="路径可以是绝对路径，或相对于当前工作目录的路径",
        )
    try:
        with file_path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle)
            try:
                header = next(reader)
            except StopIteration:
                raise BinderError(f"read_csv 文件没有表头：{path}")
            if not header:
                raise BinderError(f"read_csv 表头为空：{path}")
            names = [name.strip().lower() for name in header]
            if len(set(names)) != len(names):
                raise BinderError(f"read_csv 表头列名重复：{path}")
            raw_rows = list(reader)
    except OSError as exc:
        raise BinderError(f"read_csv 读取失败：{exc}")

    width = len(header)
    for index, row in enumerate(raw_rows, start=2):
        if len(row) != width:
            raise BinderError(
                f"read_csv 第 {index} 行列数不匹配：期望 {width}，实际 {len(row)}"
            )

    columns = [
        (name, _infer([row[i] for row in raw_rows])) for i, name in enumerate(names)
    ]
    rows: list[tuple] = []
    for row in raw_rows:
        values: list[Optional[int | float | str]] = []
        for i, cell in enumerate(row):
            if cell == "":
                values.append(None)
            else:
                typ = columns[i][1]
                if typ.kind == DataType.INT:
                    values.append(int(cell))
                elif typ.kind == DataType.FLOAT:
                    values.append(float(cell))
                else:
                    values.append(cell)
        rows.append(tuple(values))
    return columns, rows
