"""scripts/ 下的门禁脚本自身也要有护栏。

变异脚本最常见的失效方式是"清单腐烂"：源码改了，`original` 片段再也匹配不上，
脚本就静默跳过那条变异——门禁仍然是绿的，但什么都没检查。这里把清单有效性
钉成用例，并确认门禁脚本能被子进程正常调用。
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"


def _run(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=300,
        # 子进程把中文写进管道时，Windows 默认用 locale 编码（cp936）；
        # 我们不显式指定的话，父进程按 utf-8 解码会得到乱码，
        # 于是"断言输出里含某个中文短语"会**只在整库跑时**假红。
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
    )


def test_mutation_manifest_is_still_valid():
    result = _run(str(SCRIPTS / "mutation_check.py"), "--check")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "条变异全部有效" in result.stdout


def test_gates_help_lists_the_documented_flags():
    result = _run(str(SCRIPTS / "gates.py"), "--help")
    assert result.returncode == 0
    for flag in ("--skip-tests", "--full", "--tier"):
        assert flag in result.stdout


def test_gates_tier_choices_are_documented():
    """`--tier` 的三个档位必须都在 help 里露出来。

    档位名是门禁的对外契约：`ops gate run --tier fast/std/full` 直接映射到
    这里，名字改了而 help 没改，使用者会以为档位不存在。
    """
    result = _run(str(SCRIPTS / "gates.py"), "--help")
    assert result.returncode == 0
    for tier in ("fast", "std", "full"):
        assert tier in result.stdout


def test_fast_tier_selects_a_real_subset():
    """fast 档必须真的挑到用例文件，且比全量窄。

    这条守的是"腐烂"：测试文件改名之后 `FAST_PATTERNS` 若一条都匹配不上，
    fast 档会静默变成空跑——门禁照样绿，什么都没检查。
    """
    sys.path.insert(0, str(SCRIPTS))
    import gates  # noqa: PLC0415

    picked = gates._fast_test_files()
    assert len(picked) >= 20, picked
    total = len(list((ROOT / "tests" / "unit").glob("test_*.py")))
    assert len(picked) < total, (len(picked), total)


def test_oracle_tests_all_exist():
    """`ORACLE_TESTS` 里的每个文件都必须存在。

    语义 oracle 是门禁的判据层，文件被改名/删掉之后若不报错，std 档就会在
    "没有 oracle"的情况下绿着通过。
    """
    sys.path.insert(0, str(SCRIPTS))
    import gates  # noqa: PLC0415

    missing = [t for t in gates.ORACLE_TESTS if not (ROOT / t).exists()]
    assert not missing, missing


def _run_with_encoding(encoding: str, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=300,
        env={**os.environ, "PYTHONIOENCODING": encoding},
    )


def test_gates_survives_a_gbk_console():
    """GBK 控制台下门禁必须能判定完，而不是崩在打印对勾那一行。

    Windows 的默认控制台编码是 cp936，编不出 U+2713。`gates.py` 在每步
    成功时 `print("✓ ...")`，于是**测试全绿、门禁却在打印时抛
    `UnicodeEncodeError`**，退出码非零，看起来像某一步失败。这里用
    `PYTHONIOENCODING=gbk` 起子进程钉住这个场景。
    """
    result = _run_with_encoding(
        "gbk",
        "-c",
        "import sys; sys.path.insert(0, r'%s'); import gates; "
        "gates._harden_stdout(); print('\\u2713 门禁通过')" % SCRIPTS,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "门禁通过" in result.stdout


def test_project_memory_survives_a_gbk_console():
    """账本里的 `−`（U+2212）同样编不进 cp936，`verify --check` 会假红。"""
    result = _run_with_encoding(
        "gbk",
        "-c",
        "import sys; sys.path.insert(0, r'%s'); "
        "from tools import project_memory; "
        "project_memory._harden_stdout(); print('\\u2212 1')" % ROOT,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "− 1" in result.stdout


def test_mutation_check_survives_a_gbk_console():
    """变异检查也会打印 ✓/✗，同一条 GBK 崩溃路径。"""
    result = _run_with_encoding(
        "gbk",
        "-c",
        "import sys; sys.path.insert(0, r'%s'); import mutation_check; "
        "mutation_check._harden_stdout(); print('\\u2713 变异')" % SCRIPTS,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "变异" in result.stdout
