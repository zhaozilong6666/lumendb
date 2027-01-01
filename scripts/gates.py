#!/usr/bin/env python3
"""质量门禁：一条命令跑完"该跑的检查"，退出码即结论。

设计原则（借 shotplan 的 `make gates`）：**判定不经过模型**。门禁只认命令的退出码，
不认"我觉得没问题"。

三档，按"多久能给结论"分层——这是 12-20 之前最贵的一处缺口：只有"全量 367 秒"
一个粒度，于是每次改 40 行都要等 6 分钟，内环实际上退化成"改完先不验证"。

```
python scripts/gates.py --tier fast   # 内环：语义 oracle + 规划器子集，约 70 秒
python scripts/gates.py               # 默认 std：fast 全部 + 全量测试，约 6 分钟
python scripts/gates.py --full        # std + 变异检查（逐条改坏护栏），约 20 分钟
python scripts/gates.py --skip-tests  # 只跑静态检查（提交前 10 秒用）
```

**为什么 fast 档不是"少跑一些用例"那么简单。** 全量里 60% 的时间花在集群/
崩溃恢复/并发上（`tests/crash` 一个目录就有 6 项各 10 秒），这些跟"改 planner"
无关；而真正守住 planner 语义的用例——差分（DQP）、TLP、三值参照求值——合起来
只要 15 秒。把这两类分开，内环才能既快又不漏。慢的那一类不是删掉，是挪到 std
档，仍然每次提交前跑。

每一步都是一个子进程，失败立刻中止并打印命令，便于复现。
"""

from __future__ import annotations

import argparse
import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent

#: 内环的规划器/SQL 子集：按文件名匹配，覆盖 planner 改动会碰到的全部模块。
#: 用名字匹配而不是硬编码列表，是为了新增文件时自动纳入（漏纳入的风险比多跑
#: 几个文件高得多）。命名约定：测试文件名带被测模块名。
FAST_PATTERNS = (
    "index",
    "order",
    "aggregate",
    "distinct",
    "composite",
    "cost",
    "optimizer",
    "topn",
    "plan_cache",
    "stats",
    "analyze",
    "autostats",
    "engine",
    "parser",
    "lexer",
    "datatypes",
    "window",
    "cte",
    "as_of",
    "range_merge",
    "tlp",
    "three_valued",
)

#: 语义 oracle：无论哪一档都必须跑。它们不是"某个模块的测试"，而是**判据本身**
#: ——差分比两条路径，TLP 比三个分区之和，三值参照把谓词在 Python 里重算一遍。
#: 三者互相正交：TLP 抓不到 AND/OR 把 NULL 当假（分区仍完备），只有参照求值能抓。
#:
#: NoREC / CODDTest 是第四、第五个判据，补的是前三者共同的盲区：**优化改写
#: 本身错了，而两条路径都走了这个错改写**。差分比不出（两边同错），TLP 比不出
#: （分区仍完备），参照求值比不出（它测的是谓词求值，不是计划）。NoREC 把谓词
#: 从 WHERE 挪进聚合函数，剥夺优化器下手的机会；CODDTest 用等值算术表达式替换
#: 字面量，让同一条谓词落到不同计划上。详见 tests/unit/test_norec_codd_oracle.py。
#: 第六个判据是固定种子的随机查询差分（600 组 WHERE × ORDER BY/DISTINCT/
#: GROUP BY/LIMIT 对照 Python 参照模型），详见 tests/unit/test_query_fuzz_oracle.py。
ORACLE_TESTS = (
    "tests/unit/test_tlp_oracle.py",
    "tests/unit/test_three_valued_model.py",
    "tests/unit/test_order_correctness_diff.py",
    "tests/unit/test_index_correctness_diff.py",
    "tests/unit/test_norec_codd_oracle.py",
    "tests/unit/test_query_fuzz_oracle.py",
    "tests/stress/test_write_specific_serializability_oracle.py",
    "tests/unit/test_equivalent_data_construction_oracle.py",
    "tests/unit/test_plan_regret_consistency_oracle.py",
    "tests/stress/test_duplicate_value_isolation_oracle.py",
    "tests/unit/test_cardinality_lower_bound_oracle.py",
    "tests/unit/test_branch_flip_analysis_oracle.py",
    "tests/unit/test_partbound_upper_bound_oracle.py",
    "tests/stress/test_cv_rules_serializability_oracle.py",
    "tests/unit/test_o3_join_tree_oracle.py",
    "tests/stress/test_essn_serializability_oracle.py",
    "tests/stress/test_iblt_self_sizing_reconciliation_oracle.py",
    "tests/unit/test_combined_semantics_equivalence_bound_oracle.py",
    "tests/unit/test_mview_semiring_ivm_oracle.py",
    "tests/unit/test_ndv_metadata_oracle.py",
    "tests/unit/test_like_page_fingerprint_oracle.py",
)


def _harden_stdout() -> None:
    """让门禁能在 GBK 控制台（Windows 默认）下跑完。

    这里的对勾/叉号是 U+2713 / U+2717，cp936 编不出来：`print` 直接抛
    ``UnicodeEncodeError``，于是**测试全绿、门禁却崩在第 38 行**——退出码
    非零，看起来像"某一步失败"，实际什么都没判定。子进程已经用
    ``encoding="utf-8"`` 收输出，父进程这边也要把 stdout 定成 utf-8；
    没有 ``reconfigure`` 的老解释器（<3.7）就退化成可替换字符，宁可有乱码
    也不能把判定搞成崩溃。
    """
    stream = getattr(sys.stdout, "reconfigure", None)
    if stream is None:
        return
    try:
        stream(encoding="utf-8", errors="replace")
    except (ValueError, OSError):
        pass


def _run(label: str, command: list[str], cwd: pathlib.Path = ROOT) -> bool:
    print(f"\n=== {label}\n$ {' '.join(command)}")
    result = subprocess.run(
        command,
        cwd=cwd,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if result.returncode != 0:
        print(f"✗ {label} 失败（exit={result.returncode}）：{' '.join(command)}")
        return False
    print(f"✓ {label}")
    return True


def _fast_test_files() -> list[str]:
    """按命名约定挑出内环要跑的用例文件。

    找不到任何文件时返回空列表——由调用方判定为失败，不能静默跳过（否则
    "改名之后 fast 档悄悄变成空跑"这种腐烂没人发现）。
    """
    unit = ROOT / "tests" / "unit"
    if not unit.is_dir():
        return []
    picked = []
    for path in sorted(unit.glob("test_*.py")):
        name = path.name
        if any(pattern in name for pattern in FAST_PATTERNS):
            picked.append(str(path.relative_to(ROOT)).replace("\\", "/"))
    return picked


def main(argv: list[str] | None = None) -> int:
    _harden_stdout()
    parser = argparse.ArgumentParser(description="LumenDB 质量门禁")
    parser.add_argument("--skip-tests", action="store_true", help="跳过全量测试")
    parser.add_argument("--full", action="store_true", help="追加变异检查（分钟级）")
    parser.add_argument(
        "--tier",
        choices=("fast", "std", "full"),
        default=None,
        help="fast=内环（oracle+规划器子集，约 70s）；std=默认（fast+全量）；"
        "full=std+变异检查。给定时覆盖 --full/--skip-tests。",
    )
    args = parser.parse_args(argv)

    tier = args.tier or ("full" if args.full else "std")
    python = sys.executable
    steps: list[tuple[str, list[str]]] = []

    # 1) 语义 oracle 永远第一：它是判据本身，最便宜的"是否已经错了"的答案。
    existing_oracles = [t for t in ORACLE_TESTS if (ROOT / t).exists()]
    if existing_oracles:
        steps.append(("语义 oracle（TLP + 三值参照 + 差分）", [python, "-m", "pytest", *existing_oracles, "-q"]))

    # 2) 内环：规划器/SQL 子集。std 档会被全量测试覆盖，不重复跑。
    if tier == "fast":
        fast_files = _fast_test_files()
        if not fast_files:
            print("✗ fast 档没有匹配到任何用例文件：FAST_PATTERNS 或目录结构变了", file=sys.stderr)
            return 1
        steps.append((f"规划器/SQL 子集（{len(fast_files)} 个文件）", [python, "-m", "pytest", *fast_files, "-q"]))

    # 3) 全量测试：std/full 档的判定主体。
    if tier != "fast" and not args.skip_tests:
        steps.append(("全量测试", [python, "-m", "pytest", "tests", "-q"]))

    steps.append(("变异清单有效性", [python, "scripts/mutation_check.py", "--check"]))

    memory = ROOT / "tools" / "project_memory.py"
    if memory.exists():
        steps.append(("账本漂移检查", [python, str(memory), "drift"]))
        # 只读校验：failed 证据才红；CI URL 这类 external 证据记为 partial，
        # 不把"这台机器读不到 GitHub"误判成"事实是假的"。
        steps.append(("账本证据检查", [python, str(memory), "verify", "--check"]))

    if tier == "full":
        steps.append(("变异检查", [python, "scripts/mutation_check.py"]))

    for label, command in steps:
        if not _run(label, command):
            return 1

    print(f"\n门禁通过（tier={tier}，{len(steps)} 项）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
