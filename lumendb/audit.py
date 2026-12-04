"""自审计：一条命令跑完"这个仓库到底被验证了什么"。

多数项目能给出的是"测试数量"。审计要回答的是另外三个问题：

1. **测试本身有效吗**——变异检查：把护栏改坏，对应用例会不会红；
2. **文档和代码还对得上吗**——账本漂移（`project_memory drift`）；
3. **有没有人忘了停后台线程**——线程泄漏不变量。

这不是新算法，而是把已有的四件检查串成一份**可复现的报告**。判定全部发生在子进程里，
只认退出码；不认"我觉得没问题"。

```bash
python -m lumendb audit              # 全量：pytest + 变异清单 + 漂移 + 泄漏
python -m lumendb audit --fast       # 跳过全量测试（提交前 10 秒用）
python -m lumendb audit --full       # 追加真跑变异（分钟级）
python -m lumendb audit --out report.md
```
"""

from __future__ import annotations

import shutil
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Optional


# 需要 pytest 的检查项。它们可能因为"当前解释器里没有 pytest"而根本跑不起来，
# 这和"跑了但失败"是两件事，报告里必须分开（见 ``resolve_interpreter``）。
PYTEST_STEPS = ("全量测试", "线程泄漏不变量")


@dataclass
class Step:
    name: str
    command: list[str]
    note: str = ""
    ok: bool = False
    seconds: float = 0.0
    output_tail: str = ""
    skipped: bool = False
    skip_reason: str = ""


@dataclass
class AuditReport:
    root: Path
    steps: list[Step] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(step.ok for step in self.steps if not step.skipped)

    @property
    def failed(self) -> list[Step]:
        return [s for s in self.steps if not s.ok and not s.skipped]

    @property
    def skipped_steps(self) -> list[Step]:
        return [s for s in self.steps if s.skipped]

    @property
    def complete(self) -> bool:
        """全部检查都真的跑过（跳过 ≠ 通过）。"""
        return self.ok and not self.skipped_steps

    def as_dict(self) -> dict:
        return {
            "root": str(self.root),
            "ok": self.ok,
            "steps": [
                {
                    "name": s.name,
                    "command": s.command,
                    "ok": s.ok,
                    "skipped": s.skipped,
                    "skip_reason": s.skip_reason,
                    "seconds": round(s.seconds, 2),
                    "note": s.note,
                    "output_tail": s.output_tail,
                }
                for s in self.steps
            ],
        }


def _tail(text: str, lines: int = 6) -> str:
    stripped = [line for line in (text or "").strip().splitlines() if line.strip()]
    return "\n".join(stripped[-lines:])


def _probe_pytest(python: str) -> bool:
    """这个解释器能不能 ``-m pytest``。"""
    try:
        result = subprocess.run(
            [python, "-m", "pytest", "--version"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=120,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return result.returncode == 0


def _interpreter_candidates(preferred: Optional[str]) -> list[str]:
    """按优先级给出候选解释器。

    为什么不只用 ``sys.executable``：这台机器上 PATH 里的 `python` 是不带 pytest
    的 3.13，而仓库测试一直用 3.12 跑；``pytest`` 命令本身通常指向"装了 pytest 的
    那个解释器旁边"的 python，所以从 ``which pytest`` 反推更可靠。
    """
    candidates: list[str] = []
    if preferred:
        candidates.append(str(preferred))
    candidates.append(sys.executable)
    found = shutil.which("pytest")
    if found:
        scripts = Path(found).parent
        for guess in (
            scripts / "python.exe",
            scripts / "python",
            scripts.parent / "python.exe",
            scripts.parent / "python",
            scripts.parent / "bin" / "python",
        ):
            candidates.append(str(guess))
    seen: set[str] = set()
    ordered: list[str] = []
    for candidate in candidates:
        if candidate in seen:
            continue
        seen.add(candidate)
        ordered.append(candidate)
    return ordered


def resolve_interpreter(preferred: Optional[str] = None) -> tuple[str, bool]:
    """挑一个能跑 pytest 的解释器，返回 ``(路径, 是否可用)``。

    显式 ``--python`` 一旦给出就是权威：它跑不了 pytest 时不偷偷换一个，
    而是返回 ``False``，让报告把"跑不了"写清楚。
    """
    if preferred:
        return str(preferred), _probe_pytest(str(preferred))
    for candidate in _interpreter_candidates(None):
        if _probe_pytest(candidate):
            return candidate, True
    return sys.executable, False


def _skip_reason(python: str, preferred: Optional[str]) -> str:
    if preferred:
        return f"--python 指定的解释器 {python} 跑不了 `-m pytest`（缺 pytest 或路径不对）"
    return (
        f"{python} 里没有 pytest。本机可能有多个 Python 版本，"
        "用 `--python <装了 pytest 的解释器>` 指定，或先 `pip install pytest`"
    )


def plan_steps(
    root: Path,
    *,
    fast: bool = False,
    full: bool = False,
    python: Optional[str] = None,
) -> list[tuple[str, list[str], str]]:
    """审计要跑哪些命令（顺序固定，便于对比历史报告）。"""
    python = str(python or sys.executable)
    steps: list[tuple[str, list[str], str]] = []

    if not fast:
        steps.append(
            ("全量测试", [python, "-m", "pytest", "tests", "-q"], "退出码即结论")
        )
    steps.append(
        (
            "线程泄漏不变量",
            [python, "-m", "pytest", "tests/unit/test_thread_leaks.py", "-q"],
            "创建→关闭后不得残留 lumendb-* 线程",
        )
    )
    mutation = root / "scripts" / "mutation_check.py"
    if mutation.exists():
        steps.append(
            (
                "变异清单有效性",
                [python, str(mutation), "--check"],
                "清单片段还在源码里（否则变异会静默跳过）",
            )
        )
        if full:
            steps.append(
                (
                    "变异检查（真跑）",
                    [python, str(mutation)],
                    "把护栏改坏，对应用例必须变红",
                )
            )
    memory = root / "tools" / "project_memory.py"
    if memory.exists():
        steps.append(
            (
                "账本漂移",
                [python, str(memory), "drift"],
                "文档里的数字/锚点与代码一致",
            )
        )
        steps.append(
            (
                "账本证据",
                [python, str(memory), "verify", "--check"],
                "每条事实的锚点可复核（只读，不改写账本；含不可复核的 CI 类条目）",
            )
        )
    return steps


def run_audit(
    root: Optional[Path] = None,
    *,
    fast: bool = False,
    full: bool = False,
    timeout: float = 1800.0,
    python: Optional[str] = None,
) -> AuditReport:
    root = Path(root or Path.cwd())
    report = AuditReport(root=root)
    interpreter, pytest_ready = resolve_interpreter(python)
    for name, command, note in plan_steps(
        root, fast=fast, full=full, python=interpreter
    ):
        step = Step(name=name, command=command, note=note)
        if name in PYTEST_STEPS and not pytest_ready:
            # [Review-Fix] 跑不了 ≠ 跑失败：这条不能计成红，否则每次都要有人去
            # 追一个不存在的失败（实测：PATH 上的 python 是 3.13、无 pytest）。
            step.skipped = True
            step.skip_reason = _skip_reason(interpreter, python)
            report.steps.append(step)
            continue
        started = time.perf_counter()
        try:
            result = subprocess.run(
                command,
                cwd=root,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
            )
            step.ok = result.returncode == 0
            step.output_tail = _tail(result.stdout + "\n" + result.stderr)
        except FileNotFoundError:
            step.ok = False
            step.output_tail = "命令不存在"
        except subprocess.TimeoutExpired:
            step.ok = False
            step.output_tail = f"超时（>{timeout:.0f}s）"
        step.seconds = time.perf_counter() - started
        report.steps.append(step)
    return report


def render(report: AuditReport) -> str:
    lines = ["# LumenDB 自审计报告", ""]
    lines.append(f"- 仓库：`{report.root}`")
    if not report.ok:
        verdict = "未通过"
    elif report.complete:
        verdict = "通过"
    else:
        verdict = f"通过（有 {len(report.skipped_steps)} 项无法验证）"
    lines.append(f"- 结论：**{verdict}**")
    lines.append("")
    lines.append("| 检查 | 结果 | 耗时 | 说明 |")
    lines.append("|---|---|---:|---|")
    for step in report.steps:
        mark = "跳过" if step.skipped else ("✓" if step.ok else "✗")
        lines.append(f"| {step.name} | {mark} | {step.seconds:.1f}s | {step.note} |")
    if report.skipped_steps:
        lines.append("")
        lines.append("## 无法验证的检查")
        lines.append("")
        lines.append("这些项**没有跑**，所以既不算通过也不算失败：")
        for step in report.skipped_steps:
            lines.append("")
            lines.append(f"- **{step.name}**：{step.skip_reason}")
    failures = report.failed
    if failures:
        lines.append("")
        lines.append("## 失败明细")
        for step in failures:
            lines.append("")
            lines.append(f"### {step.name}")
            lines.append("```")
            lines.append("$ " + " ".join(step.command))
            lines.append(step.output_tail or "(无输出)")
            lines.append("```")
    lines.append("")
    lines.append(
        "> 审计只回答「验证了什么」，不回答「功能全不全」。"
        "AS OF 已接 SQL，可读窗口为 [max(VACUUM/DDL 结构下界, 持久提交账本最老 "
        "LSN), latest_commit_lsn]；账本只保留最近若干条提交，并随基准备份/"
        "增量备份进入副本，副本应用 COMMIT 时续写账本；"
        "`VACUUM ... RETAIN LSN` 可保留一个显式目标点；索引历史读只做"
        "候选键回堆解析，跨 checkpoint 历史 schema 解码仍未覆盖。"
        "文件级回收由元数据页空闲表（page 0 最多 1008 项）承接离线 VACUUM 空链尾、"
        "旧索引树和普通 DML 旧目录中间根；数组满后溢出页挂进 page 0 链头"
        "指向的 FREE 页 next 链，链随元数据持久化，重启后仍可分配并参与关闭"
        "截尾；启动遍历遇到越界/环/读失败即标不可信，校验阶段重建已走通的 FREE "
        "前缀，重建前分配器不从链取页，链损坏只泄漏空间。关闭截尾前若 catalog "
        "版本链是最高活页，会把它搬到空闲表低页、重写当前/历史 previous_root，"
        "旧页释放后再截尾；TRUNCATE 复用最低旧堆页作空根，其余旧页提交后进空闲表。"
        "空闲数组按页号最小优先分配，避免新根落在文件尾挡住截尾。"
        "关闭前先 checkpoint 再截文件尾；page 0 的整页刷盘/淘汰会用内存 meta "
        "字段叠加快照，避免缓存旧副本覆盖空闲表与高水位；任何路径都不会复用"
        "仍被引用的页。"
        "并发写模式下显式事务内 VACUUM 返回 0A000（逻辑回滚无法还原物理回收），"
        "自动提交 VACUUM 仍走在线/离线路径；ALTER TABLE 的 shadow heap 切换根页"
        "后旧堆页登记进空闲表，回滚则丢弃登记、保留旧根；DROP TABLE / "
        "DROP INDEX 删除目录项前收集堆页与索引树页，提交后同样回收；"
        "DROP CONSTRAINT 删除唯一/主键索引同样先收集旧树页；"
        "串行物理回滚在本事务开始后没有别的提交、回滚时也没有别的活跃事务时，"
        "会把本次新分配且已无人引用的页还给空闲表；并发逻辑回滚和重叠场景"
        "保守跳过，宁可泄漏也不复用仍被页链引用的页。"
        "其它边界见 docs/as-of-system-time.md、docs/concurrency.md 与 roadmap。"
    )
    return "\n".join(lines)


def main(argv: Optional[Iterable[str]] = None) -> int:
    args = list(argv if argv is not None else sys.argv[1:])
    fast = "--fast" in args
    full = "--full" in args
    out: Optional[Path] = None
    python: Optional[str] = None
    if "--out" in args:
        index = args.index("--out")
        if index + 1 < len(args):
            out = Path(args[index + 1])
    if "--python" in args:
        index = args.index("--python")
        if index + 1 < len(args):
            python = args[index + 1]
    report = run_audit(fast=fast, full=full, python=python)
    text = render(report)
    print(text)
    if out is not None:
        out.write_text(text, encoding="utf-8")
        print(f"\n报告已写入 {out}")
    if not report.ok:
        return 1
    # 3 =「没失败，但有一项没跑」：既不谎报通过，也不谎报失败。
    return 0 if report.complete else 3


__all__ = [
    "AuditReport",
    "PYTEST_STEPS",
    "Step",
    "main",
    "plan_steps",
    "render",
    "resolve_interpreter",
    "run_audit",
]
