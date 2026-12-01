"""确定性交错驱动：用**固定种子**枚举"语句级交错"，替掉概率性的并发测试。

## 为什么不用真线程

本项目所有并发 bug 都发生在"两条语句交错"这一层（40001、悬空外键、版本链被覆盖、
回滚复活唯一键），而它们的复现不依赖锁级调度，只依赖**语句顺序**。用真线程 + 屏障
去撞顺序，本质是概率性的：既可能撞不到，也可能在慢机器上假红（我们修过的那批 flake
就是证据）。

这里的做法是：**没有线程**。每个会话是一串 SQL 步骤，调度器按种子决定"下一句由谁
执行"，逐句在主线程里同步跑。于是：

* 同一个种子 **必然** 复现同一个交错；
* 一个场景可以枚举几百个种子，等价于跑几百种交错；
* 失败时直接打印种子与执行轨迹，`--replay-seed N` 就能重放。

这不是"模拟数据库"，执行的仍然是真引擎（`PGWireServer._run_statement` + 每会话
自己的事务），只是**把交错顺序拿在手里**。

## 用法

```python
driver = Interleaver(db, seed=7)
result = driver.run({
    0: ["BEGIN", "UPDATE t SET v = 1 WHERE id = 1", "COMMIT"],
    1: ["BEGIN", "UPDATE t SET v = 2 WHERE id = 1", "COMMIT"],
})
result.errors          # [(session, sql, exception), ...]
result.trace           # [(session, sql, outcome), ...]  失败时贴出来就能复现
```
"""

from __future__ import annotations

import dataclasses
import random
from typing import Any, Optional

from lumendb.errors import LumenError
from lumendb.server.pgwire import PGWireServer, Session
from lumendb.sql.parser import parse_sql


@dataclasses.dataclass
class StepResult:
    session: int
    sql: str
    outcome: str  # "ok" | 异常类名
    detail: str = ""


@dataclasses.dataclass
class RunResult:
    seed: int
    trace: list[StepResult] = dataclasses.field(default_factory=list)
    errors: list[tuple[int, str, BaseException]] = dataclasses.field(
        default_factory=list
    )

    @property
    def failed(self) -> bool:
        return bool(self.errors)

    def error_codes(self) -> list[str]:
        return [getattr(exc, "sqlstate", "?") for _s, _q, exc in self.errors]

    def describe(self) -> str:
        """失败时打印这个：种子 + 完整轨迹，能直接重放。"""
        lines = [f"seed={self.seed}"]
        for step in self.trace:
            lines.append(f"  [{step.session}] {step.sql} -> {step.outcome} {step.detail}")
        return "\n".join(lines)


class Interleaver:
    """按种子决定"下一句由哪个会话执行"的确定性驱动器。"""

    def __init__(self, db, seed: int, *, stop_session_on_error: bool = True) -> None:
        self.db = db
        self.seed = seed
        self.rng = random.Random(seed)
        self.stop_session_on_error = stop_session_on_error
        self.server = PGWireServer(db)
        self._sessions: dict[int, Session] = {}

    def _session(self, index: int) -> Session:
        session = self._sessions.get(index)
        if session is None:
            session = Session(database=self.db)
            self._sessions[index] = session
        return session

    def _execute(self, index: int, sql: str) -> None:
        for statement in parse_sql(sql):
            self.server._run_statement(self._session(index), statement)

    def run(self, scripts: dict[int, list[str]]) -> RunResult:
        """按种子交错执行；每个会话的步骤顺序保持不变。"""
        pending: dict[int, list[str]] = {
            index: list(steps) for index, steps in scripts.items()
        }
        result = RunResult(seed=self.seed)
        while True:
            live = [index for index, steps in pending.items() if steps]
            if not live:
                break
            index = self.rng.choice(sorted(live))
            sql = pending[index].pop(0)
            try:
                self._execute(index, sql)
            except LumenError as exc:
                result.trace.append(
                    StepResult(index, sql, type(exc).__name__, str(exc).split("\n")[0])
                )
                result.errors.append((index, sql, exc))
                if self.stop_session_on_error:
                    pending[index].clear()
                continue
            except BaseException as exc:  # noqa: BLE001 - 非 SQL 错误也要记轨迹
                result.trace.append(
                    StepResult(index, sql, type(exc).__name__, str(exc)[:120])
                )
                result.errors.append((index, sql, exc))
                pending[index].clear()
                continue
            result.trace.append(StepResult(index, sql, "ok"))
        return result


def sweep(
    db_factory,
    scripts: dict[int, list[str]],
    *,
    seeds: range | list[int],
) -> tuple[int, Optional[RunResult]]:
    """枚举多个种子，返回 (跑过的种子数, 第一个失败的 RunResult)。"""
    ran = 0
    for seed in seeds:
        db = db_factory(seed)
        try:
            result = Interleaver(db, seed).run(scripts)
            ran += 1
            if result.failed:
                return ran, result
        finally:
            close = getattr(db, "close", None)
            if close is not None:
                close()
    return ran, None


__all__ = ["Interleaver", "RunResult", "StepResult", "sweep"]
