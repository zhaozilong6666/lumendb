#!/usr/bin/env python3
"""变异检查：把护栏故意改坏，看对应用例会不会红。

原理来自 `shotplan` 项目的 `evals/mutation`：**只统计测试数量说明不了测试有没有用**。
真正的判据是"把被测逻辑改坏之后，那条用例会不会失败"。这里把它做成本仓库可跑的
最小版本：

```
python scripts/mutation_check.py --check   # 只校验清单没腐烂（秒级，可进 CI）
python scripts/mutation_check.py           # 逐条变异 + 跑用例（分钟级）
```

加固新护栏时，往 `MUTATIONS` 里加一条：`文件 / 原片段 / 改坏后的片段 / 应该变红的用例`。
如果变异之后用例仍然是绿的，说明那条用例没有真正守住这个行为——这正是要发现的东西。
"""

from __future__ import annotations

import argparse
import dataclasses
import pathlib
import shutil
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent


@dataclasses.dataclass(frozen=True)
class Mutation:
    label: str
    file: str
    original: str
    mutated: str
    target: str
    why: str = ""
    #: "fail" = 变异后目标用例必须变红（默认）；
    #: "pass" = 变异后仍然绿，且这是**已知**的（冗余保护，写清为什么）。
    expected: str = "fail"


MUTATIONS: list[Mutation] = [
    Mutation(
        label="恢复时不给 loser 的记录打标记（中止数据会复活）",
        file="lumendb/storage/recovery.py",
        original="            report.loser_records_marked = self._mark_loser_records(set(losers))",
        mutated="            report.loser_records_marked = 0  # mutation: 不打标记",
        target="tests/crash/test_loser_visibility.py::test_aborted_insert_never_becomes_visible",
        why=(
            "中止事务的记录留在页上时，不可见性完全依赖内存状态表；状态表会被"
            "`_prune_states` 回收，回收之后未知 xid 被当成已提交——中止的插入就"
            "复活了（实测：2200 次提交之后 SELECT 又能查到它）。标记必须写进记录。"
        ),
    ),
    Mutation(
        label="fsck 不再检查版本可达性",
        file="lumendb/integrity.py",
        original="                if header.prev_page != INVALID_PAGE_ID:",
        mutated="                if True:  # mutation: 不报版本不可达",
        target=(
            "tests/crash/test_recovery_undo_skip.py"
            "::test_fsck_names_the_row_when_undo_was_skipped"
        ),
        why=(
            "掉电后一行可能只剩「已中止事务的版本、且 prev=INVALID」——谁都看不见它。"
            "这个状态以前对 fsck 是隐形的（当时的检查全绿），只有人工对比主库才能"
            "发现少了一行。"
        ),
    ),
    Mutation(
        label="fsck 不再检查 pageLSN 是否推进",
        file="lumendb/integrity.py",
        original="            if count > 0 and lsn == 0:",
        mutated="            if False:  # mutation: 不报 pageLSN 为零",
        target="tests/unit/test_integrity.py::test_zeroed_page_lsn_is_reported",
        why=(
            "索引页 pageLSN 恒为 0 的那个 bug，查询侧完全看不出来（缓冲池内容是对的），"
            "只有页级增量备份会静默跳过索引页。fsck 必须能抓到它，否则下一次同类"
            "回归只能靠人去对比主库和副本。"
        ),
    ),
    Mutation(
        label="B+ 树页 pageLSN 不再推进（增量备份跳过索引页）",
        file="lumendb/storage/btree.py",
        original="                page.page_lsn = lsn",
        mutated="                pass  # mutation: 不盖 pageLSN",
        target="tests/unit/test_btree.py::TestPageLSN::test_index_page_lsn_advances_with_new_writes",
        why=(
            "索引页的 pageLSN 曾经恒为 0（整页赋值把刚推进的 LSN 覆盖回旧值），"
            "结果是页级增量备份「只传 pageLSN > base_lsn 的页」整片跳过索引页，"
            "重建出来的副本点查不到、顺序扫描却能扫到。这条变异守的是那条不变量。"
        ),
    ),
    Mutation(
        label="checkpoint 不落盘提交账本（历史读丢删除）",
        file="lumendb/storage/recovery.py",
        original="            retained = self._commit_ledger.write(entries)",
        mutated="            retained = None  # mutation: 账本不落盘",
        target=(
            "tests/crash/test_as_of_recovery.py"
            "::test_history_survives_checkpoint_and_power_cut"
        ),
        why=(
            "checkpoint 会裁掉 WAL，所以「某行在水位之前被删了」这个事实只剩账本记得。"
            "账本不落盘之后，历史读遇到一个结局不明的 xmax 只能报错或者猜——"
            "猜错就是复活已删除的行。只删账本写入不改 WAL 截断，才测得出这一条。"
        ),
    ),
    Mutation(
        label="副本先推 marker 后刷页（掉电后永久分叉）",
        file="lumendb/replication/replica.py",
        original="""                    self.db.bp.flush_all()
                    self.db.catalog.load()
                    self._write_marker()""",
        mutated="""                    self._write_marker()
                    self.db.bp.flush_all()
                    self.db.catalog.load()""",
        target=(
            "tests/crash/test_replica_power_cut.py"
            "::test_power_cut_at_every_fsync_converges"
        ),
        why=(
            "副本的持久性支点就是这条顺序：页先落盘，replica.lsn 后推进。反过来的话，"
            "崩溃后副本会从「声称已应用」的位置继续，那一段的页却从没落过盘——永久"
            "分叉且没有任何报错。注意不能只删掉 flush_all：那样 fsync 次数一起变了，"
            "断电点全落在 rename 之前，反而测不出来。"
        ),
    ),
    Mutation(
        label="迁移脚本丢失依赖顺序（外键到期删除）",
        file="lumendb/catalog/migration.py",
        original="    out.extend(drop_fk)",
        mutated="    pass  # mutation: 外键删除不再提前",
        target=(
            "tests/unit/test_catalog_migration.py"
            "::test_migration_drops_dependent_foreign_key_before_unique_constraint"
        ),
        why=(
            "依赖顺序是迁移脚本的全部价值。外键是\"依赖者\"，晚删就会挡住被引用一侧"
            "的唯一约束；新增一侧反过来，被依赖的表必须先建。这条变异把外键删除"
            "挪回原位，重放会报 `仍被外键依赖`。"
        ),
    ),
    Mutation(
        label="完整性检查不再查索引↔堆一致",
        file="lumendb/integrity.py",
        original="                    if not found:",
        mutated="                    if False:  # mutation: 不报索引缺失",
        target="tests/unit/test_integrity.py::test_missing_index_entry_is_reported",
        why=(
            "检查器最怕的不是漏查，而是**永远报干净**——那比没有更糟，因为它给了"
            "虚假保证。这条变异把'索引里查不到这一行'的分支关掉，用例必须红。"
        ),
    ),
    Mutation(
        label="WAL 规则失效（页先落盘、日志不刷）",
        file="lumendb/storage/bufferpool.py",
        # 注意是 _apply_wal_rule（淘汰路径），不是 flush_page——实测工作负载里
        # flush_page 一次都不走，淘汰走的是这里。打错地方等于没测。
        original="            self._wal.flush_upto(page.page_lsn)",
        mutated="            pass  # mutation: 淘汰页落盘前不刷日志",
        target=(
            "tests/stress/test_power_cut_fuzz.py"
            "::test_uncommitted_dirty_pages_never_survive_power_cut"
        ),
        why=(
            "这是整个崩溃恢复的支点：页可以比日志新，但磁盘上的页不能比**持久化**"
            "的日志新。去掉它，未提交的脏页会带着一个日志里没有的 pageLSN 落盘，"
            "恢复既 redo 不了也 undo 不了——未提交的行就活了。"
            "（模糊测试抓不住这条：它要恰好撞上页淘汰窗口，所以改用定向用例。）"
        ),
    ),
    Mutation(
        label="页 diff 退化成逐字节扫满整页",
        file="lumendb/storage/btree.py",
        original="_DIFF_BLOCK = 32",
        mutated="_DIFF_BLOCK = 1  # mutation: 回到逐字节扫描",
        target="tests/unit/test_page_diff.py::test_large_equal_page_is_cheap",
        why=(
            "块级扫描是这条函数的全部性能来源：块大小退到 1，输出仍然逐字节等价"
            "（对拍用例照旧全绿），但每次页写会重新扫满 4096 字节——改造前实测"
            "0.36ms/次，占单条 INSERT 非 fsync CPU 的三分之一。"
            "这条变异守的是**性能不变量**：等价性有对拍守着，变慢只能靠这条抓。"
        ),
    ),
    Mutation(
        label="键锁失效",
        file="lumendb/engine/executor.py",
        original="            self._lock_key(table, idx, key, txn)",
        mutated="            pass  # mutation: 插入索引项前不拿键锁",
        target=(
            "tests/unit/test_concurrent_dml.py"
            "::test_on_conflict_do_nothing_still_locks_the_unique_key"
        ),
        why=(
            "唯一性检查前的那把键锁只是第一道；真正把两个事务隔开的是插入索引项"
            "前的这把。去掉它，两个未提交事务会同时把同一个键写进物理索引，"
            "测试应看到 23505 或双写，而不是等锁得到的 40001。"
        ),
    ),
    Mutation(
        label="first-updater-wins 失效",
        file="lumendb/storage/heap.py",
        original="        self._raise_if_concurrent_write(txn, newest, old_rid, root_rid)",
        mutated="        pass  # mutation: 不检查链头版本",
        target=(
            "tests/unit/test_concurrency.py::TestWriteWriteConflict"
            "::test_stale_snapshot_update_is_rejected"
        ),
        why="去掉版本重查后，旧快照写入会覆盖 newest，一个逻辑行出现两个可见版本",
    ),
    Mutation(
        label="版本链重查失效（确定性交错）",
        file="lumendb/storage/heap.py",
        original="        self._raise_if_concurrent_write(txn, newest, old_rid, root_rid)",
        mutated="        pass  # mutation: 不检查链头版本",
        target=(
            "tests/replay/test_interleavings.py"
            "::test_same_row_update_is_never_lost"
        ),
        why=(
            "去掉版本重查后，固定种子枚举的 200 种交错里有 57 种会丢写/出现两个可见版本；"
            "这条变异用**确定性交错**验证同一个护栏，比单条用例更难绕过"
        ),
    ),
    Mutation(
        label="行锁失效",
        file="lumendb/engine/executor.py",
        original="        self._lock_row(table, rid, txn)",
        mutated="        pass  # mutation: 改行前不拿行锁",
        target=(
            "tests/unit/test_concurrency.py::TestWriteWriteConflict"
            "::test_two_writers_on_the_same_row_conflict"
        ),
        why=(
            "去掉行锁后，同一行并发仍然是 40001——因为 first-updater-wins "
            "（_raise_if_concurrent_write）在堆层又挡了一次。也就是说 X 行锁目前"
            "是**冗余保护**：它真正不可替代的地方是等锁式并发（还没做）与父行 S 锁"
            "的配合。这条变异保持 expected=pass，作为「已知冗余」的记录。"
        ),
        expected="pass",
    ),
    Mutation(
        label="外键取消失效",
        file="lumendb/engine/executor.py",
        original="                        self._lock_parent_row(ref_table, rid, txn)",
        mutated="                        pass  # mutation: 校验父行时不锁",
        target=(
            "tests/unit/test_concurrency.py::TestForeignKeyConcurrency"
            "::test_uncommitted_child_is_still_invisible"
        ),
        why="去掉父行 S 锁后，父行删除与子行插入可以同时成功，提交后悬空引用",
    ),
    Mutation(
        label="NOT 把 NULL 当假（三值逻辑塌成二值）",
        file="lumendb/plan/binder.py",
        original="""            def _not(ctx):
                v = fn(ctx)
                return None if v is None else (not v)""",
        mutated="""            def _not(ctx):
                v = fn(ctx)
                return not bool(v)  # mutation: NULL 当假""",
        target="tests/unit/test_three_valued_model.py",
        why=(
            "SQL 的 NOT NULL 必须是 NULL。折成 False 之后，NULL 行会被搬进"
            "`WHERE NOT p` 的结果里——用户看到的是「查 NOT p 却查出 NULL 行」。"
            "参照求值（test_three_valued_model.py）与 TLP 都能抓到这一条。"
        ),
    ),
    Mutation(
        label="AND 把 NULL 当假（三值逻辑塌成二值）",
        file="lumendb/plan/binder.py",
        original="""                    if l is None or r is None:
                        return None
                    return bool(l) and bool(r)""",
        mutated="""                    return bool(l) and bool(r)  # mutation: NULL 当假""",
        target="tests/unit/test_three_valued_model.py",
        why=(
            "NULL AND TRUE 应为 NULL，折成 FALSE 后该行从 `p IS NULL` 分区"
            "搬到 `NOT p` 分区。**TLP 抓不到这一条**（三分区仍互斥完备，求和"
            "照样相等，实测 170 项全绿）——必须靠独立的三值参照求值，这条变异"
            "就是那层判据的存在证明。"
        ),
    ),
    Mutation(
        label="OR 把 NULL 当假（三值逻辑塌成二值）",
        file="lumendb/plan/binder.py",
        original="""                if l is None or r is None:
                    return None
                return bool(l) or bool(r)""",
        mutated="""                return bool(l) or bool(r)  # mutation: NULL 当假""",
        target="tests/unit/test_three_valued_model.py",
        why=(
            "NULL OR FALSE 应为 NULL。与 AND 那条同源：TLP 与差分（DQP）都"
            "抓不到，只有外部参照求值能钉住。"
        ),
    ),
    Mutation(
        label="索引命中不再挂残余 Filter（超集契约退回精确匹配契约）",
        file="lumendb/plan/binder.py",
        original="""            node = Filter(
                child=child,
                predicate=predicate,""",
        mutated="""            node = child  # mutation: 索引命中不挂残余 Filter""",
        target="tests/unit/test_norec_codd_oracle.py",
        why=(
            "这是 12-15 到 12-17 那三个静默错的共同形状：lookup 识别器命中后"
            "直接返回，索引节点被当成「已经精确匹配」，残余谓词不再复核。"
            "实测这条变异让五个 oracle 全红（TLP 106 项、三值参照 140 项、"
            "ORDER 差分 27 项、索引差分 21 项、NoREC/CODD 63 项），所以它**不是**"
            "NoREC 独有的能力——这一条只是把 NoREC 也纳入同一张网，防止将来某次"
            "重构让 Filter 只挂在部分识别器上时，恰好只剩 NoREC 还看得见。"
        ),
    ),
    Mutation(
        label="聚合把 NULL 也算进 COUNT（COUNT(CASE WHEN p ...) 的 ELSE NULL 失效）",
        file="lumendb/plan/binder.py",
        original="""        value = self.spec.arg(ctx)
        if value is None:
            return""",
        mutated="""        value = self.spec.arg(ctx)
        if value is None and False:  # mutation: NULL 也算进 COUNT/SUM""",
        target="tests/unit/test_norec_codd_oracle.py",
        why=(
            "SQL 规定聚合跳过 NULL：``COUNT(CASE WHEN p THEN 1 END)`` 里不匹配的"
            "行走 ELSE NULL 分支，必须不计入。把 NULL 算进来之后参照形式恒等于"
            "``COUNT(*)``，NoREC 的等式必然破——实测 50 项变红，而"
            "**三值参照求值全绿**（它测谓词求值，不测聚合累积），两条差分也全绿"
            "（它们比计划，不比聚合语义）。"
        ),
    ),
]

_IGNORE = shutil.ignore_patterns(
    ".git", "__pycache__", ".pytest_cache", "*.pyc", "lumendb_data", "data",
    ".mypy_cache", ".ruff_cache", "*.data", "*.wal",
)


def _check_manifest() -> int:
    """只做静态校验：清单里的片段必须还在源码里（否则变异脚本会静默失效）。"""
    problems = 0
    for mutation in MUTATIONS:
        path = ROOT / mutation.file
        if not path.exists():
            print(f"[清单] 文件不存在：{mutation.file}", file=sys.stderr)
            problems += 1
            continue
        if mutation.original not in path.read_text(encoding="utf-8"):
            print(
                f"[清单] {mutation.label}：片段已不在 {mutation.file} 里，需要更新清单",
                file=sys.stderr,
            )
            problems += 1
        if not (ROOT / mutation.target.split("::")[0]).exists():
            print(f"[清单] {mutation.label}：目标用例文件不存在 {mutation.target}", file=sys.stderr)
            problems += 1
    if problems:
        return 1
    print(f"[清单] {len(MUTATIONS)} 条变异全部有效（片段与目标用例都存在）")
    return 0


def _copy_tree(target: pathlib.Path) -> None:
    shutil.copytree(ROOT, target, ignore=_IGNORE, dirs_exist_ok=True)


def _run_mutation(mutation: Mutation, workdir: pathlib.Path) -> bool:
    """返回 True 表示"变异后用例变红"（符合预期）。"""
    path = workdir / mutation.file
    original_text = path.read_text(encoding="utf-8")
    if mutation.original not in original_text:
        print(f"[{mutation.label}] 片段缺失，跳过（先跑 --check）", file=sys.stderr)
        return False
    path.write_text(
        original_text.replace(mutation.original, mutation.mutated, 1), encoding="utf-8"
    )
    try:
        result = subprocess.run(
            [sys.executable, "-m", "pytest", mutation.target, "-q", "-x", "--no-header"],
            cwd=workdir,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=600,
        )
    finally:
        path.write_text(original_text, encoding="utf-8")
    survived = result.returncode == 0
    if mutation.expected == "pass":
        if survived:
            print(f"[{mutation.label}] ✓ 变异后仍绿（已知冗余，符合预期）")
            return True
        print(f"[{mutation.label}] ✗ 预期仍然绿，但用例变红了：保护关系变了，请更新清单")
        return False
    if survived:
        print(f"[{mutation.label}] ✗ 变异后用例仍然通过：护栏没守住。{mutation.why}")
        # 三种可能，按被踩到的频率排序——第三种我这一轮踩了三次：
        # ① 目标用例没覆盖这条护栏；② 护栏本来冗余（该记 expected="pass"）；
        # ③ **变异打在压根没被执行的代码上**（例如淘汰路径走 _apply_wal_rule
        #    而不是 flush_page）。清单只校验"片段还在源码里"，校验不了"这行会被跑到"。
        print(
            "    先别急着改测试：确认这条变异在目标用例里**真的被执行**。"
            "片段存在 ≠ 代码路径被走到。"
        )
        tail = (result.stdout or "").strip().splitlines()[-3:]
        for line in tail:
            print(f"    {line}")
        return False
    print(f"[{mutation.label}] ✓ 变异后用例变红（符合预期）")
    return True


def _harden_stdout() -> None:
    """对勾/叉号是 U+2713 / U+2717，cp936 编不出来，GBK 控制台下会崩在打印。"""
    stream = getattr(sys.stdout, "reconfigure", None)
    if stream is None:
        return
    try:
        stream(encoding="utf-8", errors="replace")
    except (ValueError, OSError):
        pass


def main(argv: list[str] | None = None) -> int:
    _harden_stdout()
    parser = argparse.ArgumentParser(description="变异检查：护栏改坏后必须有用例变红")
    parser.add_argument("--check", action="store_true", help="只校验清单有效性，不跑变异")
    parser.add_argument(
        "--only", default=None, help="只跑标签包含该子串的变异（调试用）"
    )
    args = parser.parse_args(argv)

    if args.check:
        return _check_manifest()

    targets = [
        m for m in MUTATIONS if args.only is None or args.only in m.label
    ]
    if not targets:
        print("没有匹配的变异", file=sys.stderr)
        return 2

    survived = 0
    for mutation in targets:
        with tempfile.TemporaryDirectory(prefix="lumendb-mutation-") as tmp:
            workdir = pathlib.Path(tmp) / "repo"
            _copy_tree(workdir)
            if not _run_mutation(mutation, workdir):
                survived += 1

    total = len(targets)
    red = sum(1 for m in targets if m.expected == "fail")
    known_green = total - red
    print(
        f"变异检查：{total - survived}/{total} 条符合预期"
        f"（{red} 条变异后应变红，{known_green} 条已知冗余应变绿）"
    )
    return 0 if survived == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
