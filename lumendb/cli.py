"""命令行入口：交互式 shell、单条 SQL 执行、启动协议服务端。

    python -m lumendb shell  --path data/mydb
    python -m lumendb exec   --path data/mydb "SELECT 1"
    python -m lumendb serve  --path data/mydb --port 5432
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path
from typing import Optional

from .engine.database import Database
from .errors import LumenError
from .replication.replica import Replica
from .server.pgwire import PGWireServer


def _format_table(columns, rows) -> str:
    if not columns:
        return ""
    headers = [c.name for c in columns]
    widths = [len(h) for h in headers]
    rendered: list[list[str]] = []
    for row in rows:
        cells = [("NULL" if v is None else str(v)) for v in row]
        rendered.append(cells)
        for i, cell in enumerate(cells):
            widths[i] = max(widths[i], len(cell))

    line = "+" + "+".join("-" * (w + 2) for w in widths) + "+"
    out = [line, "|" + "|".join(f" {h.ljust(w)} " for h, w in zip(headers, widths)) + "|", line]
    for cells in rendered:
        out.append("|" + "|".join(f" {c.ljust(w)} " for c, w in zip(cells, widths)) + "|")
    out.append(line)
    return "\n".join(out)


def _print_result(result, *, show_tag: bool = True) -> None:
    if result.columns:
        print(_format_table(result.columns, result.rows))
    if show_tag and result.tag:
        print(result.tag)


def _storage_advice(report: dict[str, int], tables: int) -> list[str]:
    """按当前空间账给出下一步能做的事；没有可做的就给一句“已经够紧”。

    只写“怎么把文件缩下去”，不猜用户想不想缩——`SHOW STORAGE` 的数字本身
    是可读的，这里补的是把数字翻成命令。
    """
    advice: list[str] = []
    budget = report.get("catalog_history_budget_pages", 0)
    history = report.get("catalog_history_pages", 0)
    versions = report.get("catalog_versions", 0)
    if versions > 1 and history >= 8 and history > max(1, budget):
        target = max(1, budget) if budget else max(1, history // 2)
        advice.append(
            f"目录版本历史占 {history} 页（{versions} 版，预算 "
            f"{budget or '未设'}）：VACUUM CATALOG TO {target} SHRINK 可当场回收"
        )
    if report.get("tail_free_pages", 0) > 0:
        advice.append(
            f"文件尾有 {report['tail_free_pages']} 页空闲："
            "VACUUM ... SHRINK（或下次关库）会把它们还给文件系统"
        )
    page_count = report.get("page_count", 0)
    live = report.get("highest_live_page", 0)
    if page_count and live and live * 2 < page_count:
        advice.append(
            f"最高活页 {live} / 文件 {page_count} 页：中段空洞不少，"
            "大表可跑 VACUUM FULL <表> SHRINK 搬回低页"
        )
    if not advice:
        advice.append("没有可回收的整页：文件大小已经贴着数据量")
    return advice


def cmd_check(args: argparse.Namespace) -> int:
    """``lumendb check``：数据目录完整性检查（数据库版 fsck）。

    退出码：0 = 干净，1 = 发现问题，2 = 打不开（目录不存在/魔数不对）。

    注意：打开目录会先执行**崩溃恢复**（与正常启动完全一致，会写盘），所以它检查的
    是"重启之后你会看到的状态"。要看崩溃瞬间的原始状态，先复制一份目录再查。
    """
    import json as _json

    from .integrity import check_open_database, render

    path = Path(args.path)
    if not path.exists():
        print(f"数据目录不存在：{path}")
        return 2
    try:
        # 检查本身不写库（只开一个只读事务），但**打开目录会跑崩溃恢复**——
        # 那是与正常启动一致的行为，也正因为如此，检查覆盖的是"恢复之后"的状态。
        db = Database(path, pool_size=int(args.pool_size), read_only=True)
    except LumenError as exc:
        print(f"打不开数据目录：{exc}")
        return 2
    try:
        report = check_open_database(db, path=str(path), deep=bool(args.deep))
    finally:
        db.close()
    if args.json:
        print(_json.dumps(report.as_dict(), ensure_ascii=False, indent=2))
    else:
        print(render(report))
    return 0 if report.ok else 1


def cmd_storage(args: argparse.Namespace) -> int:
    """``lumendb storage``：不写 SQL 也能看空间账与下一步建议。"""
    import json as _json

    path = Path(args.path)
    if not path.exists():
        print(f"数据目录不存在：{path}")
        return 2
    try:
        db = Database(
            path,
            pool_size=int(args.pool_size),
            read_only=True,
        )
    except LumenError as exc:
        print(f"打不开 {path}：{exc}")
        return 2
    try:
        report = {name: int(value) for name, value in db.execute("SHOW STORAGE")[-1].rows}
        tables = len(db.execute("SHOW TABLES")[-1].rows)
    finally:
        db.close()
    advice = _storage_advice(report, tables)
    if args.json:
        print(
            _json.dumps(
                {"path": str(path), "tables": tables, "storage": report, "advice": advice},
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    page_size = report.get("page_size", 4096)
    groups = (
        (
            "文件",
            (
                ("page_size", report.get("page_size", 0)),
                ("page_count", report.get("page_count", 0)),
                ("file_bytes", report.get("page_count", 0) * page_size),
                ("highest_live_page", report.get("highest_live_page", 0)),
                ("free_pages", report.get("free_pages", 0)),
                ("overflow_pages", report.get("overflow_pages", 0)),
                ("tail_free_pages", report.get("tail_free_pages", 0)),
            ),
        ),
        (
            "目录",
            (
                ("tables", tables),
                ("catalog_pages", report.get("catalog_pages", 0)),
                ("catalog_versions", report.get("catalog_versions", 0)),
                ("catalog_history_pages", report.get("catalog_history_pages", 0)),
                ("catalog_history_floor_version", report.get("catalog_history_floor_version", 0)),
                ("catalog_history_limit", report.get("catalog_history_limit", 0)),
                ("catalog_history_budget_pages", report.get("catalog_history_budget_pages", 0)),
            ),
        ),
    )
    print(f"LumenDB 空间账：{path}")
    for title, rows in groups:
        print(f"\n[{title}]")
        for name, value in rows:
            print(f"  {name:<32}{value}")
    print("\n[建议]")
    for line in advice:
        print(f"  - {line}")
    return 0


class _DiffUsageError(Exception):
    """``lumendb diff`` 的参数错误（不是数据库错误）。"""


def cmd_diff(args: argparse.Namespace) -> int:
    """``lumendb diff``：不写 SQL 也能看两版 schema 差异，或导出迁移脚本。

    默认比较「上一版 → 当前版」，也就是最近一次 schema 变更；``--from`` /
    ``--to`` 可以写版本号或 ``HEAD``。``--migration`` 输出可直接重放的 DDL
    脚本（注释行以 ``--`` 开头），``--json`` 给机器读，``--fail-on-diff``
    在有差异时返回 1（适合放进 CI 的 schema 漂移检查）。

    与 ``check`` 一样：打开数据目录会先跑崩溃恢复（会写盘），看到的是
    “重启之后”的状态。
    """
    import json as _json

    path = Path(args.path)
    if not path.exists():
        print(f"数据目录不存在：{path}")
        return 2

    def _version(value: Optional[str]) -> Optional[int]:
        """版本参数：整数或 ``HEAD``（None）；格式不对返回错误字符串。"""
        if value is None:
            return None
        text = str(value).strip().upper()
        if text in ("", "HEAD"):
            return None
        try:
            return int(text)
        except ValueError as exc:
            raise _DiffUsageError(f"版本号必须是整数或 HEAD，收到：{value}") from exc

    try:
        db = Database(path, pool_size=int(args.pool_size), read_only=True)
    except LumenError as exc:
        print(f"打不开 {path}：{exc}")
        return 2
    try:
        current = int(db.catalog.catalog_version)
        floor = int(db.catalog.history_floor_version)
        if current <= 0:
            print("这个数据目录还没有任何 schema 版本（没有建过表）")
            return 0
        # 没给 --from / --to 才走默认值：起点=上一版，终点=当前版。
        # 显式写 HEAD 必须等于当前版，不能被当成“没给”。
        base = (
            max(floor, current - 1)
            if args.from_version is None
            else _version(args.from_version)
        )
        target = current if args.to_version is None else _version(args.to_version)
        base = current if base is None else base
        target = current if target is None else target
        sql = f"SHOW CATALOG DIFF BETWEEN {base} AND {target}"
        if args.migration:
            sql += " AS MIGRATION"
        result = db.execute(sql)[-1]
    except _DiffUsageError as exc:
        print(str(exc))
        return 2
    except LumenError as exc:
        _report(exc)
        return 2
    finally:
        db.close()

    if args.json:
        print(
            _json.dumps(
                {
                    "path": str(path),
                    "base": base,
                    "target": target,
                    "columns": [c.name for c in result.columns],
                    "rows": [list(row) for row in result.rows],
                    "tag": result.tag,
                    "notice": result.notice,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
    elif args.migration:
        print(f"-- LumenDB schema 迁移：版本 {base} -> {target}（{path}）")
        for (statement,) in result.rows:
            if statement.startswith("--"):
                print(statement)
            else:
                print(f"{statement};")
        if result.notice:
            print(f"-- {result.notice}")
    else:
        print(f"LumenDB schema 差异：版本 {base} -> {target}（{path}）")
        _print_result(result, show_tag=False)
        if result.notice:
            print(result.notice)
    if args.fail_on_diff and result.rows:
        return 1
    return 0


def cmd_audit(args: argparse.Namespace) -> int:
    """自审计入口：委托给 lumendb.audit（只认子进程退出码）。"""
    from .audit import main as audit_main

    argv: list[str] = []
    if args.fast:
        argv.append("--fast")
    if args.full:
        argv.append("--full")
    if args.out is not None:
        argv.extend(["--out", str(args.out)])
    if getattr(args, "python", None) is not None:
        argv.extend(["--python", str(args.python)])
    return audit_main(argv)


def _parse_duration(text: str) -> int:
    """CLI 的 ``--retain-history``：规则与 SQL 的 RETAIN INTERVAL 共用一份。"""
    from .sql.duration import DurationError, parse_duration

    try:
        return parse_duration(text)
    except DurationError as exc:
        raise ValueError(str(exc)) from None


def _retention_us(args: argparse.Namespace) -> int:
    raw = getattr(args, "retain_history", None)
    if not raw:
        return 0
    return _parse_duration(raw) * 1_000_000


def _open_database(args: argparse.Namespace) -> Database:
    """按命令行参数打开数据库（三个子命令共用同一套 fence/只读语义）。"""
    return Database(
        args.path,
        pool_size=args.pool_size,
        read_only=bool(getattr(args, "read_only", False)),
        fence_path=getattr(args, "fence_path", None),
        node_id=getattr(args, "node_id", "primary"),
        concurrent_dml=bool(getattr(args, "concurrent_dml", False)),
        logical_savepoints=bool(getattr(args, "logical_savepoints", False)),
        vacuum_online_max_versions=int(
            getattr(args, "vacuum_online_max_versions", 250_000)
        ),
        async_commit_interval_ms=int(getattr(args, "async_commit_ms", 0)),
        catalog_history_limit=int(
            getattr(args, "catalog_history_limit", 1000)
        ),
        catalog_history_cache_bytes=int(
            getattr(args, "catalog_history_cache_bytes", 16 * 1024 * 1024)
        ),
        catalog_history_bytes=int(getattr(args, "catalog_history_bytes", 0)),
        history_retention_us=_retention_us(args),
        autovacuum=not bool(getattr(args, "no_autovacuum", False)),
        autovacuum_threshold=int(getattr(args, "autovacuum_threshold", 50)),
        autovacuum_scale_percent=int(
            getattr(args, "autovacuum_scale_percent", 10)
        ),
        autovacuum_pages=int(getattr(args, "autovacuum_pages", 0)),
        autovacuum_interval_ms=int(getattr(args, "autovacuum_interval_ms", 0)),
    )


def cmd_exec(args: argparse.Namespace) -> int:
    db = _open_database(args)
    try:
        code = 0
        for statement_sql in _split_input(args.sql):
            try:
                results = db.execute(statement_sql)
                for result in results:
                    _print_result(result)
            except LumenError as exc:
                _report(exc)
                code = 1
        return code
    finally:
        db.close()


def cmd_shell(args: argparse.Namespace) -> int:
    db = _open_database(args)
    print("LumenDB 交互式 shell。输入 SQL 以分号结束；\\q 退出，\\dt 查看表。")
    buffer: list[str] = []
    try:
        while True:
            prompt = "lumendb> " if not buffer else "      ..> "
            try:
                line = input(prompt)
            except (EOFError, KeyboardInterrupt):
                print()
                break

            stripped = line.strip()
            if not buffer:
                if stripped in ("\\q", "quit", "exit"):
                    break
                if stripped == "\\dt":
                    try:
                        result = db.execute_one("SHOW TABLES")
                        _print_result(result)
                    except LumenError as exc:
                        print(f"错误：{exc.message}")
                    continue
                if stripped in ("\\help", "\\h"):
                    print("\\dt 列出表；\\q 退出。SQL 以分号结束即可执行。")
                    continue
                if not stripped:
                    continue

            buffer.append(line)
            sql = "\n".join(buffer)
            if not sql.rstrip().endswith(";"):
                continue
            buffer.clear()

            try:
                for result in db.execute(sql):
                    _print_result(result)
            except LumenError as exc:
                print(f"错误：{exc.message}")
                if exc.detail:
                    print(f"DETAIL: {exc.detail}")
                if exc.hint:
                    print(f"HINT: {exc.hint}")
    finally:
        db.close()
    return 0


def cmd_serve(args: argparse.Namespace) -> int:
    db = _open_database(args)
    server = PGWireServer(db, host=args.host, port=args.port)
    try:
        asyncio.run(server.serve_forever())
    except KeyboardInterrupt:
        print("\n已停止")
    finally:
        db.close()
    return 0


def _split_input(sql: str) -> list[str]:
    """按分号切成语句，但跳过字符串字面量里的分号。"""
    statements: list[str] = []
    current: list[str] = []
    in_string = False
    for ch in sql:
        if ch == "'":
            in_string = not in_string
            current.append(ch)
            continue
        if ch == ";" and not in_string:
            text = "".join(current).strip()
            if text:
                statements.append(text)
            current = []
            continue
        current.append(ch)
    text = "".join(current).strip()
    if text:
        statements.append(text)
    return statements


def cmd_rejoin(args: argparse.Namespace) -> int:
    """把本地目录（曾是主库/旧副本）归档，再从新主库全量重建为只读副本。

    为什么必须全量：旧主库可能留下"分叉尾巴"（崩溃前已提交、从未复制出去
    的事务），页级增量重建只覆盖新主库 pageLSN 更新过的页，分叉页不会被覆盖。
    旧目录整体归档（默认同级 ``<name>.stale-<时间戳>``），不删除。
    """
    replica, archived = Replica.rejoin_from_server(
        args.host,
        args.port,
        args.path,
        archive_dir=args.archive_dir,
        token=args.token,
        compress=args.compress,
        binary_records=args.binary,
        replica_id=args.replica_id,
        timeout=args.timeout,
        resume=args.resume,
    )
    try:
        if archived is not None:
            print(f"旧目录已归档到：{archived}")
        else:
            print("目标目录原本为空，无需归档")
        print(
            f"已从 {args.host}:{args.port} 全量重建为只读副本，"
            f"applied_lsn={replica.applied_lsn}"
        )
    finally:
        replica.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="lumendb", description="LumenDB 命令行工具")
    sub = parser.add_subparsers(dest="command", required=True)

    for name, handler, help_text in (
        ("shell", cmd_shell, "进入交互式 shell"),
        ("exec", cmd_exec, "执行一条或多条 SQL"),
        ("serve", cmd_serve, "启动 PostgreSQL 协议服务端"),
        ("audit", cmd_audit, "自审计：测试/变异/账本/线程泄漏"),
    ):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--path", type=Path, default=Path("lumendb_data"), help="数据目录")
        p.add_argument("--pool-size", type=int, default=64, help="缓冲池页数")
        # 共享 fencing marker：给了就必须能挡住"重启后的旧主库"。
        # 之前这三个命令都不接受它，`Database(fence_path=...)` 的保护
        # 只有写代码的人才能用到，用 CLI 拉起的旧主库重启后照样能双写。
        p.add_argument(
            "--fence-path",
            type=Path,
            default=None,
            help="共享提升 marker（fence）路径；旧主库会据此拒绝写入",
        )
        p.add_argument(
            "--node-id",
            default="primary",
            help="本节点在 fence 里的身份（默认 primary）",
        )
        p.add_argument(
            "--read-only",
            action="store_true",
            help="以只读方式打开（副本/观察者）",
        )
        p.add_argument(
            "--concurrent-dml",
            action="store_true",
            help="开启并发 DML（opt-in；VACUUM 有活跃事务时转在线保 RID）",
        )
        p.add_argument(
            "--logical-savepoints",
            action="store_true",
            default=True,
            help="保存点走行级逻辑 undo（并发模式下默认开启，需配合 --concurrent-dml）",
        )
        p.add_argument(
            "--physical-savepoints",
            dest="logical_savepoints",
            action="store_false",
            help="关闭逻辑保存点，回到独占写者锁的物理页原像路径",
        )
        p.add_argument(
            "--vacuum-online-max-versions",
            type=int,
            default=250_000,
            help="在线 VACUUM 允许的物理版本上限（默认 250000，超限失败关闭）",
        )
        p.add_argument(
            "--autovacuum-threshold",
            type=int,
            default=50,
            help=(
                "自动回收的死行下限（默认 50）：一张表累积这么多死行后，"
                "下一条自动提交语句收尾时回收它"
            ),
        )
        p.add_argument(
            "--autovacuum-scale-percent",
            type=int,
            default=10,
            help=(
                "自动回收的死行比例阈值（默认 10，按表的统计行数算）；"
                "0 表示只看 --autovacuum-threshold"
            ),
        )
        p.add_argument(
            "--no-autovacuum",
            action="store_true",
            help="关闭自动回收，只允许显式 VACUUM",
        )
        p.add_argument(
            "--autovacuum-pages",
            type=int,
            default=0,
            help=(
                "自动回收一次最多收多少页（默认 0 = 整表回收）。非零时改走"
                "按页增量路径：不重排页、不重建索引，因此不必等其它事务退出，"
                "大表也不会被一次回收整个停顿"
            ),
        )
        p.add_argument(
            "--autovacuum-interval-ms",
            type=int,
            default=0,
            help=(
                "后台回收线程的 naptime 毫秒数（默认 0 = 不起线程，只在提交"
                "路径上顺手收）。非零时起一个 daemon 线程，睡够就扫一遍目录，"
                "把死行跨过阈值的表收掉；提交点记下欠账时也会提前叫醒它"
            ),
        )
        p.add_argument(
            "--async-commit-ms",
            type=int,
            default=0,
            help=(
                "异步提交：COMMIT 不等 fsync，后台最多每 N 毫秒刷一次"
                "（默认 0 = 同步提交；掉电会丢最后 N 毫秒的已确认事务）"
            ),
        )
        p.add_argument(
            "--retain-history",
            default=None,
            metavar="DURATION",
            help=(
                "自动保留最近这么久的历史（90s/30m/24h/7d）；VACUUM 不再推进到最新，"
                "默认不开启"
            ),
        )
        p.add_argument(
            "--catalog-history-limit",
            type=int,
            default=1000,
            help="保留最近多少个 catalog 版本（默认 1000；更老版本的目录页回收）",
        )
        p.add_argument(
            "--catalog-history-bytes",
            type=int,
            default=0,
            help=(
                "目录版本历史的页数预算（默认 0 = 只按版本数裁剪）；"
                "超预算时在写下一版前把保留窗口收窄"
            ),
        )
        p.add_argument(
            "--catalog-history-cache-bytes",
            type=int,
            default=16 * 1024 * 1024,
            help=(
                "SHOW CATALOG VERSIONS 整窗投影缓存上限（默认 16MiB；"
                "0 关闭，装不下时整窗不缓存）"
            ),
        )
        if name == "exec":
            p.add_argument("sql", help="要执行的 SQL")
        if name == "serve":
            p.add_argument("--host", default="127.0.0.1")
            p.add_argument("--port", type=int, default=5432)
        if name == "audit":
            p.add_argument("--fast", action="store_true", help="跳过全量测试")
            p.add_argument("--full", action="store_true", help="追加真跑变异（分钟级）")
            p.add_argument("--out", type=Path, default=None, help="把报告写到文件")
            p.add_argument(
                "--python",
                default=None,
                help="跑 pytest 的解释器（默认自动挑能跑 pytest 的那个）",
            )
        p.set_defaults(handler=handler)

    # 重新加入集群：不与上面三个共用 --fence-path / --node-id / --read-only
    # （重建之后本来就是一个只读副本，fence 由新主库持有）。
    p = sub.add_parser(
        "check",
        help="数据目录完整性检查（崩溃后跑一遍：B+树/索引/外键/空闲表/账本/目录版本链）",
    )
    p.add_argument("--path", type=Path, default=Path("lumendb_data"), help="数据目录")
    p.add_argument("--pool-size", type=int, default=64, help="缓冲池页数")
    p.add_argument(
        "--deep",
        action="store_true",
        help="把版本窗口里每一版目录负载都解压校验（默认只解当前版）",
    )
    p.add_argument("--json", action="store_true", help="输出 JSON（便于脚本处理）")
    p.set_defaults(handler=cmd_check)

    p = sub.add_parser(
        "storage", help="看空间账：文件页数、空闲/尾页、目录版本账与建议"
    )
    p.add_argument("--path", type=Path, default=Path("lumendb_data"), help="数据目录")
    p.add_argument("--pool-size", type=int, default=64, help="缓冲池页数")
    p.add_argument("--json", action="store_true", help="输出 JSON（便于脚本处理）")
    p.set_defaults(handler=cmd_storage)

    p = sub.add_parser(
        "diff",
        help="两版 schema 的差异；--migration 导出可重放的迁移脚本",
    )
    p.add_argument("--path", type=Path, default=Path("lumendb_data"), help="数据目录")
    p.add_argument("--pool-size", type=int, default=64, help="缓冲池页数")
    p.add_argument(
        "--from",
        dest="from_version",
        default=None,
        help="起点版本号或 HEAD（默认上一版）",
    )
    p.add_argument(
        "--to",
        dest="to_version",
        default=None,
        help="终点版本号或 HEAD（默认当前版）",
    )
    p.add_argument(
        "--migration",
        action="store_true",
        help="输出可执行的迁移脚本而不是差异表",
    )
    p.add_argument("--json", action="store_true", help="输出 JSON（便于脚本处理）")
    p.add_argument(
        "--fail-on-diff",
        action="store_true",
        help="有差异时退出码 1（用于 CI 的 schema 漂移检查）",
    )
    p.set_defaults(handler=cmd_diff)

    p = sub.add_parser(
        "rejoin", help="归档本地目录并从新主库全量重建为只读副本"
    )
    p.add_argument(
        "--path", type=Path, default=Path("lumendb_data"), help="本地数据目录（会被归档）"
    )
    p.add_argument("--host", required=True, help="新主库地址")
    p.add_argument("--port", type=int, required=True, help="新主库复制流端口")
    p.add_argument(
        "--archive-dir",
        type=Path,
        default=None,
        help="旧目录归档位置（默认同级 <name>.stale-<时间戳>）",
    )
    p.add_argument("--token", default=None, help="复制流共享 token")
    p.add_argument("--replica-id", default=None, help="槽位 id")
    p.add_argument("--compress", action="store_true", help="复制流走 zlib")
    p.add_argument("--binary", action="store_true", help="记录走二进制帧")
    p.add_argument(
        "--resume",
        action="store_true",
        help="接着上次没传完的基准备份继续（目录里只有半份下载时生效）",
    )
    p.add_argument("--timeout", type=float, default=10.0)
    p.set_defaults(handler=cmd_rejoin)
    return parser


def _report(exc: LumenError) -> None:
    print(f"错误：{exc.message}", file=sys.stderr)
    if exc.detail:
        print(f"DETAIL: {exc.detail}", file=sys.stderr)
    if exc.hint:
        print(f"HINT: {exc.hint}", file=sys.stderr)


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.handler(args)
    except LumenError as exc:
        # 打开数据库本身也可能被拒（被 fence 的旧主库、目录被另一个进程占用、
        # 只读库的写语句……）。这些是预期内的用户错误，不应该甩 traceback。
        _report(exc)
        return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
