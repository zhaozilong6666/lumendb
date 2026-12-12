"""tools.project_memory 的语义测试：分词、BM25、衰减、去重、数字冲突、证据校验。"""

from __future__ import annotations

import json
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from tools.project_memory import (
    BM25,
    Fact,
    Ledger,
    _parse_when,
    _readme_checklist,
    contract_findings,
    extract_metrics,
    facts_from_git,
    find_git,
    jaccard,
    search,
    simhash,
    tokenize,
    verify_fact,
    _tokens,
)


def _fact(
    fact_id: str,
    claim: str,
    *,
    created: str | None = None,
    tags=(),
    evidence=(),
    kind="measurement",
    supersedes=None,
):
    return Fact(
        id=fact_id,
        kind=kind,
        claim=claim,
        created=created or datetime.now().astimezone().replace(microsecond=0).isoformat(),
        tags=list(tags),
        evidence=list(evidence),
        supersedes=supersedes,
    )


def test_tokenize_keeps_identifiers_and_splits_cjk():
    tokens = tokenize("btree._scan_range 把等值当范围")
    assert "btree._scan_range" in tokens
    assert "scan" in tokens and "range" in tokens
    assert "等值" in tokens
    # 中文既有单字也有二元组
    assert "等" in tokens
    assert "把等" in tokens or "等值" in tokens


def test_jaccard_and_simhash_flag_near_duplicates(tmp_path):
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    first = _fact("a", "解析缓存把参数化点查从 0.149ms 降到 0.096ms", tags=["perf"])
    second = _fact("b", "解析缓存把参数化点查从 0.149ms 降到 0.096ms（同一条 SQL）", tags=["perf"])
    ledger.append(first)
    assert jaccard(_tokens(first.search_text()), _tokens(second.search_text())) > 0.8
    assert [f.id for f in ledger.near_duplicates(second)] == ["a"]
    unrelated = _fact("c", "副本切换事务边界，避免索引页错位", tags=["replication"])
    assert ledger.near_duplicates(unrelated) == []


def test_bm25_prefers_exact_identifier():
    facts = [
        _fact("a", "解析缓存提交 dcab1b6 把点查降到 0.096ms", tags=["perf"]),
        _fact("b", "外键子表插入是最慢的基准项", tags=["bench"]),
    ]
    hits = search(facts, "dcab1b6", top_k=2, half_life_days=10**6)
    assert hits and hits[0]["fact"].id == "a"
    assert hits[0]["bm25"] > 0


def test_time_decay_prefers_newer_fact():
    now = datetime.now().astimezone()
    old = _fact("old", "点查 0.47ms", created=(now - timedelta(days=400)).isoformat())
    new = _fact("new", "点查 0.47ms", created=(now - timedelta(days=1)).isoformat())
    hits = search([old, new], "点查 0.47ms", top_k=2, half_life_days=120, now=now)
    assert [h["fact"].id for h in hits] == ["new", "old"]
    assert hits[0]["decay"] > hits[1]["decay"]
    # 原始 BM25 分相同，差异只来自衰减
    assert abs(hits[0]["bm25"] - hits[1]["bm25"]) < 1e-9


def test_number_conflict_detected_between_stale_measurements(tmp_path):
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(_fact("a", "索引点查 0.13 ms/次，全表 10.2ms/次", tags=["bench", "point-lookup"]))
    fresh = _fact("b", "索引点查 0.47 ms/次，全表 48ms/次", tags=["bench", "point-lookup"])
    conflicts = ledger.number_conflicts(fresh)
    assert conflicts, "同一主题下 0.13 vs 0.47 应该报警"
    other = conflicts[0][0]
    assert other.id == "a"
    # 完全不同的主题不该互相报警
    unrelated = _fact("c", "VACUUM 32ms 回收 500 个死版本", tags=["vacuum"])
    assert ledger.number_conflicts(unrelated) == []


def test_extract_metrics_only_counts_units():
    assert extract_metrics("0.149ms → 0.096ms（−35.6%）") == [
        (0.149, "ms"),
        (0.096, "ms"),
        (35.6, "%"),
    ]
    # 行号、提交哈希、纯数字都不算指标
    assert extract_metrics("database.py:364 与 d105d1b，1289 passed") == []


def test_ledger_is_append_only_and_reloadable(tmp_path):
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    first = _fact("a", "第一条")
    ledger.append(first)
    ledger.append(_fact("b", "第二条"))
    reloaded = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    assert [f.id for f in reloaded.facts] == ["a", "b"]
    # 文件是逐行 JSON，便于 diff
    lines = (tmp_path / "ledger.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0])["claim"] == "第一条"


def test_verify_file_anchor(tmp_path):
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "mod.py").write_text("def _parse_sql_cached(sql):\n    pass\n", encoding="utf-8")
    ok_fact = _fact(
        "a",
        "解析缓存存在",
        evidence=[{"type": "file", "value": "pkg/mod.py", "anchor": "_parse_sql_cached"}],
    )
    status, details = verify_fact(ok_fact, root=tmp_path)
    assert status == "ok" and details[0]["status"] == "ok"

    stale = _fact(
        "b",
        "锚点已消失",
        evidence=[{"type": "file", "value": "pkg/mod.py", "anchor": "lru_cache"}],
    )
    status, details = verify_fact(stale, root=tmp_path)
    assert status == "failed" and "找不到锚点" in details[0]["detail"]

    missing = _fact(
        "c",
        "文件被删",
        evidence=[{"type": "file", "value": "pkg/gone.py", "anchor": ""}],
    )
    assert verify_fact(missing, root=tmp_path)[0] == "failed"


def test_verify_commit_against_temp_repo(tmp_path):
    git = find_git()
    if not git:
        pytest.skip("本机没有 git")
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run([git, "-C", str(repo), "init", "-q"], check=True)
    (repo / "a.txt").write_text("hello\n", encoding="utf-8")
    subprocess.run([git, "-C", str(repo), "add", "a.txt"], check=True)
    subprocess.run(
        [git, "-C", str(repo), "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-qm", "first"],
        check=True,
    )
    head = subprocess.run(
        [git, "-C", str(repo), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()

    good = _fact("a", "提交存在", evidence=[{"type": "commit", "value": head}])
    assert verify_fact(good, root=repo)[0] == "ok"

    bad = _fact("b", "提交不存在", evidence=[{"type": "commit", "value": "0" * 40}])
    assert verify_fact(bad, root=repo)[0] == "failed"


def test_ingest_git_marks_commits_verified_and_dedupes(tmp_path):
    git = find_git()
    if not git:
        pytest.skip("本机没有 git")
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run([git, "-C", str(repo), "init", "-q"], check=True)
    for name, message in (("a.txt", "perf(parser): 解析缓存"), ("b.txt", "fix(replica): 事务边界")):
        (repo / name).write_text(name, encoding="utf-8")
        subprocess.run([git, "-C", str(repo), "add", name], check=True)
        subprocess.run(
            [git, "-C", str(repo), "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-qm", message],
            check=True,
        )
    ledger = Ledger(tmp_path / "ledger.jsonl", root=repo)
    fresh = facts_from_git(repo, "-5", ledger)
    assert len(fresh) == 2
    assert all(f.kind == "commit" and f.confidence == "verified" for f in fresh)
    assert {f.claim for f in fresh} == {"perf(parser): 解析缓存", "fix(replica): 事务边界"}
    assert any("perf" in f.tags for f in fresh)
    for fact in fresh:
        ledger.append(fact)
    assert facts_from_git(repo, "-5", ledger) == [], "同一提交不该灌第二遍"


def test_search_respects_kind_and_tag_filters():
    facts = [
        _fact("a", "索引点查 0.47ms", tags=["bench"], kind="measurement"),
        _fact("b", "索引 latch 暂不做", tags=["concurrency"], kind="decision"),
    ]
    hits = search(facts, "索引", top_k=5, kind="decision", half_life_days=10**6)
    assert [h["fact"].id for h in hits] == ["b"]
    hits = search(facts, "索引", top_k=5, tag="bench", half_life_days=10**6)
    assert [h["fact"].id for h in hits] == ["a"]


def test_cli_add_with_evidence_round_trips(tmp_path, capsys):
    """argparse 的 type 已把 --evidence 变成 dict，cmd_add 不能再解析一次。"""
    from tools.project_memory import main

    ledger = tmp_path / "ledger.jsonl"
    code = main(
        [
            "--ledger", str(ledger),
            "--root", str(tmp_path),
            "add",
            "--kind", "measurement",
            "--claim", "点查 0.47ms",
            "--tags", "bench",
            "--evidence", "commit:abc1234",
            "--evidence", "file:README.md:量级参考",
        ]
    )
    assert code == 0
    loaded = Ledger(ledger, root=tmp_path)
    assert len(loaded.facts) == 1
    fact = loaded.facts[0]
    assert [e["type"] for e in fact.evidence] == ["commit", "file"]
    assert fact.evidence[0]["value"] == "abc1234"
    assert fact.evidence[1]["anchor"] == "量级参考"


def test_verify_treats_cleaned_tmp_log_as_manual(tmp_path, capsys):
    """临时日志被 /tmp 清理不代表事实失效，但也不能算已验证。"""
    from tools.project_memory import main

    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(_fact("m", "跑过一次全量", evidence=[{"type": "file", "value": "/tmp/never-existed.log", "anchor": ""}]))
    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "verify", "--check"]) == 0
    out = capsys.readouterr().out
    assert "manual" in out


def test_verify_check_skips_superseded_history(tmp_path, capsys):
    """被取代的旧记录可以带失效证据，但不该永久挡住只读审计。"""
    from tools.project_memory import main

    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(_fact("bad-old", "旧结论", evidence=[{"type": "bogus", "value": "x", "anchor": ""}]))
    ledger.append(_fact("new", "新结论", evidence=[], supersedes="bad-old"))
    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "verify", "--check"]) == 0
    out = capsys.readouterr().out
    assert "bad-old" not in out
    assert "new" in out
    # 显式点名仍可复核历史记录
    assert main(
        ["--ledger", str(ledger.path), "--root", str(tmp_path), "verify", "--check", "--ids", "bad-old"]
    ) == 1


def test_number_conflicts_ignores_fact_being_superseded(tmp_path):
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    old = _fact("old", "外键子表插入 374 行/秒", tags=["bench"])
    ledger.append(old)
    new = _fact("new", "外键子表插入 1199 行/秒", tags=["bench"], supersedes="old")
    assert ledger.number_conflicts(new) == []
    # 没有 supersedes 时仍应报警：374 vs 1199 差超过 25%
    unrelated = _fact("other", "外键子表插入 1199 行/秒", tags=["bench"])
    assert ledger.number_conflicts(unrelated)


def test_status_hides_open_question_answered_by_supersedes(tmp_path, capsys):
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(_fact("q1", "绑定计划缓存是否值得做", kind="open_question", tags=["perf"]))
    ledger.append(
        _fact(
            "a1", "计划缓存已落地，同一 SQL 点查 −38.5%",
            kind="measurement", tags=["perf"], supersedes="q1",
        )
    )
    from tools.project_memory import main

    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "status"]) == 0
    out = capsys.readouterr().out
    assert "未决问题" not in out
    assert "绑定计划缓存是否值得做" not in out


def test_status_command_summarizes_project(tmp_path, capsys):
    git = find_git()
    if not git:
        pytest.skip("本机没有 git")
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run([git, "-C", str(repo), "init", "-q"], check=True)
    (repo / "a.txt").write_text("x", encoding="utf-8")
    subprocess.run([git, "-C", str(repo), "add", "a.txt"], check=True)
    subprocess.run(
        [git, "-C", str(repo), "-c", "user.email=t@t", "-c", "user.name=t",
         "commit", "-qm", "feat(replica): 事务边界"],
        check=True,
    )
    head = subprocess.run(
        [git, "-C", str(repo), "rev-parse", "--short", "HEAD"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()

    ledger = Ledger(tmp_path / "ledger.jsonl", root=repo)
    ledger.append(_fact("q1", "本地提交是否 push 到远端，等待确认", kind="open_question", tags=["git"]))
    ledger.append(
        _fact(
            "t1", "全量测试 1302 passed（182.9s）",
            kind="measurement", tags=["tests"],
            evidence=[{"type": "commit", "value": head}],
        )
    )

    from tools.project_memory import main

    assert main(["--ledger", str(ledger.path), "--root", str(repo), "status"]) == 0
    out = capsys.readouterr().out
    assert "项目状态" in out
    assert head in out
    assert "未决问题（1）" in out
    assert "1302" in out
    assert "校验" in out


def test_number_conflicts_does_not_self_flag_before_after(tmp_path):
    """一条 claim 里"从 A 到 B"的前后两个数字不是自相矛盾。"""
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    fact = _fact("a", "内部页缓存点查 303.9us -> 215.8us，+29.0%", tags=["perf", "btree"])
    ledger.append(fact)
    assert ledger.number_conflicts(fact) == []


def test_conflicts_skip_fact_superseded_by_third_party(tmp_path):
    """被第三条记录取代的旧值，不该再和有效记录报数字冲突。"""
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(_fact("a", "外键子表插入 1199 行/秒", tags=["bench"]))
    ledger.append(_fact("b", "外键子表插入 374 行/秒", tags=["bench"]))
    ledger.append(_fact("c", "外键子表插入 1199 行/秒", tags=["bench"], supersedes="b"))

    from tools.project_memory import _iter_number_conflicts

    assert _iter_number_conflicts(ledger) == []


def test_digest_command_aggregates_and_hides_superseded(tmp_path, capsys):
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(_fact("q1", "是否 push 到远端", kind="open_question", tags=["git"]))
    ledger.append(
        _fact("m1", "点查 0.096ms", tags=["perf"],
              created="2026-11-17T10:00:00+08:00")
    )
    ledger.append(
        _fact("m2", "点查 0.047ms", tags=["perf"],
              created="2026-11-18T10:00:00+08:00", supersedes="m1")
    )

    from tools.project_memory import main

    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "digest"]) == 0
    out = capsys.readouterr().out
    assert "未决问题" in out
    assert "是否 push 到远端" in out
    assert "0.047ms" in out
    assert "0.096ms" not in out, "被 supersedes 的旧结论不该出现在最新结论里"


def test_readme_checklist_only_counts_roadmap_section(tmp_path):
    (tmp_path / "README.md").write_text(
        "\n".join(
            [
                "# LumenDB",
                "",
                "## 路线图",
                "- [x] 页式存储",
                "- [ ] 完整 commit index 协商",
                "- [x] B+ 树索引",
                "",
                "## 其他",
                "- [ ] 这个不算路线图项",
            ]
        ),
        encoding="utf-8",
    )
    done, open_ = _readme_checklist(tmp_path)
    assert done == ["页式存储", "B+ 树索引"]
    assert open_ == ["完整 commit index 协商"]


def test_roadmap_command_links_open_item_to_ledger(tmp_path, capsys):
    (tmp_path / "README.md").write_text(
        "\n".join(
            [
                "## 路线图",
                "- [x] 已完成项",
                "- [ ] 分歧尾巴截断",
            ]
        ),
        encoding="utf-8",
    )
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(
        _fact("r1", "分歧尾巴截断暂不做，重建兜底", kind="decision", tags=["replication"])
    )
    ledger.append(_fact("q1", "是否 push 到远端", kind="open_question", tags=["git"]))

    from tools.project_memory import main

    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "roadmap"]) == 0
    out = capsys.readouterr().out
    assert "完成 1，未完成 1" in out
    assert "分歧尾巴截断" in out
    assert "r1" in out, "未完成项应关联到账本里最近的讨论记录"
    assert "是否 push 到远端" in out, "阻塞项（open_question）应被列出"


def test_drift_command_flags_stale_and_skips_milestone(tmp_path, capsys):
    (tmp_path / "docs").mkdir(exist_ok=True)
    (tmp_path / "docs" / "roadmap.md").write_text(
        "## 当前基线\n- 全量测试：1285 passed。\n", encoding="utf-8"
    )
    (tmp_path / "docs" / "foreign-key-milestone.md").write_text(
        "- 全量测试：**959 passed**\n", encoding="utf-8"
    )
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(
        _fact("t1", "全量测试 1318 passed", tags=["tests"],
              created="2026-11-18T10:00:00+08:00")
    )

    from tools.project_memory import main

    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "drift"]) == 1
    out = capsys.readouterr().out
    assert "roadmap.md:2" in out and "1285" in out, "活文档里的旧测试数应被揪出"
    assert "959" not in out, "milestone 冻结快照不该被当漂移"


def test_drift_accepts_both_serial_and_concurrent_counts(tmp_path, capsys):
    """同一条账本记录给了两个模式的数量时，文档写两个都不算漂移。

    文档本来就要同时写"串行 N passed；并发 M passed + K skipped"。早期
    对账只认记录里的第一个数字，于是并发那行永远被判成漂移——逼着人删掉
    真实数据去迁就检查器。合法的数字是这条记录里出现的**全部**数量。
    """
    (tmp_path / "docs").mkdir(exist_ok=True)
    (tmp_path / "docs" / "roadmap.md").write_text(
        "## 当前基线\n- 全量测试：3034 passed（串行）；并发 3029 passed + 5 skipped。\n",
        encoding="utf-8",
    )
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(
        _fact(
            "t1",
            "全量测试 3034 passed（串行）；并发 3029 passed + 5 skipped",
            tags=["tests"],
            created="2026-12-11T10:00:00+08:00",
        )
    )

    from tools.project_memory import main

    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "drift"]) == 0
    out = capsys.readouterr().out
    assert "3029" in out and "3034" in out, "两个模式的数量都应被认作最新值"


def test_drift_ignores_a_test_run_record_without_the_tests_tag(tmp_path, capsys):
    """``add --kind measurement`` 不给 ``--tags tests`` 时，drift 看不见这条记录。

    这是个真实踩过的坑：刚跑完全量测试，账本记下新数字，文档也改对了，
    但 ``add`` 默认不带 tags，``_latest_test_run`` 只认 tags 含 tests/ci
    的记录，于是 drift 退回到上一条旧基线，把正确的文档判成漂移。
    这里把"没有 tags 的记录不被采信"钉住——想让它参与对账，就得打标签。
    """
    (tmp_path / "docs").mkdir(exist_ok=True)
    (tmp_path / "docs" / "roadmap.md").write_text(
        "## 当前基线\n- 全量测试：3057 passed。\n", encoding="utf-8"
    )
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(
        _fact("old", "全量测试 3051 passed", tags=["tests"], created="2026-12-11T10:00:00+08:00")
    )
    ledger.append(
        _fact("new", "全量测试 3057 passed", tags=[], created="2026-12-12T10:00:00+08:00")
    )

    from tools.project_memory import main

    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "drift"]) == 1
    out = capsys.readouterr().out
    assert "3051" in out, "没有 tests 标签的记录不该被当成最新测试结果"


def test_drift_still_flags_number_outside_the_ledger_record(tmp_path, capsys):
    """放宽到"多个数字"不等于放行任意数字：没被记录过的数仍然算漂移。"""
    (tmp_path / "docs").mkdir(exist_ok=True)
    (tmp_path / "docs" / "roadmap.md").write_text(
        "## 当前基线\n- 全量测试：3034 passed；并发 3029 passed；旧记录 2999 passed。\n",
        encoding="utf-8",
    )
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(
        _fact(
            "t1",
            "全量测试 3034 passed（串行）；并发 3029 passed + 5 skipped",
            tags=["tests"],
            created="2026-12-11T10:00:00+08:00",
        )
    )

    from tools.project_memory import main

    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "drift"]) == 1
    out = capsys.readouterr().out
    # 只看缩进的漂移行：抬头会列出合法数字，那不是漂移。
    listed = [line for line in out.splitlines() if line.startswith("  ")]
    assert any("2999" in line for line in listed), out
    assert not any("3034" in line or "3029" in line for line in listed), out


def test_drift_ignores_historical_numbers_outside_the_baseline(tmp_path, capsys):
    """变更日志里的旧测试数不是漂移——那是当时的事实。

    `docs/roadmap.md` 的"当前基线"只占开头一节，后面几万字的变更日志记着
    每一轮跑完的数字。整份文件一起扫，等于要求每次跑测试都回去把历史记录
    改一遍，否则 `drift` 返回 1 直接挡住门禁；早先只有三两个变更条目时没人
    在意，攒到几十条之后每次都会被判红。
    """
    (tmp_path / "docs").mkdir(exist_ok=True)
    (tmp_path / "docs" / "roadmap.md").write_text(
        "# 路线图\n"
        "\n"
        "## 当前基线\n"
        "- 全量测试：3044 passed（串行）；并发 3039 passed + 5 skipped。\n"
        "\n"
        "## 分层路线\n"
        "\n"
        "2026-12-11 某轮收尾：现在串行 3038 passed、并发 3033 passed。\n",
        encoding="utf-8",
    )
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(
        _fact(
            "t1",
            "全量测试 3044 passed（串行）；并发 3039 passed + 5 skipped",
            tags=["tests"],
            created="2026-12-12T10:00:00+08:00",
        )
    )

    from tools.project_memory import main

    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "drift"]) == 0
    out = capsys.readouterr().out
    assert "3038" not in out and "3033" not in out, out


def test_drift_still_flags_a_stale_number_inside_the_baseline(tmp_path, capsys):
    """只扫基线不等于不扫：基线里写错数仍然要被揪出来。"""
    (tmp_path / "docs").mkdir(exist_ok=True)
    (tmp_path / "docs" / "roadmap.md").write_text(
        "# 路线图\n"
        "\n"
        "## 当前基线\n"
        "- 全量测试：3038 passed（串行）。\n"
        "\n"
        "## 分层路线\n"
        "\n"
        "2026-12-11 现在串行 3038 passed。\n",
        encoding="utf-8",
    )
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(
        _fact("t1", "全量测试 3044 passed", tags=["tests"],
              created="2026-12-12T10:00:00+08:00")
    )

    from tools.project_memory import main

    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "drift"]) == 1
    out = capsys.readouterr().out
    listed = [line for line in out.splitlines() if line.startswith("  ")]
    assert len(listed) == 1, out
    assert "roadmap.md:4" in listed[0], out


def test_plan_command_orders_p0_to_p3(tmp_path, capsys):
    (tmp_path / "README.md").write_text(
        "## 路线图\n- [ ] 分歧尾巴截断\n", encoding="utf-8"
    )
    ledger = Ledger(tmp_path / "ledger.jsonl", root=tmp_path)
    ledger.append(_fact("q1", "是否 push 到远端", kind="open_question", tags=["git"]))
    ledger.append(
        _fact("r1", "分歧尾巴截断暂不做，重建兜底", kind="decision", tags=["replication"])
    )

    from tools.project_memory import main

    assert main(["--ledger", str(ledger.path), "--root", str(tmp_path), "plan"]) == 0
    out = capsys.readouterr().out
    assert "[P0]" in out and "是否 push 到远端" in out
    assert "[P1]" in out and "[P2]" in out
    assert "[P3]" in out and "分歧尾巴截断" in out


def test_contract_findings_ignores_non_external():
    fact = _fact("d1", "某内部决策", kind="decision")
    assert contract_findings(fact) == []


def test_contract_findings_requires_source_for_external():
    fact = _fact("e1", "PG 的 RI 触发器用 SnapshotDirty", kind="external")
    fact.verified_at = datetime.now().astimezone().isoformat()
    findings = contract_findings(fact)
    assert any(f["status"] == "failed" and f["value"] == "source" for f in findings)


def test_contract_findings_flags_stale_external():
    fact = _fact("e2", "某外部规范", kind="external")
    fact.source = "https://example.com/spec"
    fact.verified_at = (datetime.now().astimezone() - timedelta(days=400)).isoformat()
    findings = contract_findings(fact)
    assert any(f["status"] == "partial" and "未核对" in f["detail"] for f in findings)


def test_contract_findings_flags_future_verified_at():
    fact = _fact("e3", "某外部规范", kind="external")
    fact.source = "https://example.com/spec"
    fact.verified_at = (datetime.now().astimezone() + timedelta(days=1)).isoformat()
    findings = contract_findings(fact)
    assert any(f["status"] == "failed" and "未来" in f["detail"] for f in findings)


def test_add_external_without_source_rejected(tmp_path, capsys):
    from tools.project_memory import main

    ledger = tmp_path / "ledger.jsonl"
    rc = main(
        [
            "--ledger", str(ledger), "--root", str(tmp_path),
            "add", "--kind", "external",
            "--claim", "PG 的某外部语义",
            "--tags", "postgres",
        ]
    )
    assert rc == 2
    assert "source" in capsys.readouterr().err


def test_add_external_with_source_round_trips(tmp_path, capsys):
    from tools.project_memory import main

    ledger = tmp_path / "ledger.jsonl"
    rc = main(
        [
            "--ledger", str(ledger), "--root", str(tmp_path),
            "add", "--kind", "external",
            "--claim", "PG 的 RI 触发器用 SnapshotDirty",
            "--tags", "postgres",
            "--source", "https://example.com/ri-trigger",
        ]
    )
    assert rc == 0
    loaded = Ledger(ledger, root=tmp_path)
    assert loaded.facts[-1].source == "https://example.com/ri-trigger"
    assert loaded.facts[-1].verified_at





def test_verify_external_evidence_is_partial_not_failed():
    """CI URL 在离线门禁里读不到，不能把"无法核对"记成"事实是假的"。"""
    fact = _fact(
        "ci",
        "CI run 四矩阵全绿",
        evidence=[{"type": "external", "value": "https://example.com/run/1"}],
    )
    status, details = verify_fact(fact, root=Path("."))
    assert status == "partial"
    assert details[0]["status"] == "external"
    assert "离线未核对" in details[0]["detail"]


def test_verify_check_is_read_only_and_only_fails_on_real_evidence(tmp_path, capsys):
    from tools.project_memory import main

    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / "mod.py").write_text("def present():\n    pass\n", encoding="utf-8")
    ledger = tmp_path / "ledger.jsonl"
    ledger.write_text(
        json.dumps(
            _fact(
                "good",
                "文件锚点存在",
                evidence=[
                    {"type": "file", "value": "pkg/mod.py", "anchor": "def present"},
                    {"type": "external", "value": "https://example.com/ci/1"},
                ],
            ).to_dict(),
            ensure_ascii=False,
        )
        + "\n",
        encoding="utf-8",
    )
    before = ledger.read_bytes()
    assert main(["--ledger", str(ledger), "--root", str(tmp_path), "verify", "--check"]) == 0
    assert ledger.read_bytes() == before, "--check 不能改写账本"
    out = capsys.readouterr().out
    assert "失败 0 条" in out

    bad = _fact(
        "bad",
        "锚点已消失",
        evidence=[{"type": "file", "value": "pkg/mod.py", "anchor": "def gone"}],
    )
    with ledger.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(bad.to_dict(), ensure_ascii=False) + "\n")
    assert main(["--ledger", str(ledger), "--root", str(tmp_path), "verify", "--check"]) == 1


def test_has_support_counts_external_source_as_evidence():
    """外部事实的支撑在 source + verified_at 上，不在 evidence 列表里。

    只看 evidence 会把每一条 CI run 记录都标成"无证据"，告警长期常亮，
    真正的问题反而被淹掉。
    """
    from tools.project_memory import has_support

    ci = _fact("ci", "CI #1 全绿", kind="external")
    assert not has_support(ci), "既没 evidence 也没 source，就是没支撑"

    ci.source = "https://github.com/o/r/actions/runs/1"
    assert not has_support(ci), "只有 URL 没有核对时间，仍不算支撑"

    ci.verified_at = "2026-12-11T19:00:00+08:00"
    assert has_support(ci)

    # 仓库内事实不享受这条豁免：它必须给出可打锚点的证据。
    inner = _fact("m", "某次测量")
    inner.source = "https://example.com/x"
    inner.verified_at = "2026-12-11T19:00:00+08:00"
    assert not has_support(inner)


def test_plan_ignores_superseded_facts(tmp_path, capsys):
    """被替代的旧记录不该继续出现在行动清单里。"""
    from tools.project_memory import main

    ledger = tmp_path / "ledger.jsonl"
    rows = [
        _fact("old", "全量 1685 passed", tags=["tests"], kind="measurement"),
        _fact(
            "new",
            "全量 3036 passed",
            tags=["tests"],
            kind="measurement",
            evidence=[{"type": "file", "value": "docs/roadmap.md"}],
            supersedes="old",
        ),
    ]
    ledger.write_text(
        "".join(json.dumps(r.to_dict(), ensure_ascii=False) + "\n" for r in rows),
        encoding="utf-8",
    )
    assert main(["--ledger", str(ledger), "--root", str(tmp_path), "plan"]) == 0
    out = capsys.readouterr().out
    assert "[P1] 需要修：无" in out
    assert "old" not in out.split("[P1]")[1].split("[P2]")[0]
