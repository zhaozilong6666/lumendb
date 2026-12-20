# AGENTS.md — LumenDB

## Python 环境（重要）
本项目已建 `.venv`（Python 3.12，由 uv 创建，已装 `.[dev]`）。**一律用项目虚拟环境**，不要用全局 `python` / `pytest`：

- `.\.venv\Scripts\python.exe -m pytest -q`（3132 项测试，约 7 分钟；`-ra --strict-markers -p no:cacheprovider` 已在 pyproject）
- 其余脚本（`scripts/gates.py` 等）同理：`.\.venv\Scripts\python.exe scripts\gates.py`

bash/MSYS 里路径写 `.venv/Scripts/python.exe`；或者用 `uv run --no-sync <cmd>`（uv 会自动选中本目录的 `.venv`）。
依赖：`uv pip install -e ".[dev]"`。包源已在 `C:\Users\34877\AppData\Roaming\uv\uv.toml` 配了清华镜像。
注意：`.gitignore` 的 `*.lock` 默认忽略锁文件，已加 `!uv.lock` 例外；改依赖后记得把 `uv.lock` 一起提交。

## 协作协议（所有 agent 必须遵守）
本项目由多个 agent 并行推进。动手改文件前必须先拿写租约，收工必须走门禁+归因提交：

1. 开工：`ops session open -p lumendb --agent <agent> --model <当前真实模型名> --task "<这次干什么>"`
   （租约过期报「需要显式 --steal」时，确认旧写手已走再加 `--steal`；模型名照实填，不要编。）
2. 收工：`ops gate run -p lumendb --tier std` → `ops claims check -p lumendb` → `ops commit -p lumendb -a -m "..."` → `ops session close -p lumendb`（红着收工加 `--wip --reason`）。
3. `.git/hooks/pre-commit` 是**硬约束**：没有有效租约/进行中会话/最近门禁绿且工作树未变，`git commit` 会被直接拦下（退出码 1）。被拦就补 `ops session open` 或 `ops gate run`，不要惯用 `--no-verify` 绕过。
4. 完整规程见 `D:\projects\agent-ops\SOP.md`；`ops` 是全局命令（`D:\WorkBuddy\tools\bin\ops.cmd`），任意目录可调。
