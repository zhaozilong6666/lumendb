# AGENTS.md — LumenDB

## Python 环境（重要）
本项目已建 `.venv`（Python 3.12，由 uv 创建，已装 `.[dev]`）。**一律用项目虚拟环境**，不要用全局 `python` / `pytest`：

- `.\.venv\Scripts\python.exe -m pytest -q`（3132 项测试，约 7 分钟；`-ra --strict-markers -p no:cacheprovider` 已在 pyproject）
- 其余脚本（`scripts/gates.py` 等）同理：`.\.venv\Scripts\python.exe scripts\gates.py`

bash/MSYS 里路径写 `.venv/Scripts/python.exe`；或者用 `uv run --no-sync <cmd>`（uv 会自动选中本目录的 `.venv`）。
依赖：`uv pip install -e ".[dev]"`。包源已在 `C:\Users\34877\AppData\Roaming\uv\uv.toml` 配了清华镜像。
注意：`.gitignore` 的 `*.lock` 默认忽略锁文件，已加 `!uv.lock` 例外；改依赖后记得把 `uv.lock` 一起提交。
