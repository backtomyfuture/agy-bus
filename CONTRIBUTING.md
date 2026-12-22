# Contributing to `agy-bus`

Thank you for your interest in improving `agy-bus · Host Command MCP`!

## Development Setup

Requirements: Python 3.11+ and [`uv`](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/backtomyfuture/agy-bus.git
cd agy-bus
uv sync --frozen
uv run pytest -v
```

## Architecture & Invariants

Before changing core behavior, keep these v2.0 invariants in mind:

1. **Zero `agy` CLI dependencies:** `agy-bus` is a dedicated Host Command MCP; do not reintroduce `agy` CLI orchestration.
2. **Zero subprocesses in `mcp_server.py`:** `agy-bus-mcp` must stay sandbox-safe and only interact with `.agy_bus/` files and SQLite. Any `git` / shell resolution belongs in `worker.py` or `env.py`.
3. **Lean MCP schema:** Keep `tools/list` concise (6 tools, 0 resources, `structured_output=False`, serialized size `<= 4,500` bytes) so long Gemini conversations don't waste context budget.
4. **Cross-platform CI compatibility:** Even though production deployment targets macOS `LaunchAgent`, CI runs `pytest` on both `macos-latest` and `ubuntu-latest` (Python 3.11 / 3.12 / 3.13) plus a `compat-deps` matrix (`mcp==1.30.0` + `pydantic==2.11.0` and latest compatible range). Guard macOS-only utilities (`launchctl`, `osascript`) appropriately.
5. **Security hygiene:** Never trust raw DB `log_path` values, never follow symlinks or block on FIFOs in `.agy_bus/logs/`, and never silently re-execute `interrupted` tasks.

## Testing Guidelines

Run the full check suite locally before opening a Pull Request:

```bash
uv lock --check
uv sync --frozen --group lint
uv run --frozen --group lint python -m compileall -q src tests
uv run --frozen --group lint ruff check src tests
bash -n install.sh
uv run --frozen --group lint pytest -v
```

When adding or modifying behavior:
- **Environment / path / allowlist / workspace root:** add tests in `tests/test_env.py`.
- **SQLite state / migrations / concurrency / Worker lifecycle:** add tests in `tests/test_db_worker.py`.
- **Streaming log bounds / evidence windows / pagination:** add tests in `tests/test_output.py`.
- **MCP tools / schema budget / CLI commands:** add tests in `tests/test_mcp_cli.py`.
- **Metadata / docs / SVG / CI & Dependabot consistency:** add tests in `tests/test_metadata_and_docs.py`.

## Pull Request Process

1. Create a focused branch from `main` (e.g., `feat/...` or `fix/...`).
2. Keep PRs scoped, update `README.md`, `README.zh-CN.md`, and `docs/workflow.md` if user-facing behavior or defaults change.
3. Ensure `uv.lock` is updated whenever `pyproject.toml` dependencies or version change (`uv lock`).
4. Fill out the PR template clearly and verify all CI matrix jobs pass.
