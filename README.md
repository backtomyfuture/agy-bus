<div align="center">

<img src="assets/banner.jpg" alt="agy-bus" width="100%" />

<br /><br />

# agy-bus

**Decoupled Local Async MCP Task Bus bridging Gemini Desktop and `agy` CLI**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg?style=flat-square)](./LICENSE)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![MCP Stdio Server](https://img.shields.io/badge/MCP-Stdio%20Server-818CF8?style=flat-square)](https://modelcontextprotocol.io/)
[![Platforms](https://img.shields.io/badge/Platform-macOS%20%7C%20Linux%20%7C%20Windows-34D399?style=flat-square)](#quick-start)
[![CI](https://img.shields.io/github/actions/workflow/status/backtomyfuture/agy-bus/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/backtomyfuture/agy-bus/actions/workflows/ci.yml)

**English** | [简体中文](./README.zh-CN.md)

</div>

---

**`agy-bus`** turns **Gemini Desktop (Task Mode)** into a high-level **Tech Lead & Architect** while delegating heavy coding, multi-repo edits, and long-running builds to a **host-side background `agy` Worker** over an asynchronous SQLite (WAL) queue.

- **Gemini Desktop** decomposes requirements, plans safely, dispatches tasks across repositories, and reviews concise results.
- **Background Worker (`agy-bus-worker`)** runs natively in your host OS (`LaunchAgent` on macOS, `systemd --user` on Linux, `Scheduled Task` on Windows) with full access to your `PATH`, Git, SSH keys, and `agy` login session.
- **Strict Sandbox Boundary**: `agy-bus-mcp` only touches `.agy_bus/bus.db`, `.agy_bus/capabilities.json`, and `.agy_bus/logs/`—it **never** spawns `agy` inside the MCP sandbox.

## Live Demo

<div align="center">
  <img src="assets/demo.svg" width="95%" alt="agy-bus Live Workflow Demo" />
</div>

## Architecture

<div align="center">
  <img src="assets/architecture.svg" alt="agy-bus Architecture" width="100%" />
</div>

## Why `agy-bus`?

| Dimension | Direct `agy` inside Local MCP | `agy-bus` (Async Bus + Host Worker) |
| :--- | :--- | :--- |
| **Sandbox & Auth** | Blocked by Local MCP sandbox (`PATH`, SSH, Keychain, `agy` login missing) | Worker runs natively on host OS with full Git, SSH, and `agy` credentials |
| **Context Bloat** | Raw CLI logs and diffs flood the chat context window | **Reference-over-full-text**: returns `<= 1500` char summary, `conversation_id`, and `log_path` |
| **Parallelism** | Sequential or unsafe concurrent writes to the same repo | **Per-`cwd` atomic mutex** (`BEGIN IMMEDIATE`) serializes same-repo work & parallelizes across repos |
| **Long Tasks** | Stdio MCP tool calls time out or freeze the UI on multi-minute builds | Instant async enqueue + `wait_seconds` (`0..20s`) short-wait polling + stale task recovery |
| **Model & Agent Discovery** | Client guesses `--model` / `--agent` flags blindly or fails inside sandbox | Worker probes `agy` periodically and exposes `get_agy_capabilities()` + `agy://capabilities` |

## Quick Start

> **Zero Prerequisites**: Both installers automatically bootstrap standalone [`uv`](https://docs.astral.sh/uv/) (which provisions Python 3.11+ on demand), create `.venv`, run the offline `pytest` verification suite, register the OS background service, and copy the MCP command path to your clipboard.
>
> You only need [`agy` CLI](https://antigravity.google) installed and signed in on your machine.

### Step 1: One-Line Install & Start Background Worker

#### macOS & Linux

```bash
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash
```

#### Windows (PowerShell)

```powershell
irm https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.ps1 | iex
```

<details>
<summary>Installer options (custom directory, skip service, enable <code>--dangerously-skip-permissions</code>, uninstall)</summary>

**macOS / Linux (`install.sh`)**:
- `--dir <path>` — Install into a custom directory (default: `~/.agy-bus`, or `AGY_BUS_INSTALL_DIR`)
- `--no-service` — Sync dependencies and run tests without registering `LaunchAgent` / `systemd --user`
- `--allow-skip-permissions` — Set `AGY_ALLOW_SKIP_PERMISSIONS=1` in the Worker service environment
- `--uninstall` — Stop and remove the background service

**Windows (`install.ps1`)**:
- `-Dir <path>` — Install into a custom directory (default: `%USERPROFILE%\.agy-bus`)
- `-NoService` — Skip registering the `AgyBusWorker` Scheduled Task
- `-AllowSkipPermissions` — Set `AGY_ALLOW_SKIP_PERMISSIONS=1` in `scripts\run-worker.ps1`
- `-Uninstall` — Stop and unregister the `AgyBusWorker` Scheduled Task

</details>

### Step 2: Add Local MCP in Gemini Desktop

Open **Gemini Desktop → Task Mode → Connected Apps → Local MCP**, paste the copied command path, and save:

| Field | Value |
| :--- | :--- |
| **Name** | `agy-bus` |
| **Description** | `Local async task bus for agy CLI` |
| **Command (macOS / Linux)** | `~/.agy-bus/.venv/bin/agy-bus-mcp` *(already copied to clipboard)* |
| **Command (Windows)** | `%USERPROFILE%\.agy-bus\.venv\Scripts\agy-bus-mcp.exe` *(already copied to clipboard)* |
| **Allow full file access** | **Checked** *(or add `~/.agy-bus` to Connected Folders instead)* |

> **Why point directly to `.venv/bin/agy-bus-mcp` instead of `uv run`?**
> Skipping `uv` startup and cache directory lookups gives you **millisecond MCP handshakes** and works reliably even without Full File Access.

### Step 3: Optional Orchestrator Skill

For best multi-repo orchestration, Plan-Then-Execute workflows, and prompt hygiene, copy or link [`skills/agy-bus-orchestrator/SKILL.md`](./skills/agy-bus-orchestrator/SKILL.md) into your Gemini / Antigravity skills directory:

```bash
mkdir -p ~/.gemini/skills/agy-bus-orchestrator
cp ~/.agy-bus/skills/agy-bus-orchestrator/SKILL.md ~/.gemini/skills/agy-bus-orchestrator/SKILL.md
```

## MCP Tools & Resources

`agy-bus-mcp` exposes **5 tools** and **1 resource**:

| Type | Name | Description |
| :--- | :--- | :--- |
| Tool | `enqueue_task(...)` | Validates all 17 options and enqueues a task into SQLite; returns `task_id`, `status`, and `log_path` immediately |
| Tool | `get_task_status(task_id, include_log_tail=False, tail_lines=40, wait_seconds=0)` | Returns `status`, `exit_code`, `<= 1500` char `summary`, `conversation_id`, `log_path`, and optional `log_tail`. Supports `wait_seconds` (`0..20`) to block briefly until completion |
| Tool | `list_tasks(limit=10, status="")` | Lists recent tasks (`1..200`) with truncated prompt previews; optionally filters by `pending` / `running` / `done` / `failed` / `cancelled` |
| Tool | `cancel_task(task_id)` | Cancels a task that is still in `pending` state |
| Tool | `get_agy_capabilities()` | Reports Worker heartbeat liveness (`worker_alive`, `heartbeat_age_seconds`) and cached local `agy` metadata (`agy_version`, `models_raw`, `agents_raw`, `usage_raw`) |
| Resource | `agy://capabilities` | Read-only JSON resource mirroring `get_agy_capabilities()` |

### `enqueue_task` → `agy` CLI Parameter Mapping (All 17 Parameters)

| # | MCP Parameter | `agy` CLI Flag | Default / Values | Description |
| :-: | :--- | :--- | :--- | :--- |
| 1 | `prompt` | `-p <prompt>` | **Required** | Complete self-contained instruction (goal, scope, constraints, verification command) |
| 2 | `cwd` | Subprocess `cwd` | **Required** | Absolute path to target repo (same `cwd` serializes; different `cwd`s run in parallel) |
| 3 | `mode` | `--mode <mode>` | `"accept-edits"` (`accept-edits` \| `auto` \| `plan`) | Execution permission mode (`plan` for read-only audits) |
| 4 | `use_sandbox` | `--sandbox` | `True` | Appends `--sandbox` terminal restriction when `True` |
| 5 | `conversation_id` | `--conversation <id>` | `""` | Resume an existing conversation returned by a previous task |
| 6 | `continue_latest` | `--continue` | `False` | Continue the most recent conversation in `cwd` (mutually exclusive with `conversation_id`) |
| 7 | `model` | `--model <name>` | `""` | Override model name (check `get_agy_capabilities` first) |
| 8 | `effort` | `--effort <tier>` | `""` (`low` \| `medium` \| `high` \| `xhigh` \| `max`) | Reasoning effort tier |
| 9 | `agent` | `--agent <name>` | `""` | Target `agy` Agent name |
| 10 | `add_dirs` | `--add-dir <dir>` | `[]` | Extra workspace directory paths (expanded as repeatable `--add-dir` flags) |
| 11 | `json_schema` | `--json-schema <schema>` | `""` | Inline JSON Schema string or file path for structured output |
| 12 | `timeout_seconds` | `--print-timeout <N>s` | `0` (uses `AGY_TASK_TIMEOUT`) | Per-task timeout in seconds (also enforces subprocess timeout) |
| 13 | `disable_slash_commands` | `--disable-slash-commands` | `False` | Prevents slash/skill expansion in print mode |
| 14 | `settings` | `--settings <json_or_path>` | `""` | Ephemeral session-only settings JSON object or file path |
| 15 | `project` | `--project <id_or_name>` | `""` | Antigravity project ID or name |
| 16 | `remote_agent` | `--remote-agent` | `False` | Runs the conversation on remote agents |
| 17 | `skip_permissions` | `--dangerously-skip-permissions` | `False` | Requires `AGY_ALLOW_SKIP_PERMISSIONS=1` on the Worker (fails safely otherwise) |

## CLI Diagnostics & Environment Variables

`agy-bus` ships a unified management CLI (`~/.agy-bus/.venv/bin/agy-bus` on macOS/Linux, `%USERPROFILE%\.agy-bus\.venv\Scripts\agy-bus.exe` on Windows):

```bash
agy-bus doctor              # Verify Python, bus.db, agy CLI version, Worker heartbeat, and MCP path
agy-bus status              # Show Worker ONLINE/OFFLINE status and recent task queue
agy-bus status --status failed --limit 20
agy-bus worker              # Run the background Worker in the foreground
agy-bus mcp                 # Run the stdio MCP server directly
```

### Worker Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `AGY_BUS_DIR` | `<project_dir>/.agy_bus` | Directory storing `bus.db`, `capabilities.json`, and `logs/` |
| `AGY_BIN` | Auto-detected | Path to `agy` executable (`PATH` and standard macOS/Linux/Windows install paths) |
| `AGY_POLL_INTERVAL` | `1.5` | Queue polling interval in seconds |
| `AGY_MAX_WORKERS` | `2` | Maximum concurrent `agy` subprocesses across distinct `cwd`s |
| `AGY_TASK_TIMEOUT` | `1800` | Default per-task timeout in seconds |
| `AGY_NOTIFY` | `1` | Desktop notification on completion (`1` enabled on macOS/Linux; `0` to disable) |
| `AGY_ALLOW_SKIP_PERMISSIONS` | `0` | Must be set to `1` on the Worker to allow `skip_permissions=True` |
| `AGY_CAPABILITIES_INTERVAL` | `600` | Refresh interval (seconds) for probing `agy --version`, `models`, `agents`, and `usage` |

## Troubleshooting

- **Task stays `pending` with stale Worker warning**: Run `agy-bus doctor` to check whether the background Worker is running and inspect `.agy_bus/logs/worker.*.log`.
- **Gemini Desktop hangs on "Next" when adding Local MCP**: Fully quit Gemini Desktop (`Cmd + Q` / tray quit) and relaunch it to reset its local MCP manager, then verify `.venv/bin/agy-bus-mcp` launches cleanly.
- **`authentication required` inside Worker logs**: Ensure `agy` is signed in from your normal OS terminal under the same user account running the background service.
- **Linux headless / container without `systemd --user`**: Start the worker manually in the background (`nohup ~/.agy-bus/.venv/bin/agy-bus-worker > ~/.agy-bus/.agy_bus/logs/worker.stdout.log 2>&1 &`).
- **Run test suite locally**:
  ```bash
  uv run --offline pytest -v
  ```

## License

[MIT](./LICENSE)
