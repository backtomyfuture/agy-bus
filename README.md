<div align="center">

<img src="assets/banner.jpg" alt="agy-bus — Host Command MCP for Gemini Desktop on macOS" width="100%" />

<br /><br />

# agy-bus · Host Command MCP

**Reliable, recoverable, low-overhead macOS host command runner for Gemini Desktop (Task Mode)**

**No `agy` CLI required.**

[![Version](https://img.shields.io/badge/Version-v2.0.1-0EA5E9?style=flat-square)](./CHANGELOG.md)
[![CI](https://img.shields.io/github/actions/workflow/status/backtomyfuture/agy-bus/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/backtomyfuture/agy-bus/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![MCP Stdio](https://img.shields.io/badge/MCP-Stdio%20%C2%B7%206%20Tools-818CF8?style=flat-square)](https://modelcontextprotocol.io/)
[![Platform](https://img.shields.io/badge/Platform-macOS-34D399?style=flat-square)](#quick-start)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg?style=flat-square)](./LICENSE)
[![agy-bus MCP server](https://glama.ai/mcp/servers/backtomyfuture/agy-bus/badges/score.svg)](https://glama.ai/mcp/servers/backtomyfuture/agy-bus)

**English** · [简体中文](./README.zh-CN.md)

[Why `agy-bus`?](#why-agy-bus) · [Architecture](#architecture) · [Quick Start](#quick-start) · [MCP Tools](#mcp-tools) · [Security](#security--trust-boundary) · [CLI & Config](#cli--configuration) · [Upgrading from v0.3](#upgrading-from-v03-to-v20)

</div>

---

## Why `agy-bus`?

Gemini Desktop's Task Mode excels at reading and editing local repositories natively, and pairs cleanly with official MCPs (Git, GitHub). When Gemini needs to **run real host commands**—`pytest`, `npm test`, `uv`, `gh`, linters, builds, or scripts requiring your macOS Homebrew `PATH`, network, SSH agent, or Keychain—built-in sandboxed execution hits hard walls.

| Capability | Built-in `client:run_command` | Naive Stdio Shell MCP | **`agy-bus` v2.0** |
| :--- | :--- | :--- | :--- |
| **Real host `PATH`, network, SSH, Keychain** | Sandboxed / restricted | Blocked by MCP sandbox | **Full macOS host via LaunchAgent Worker** |
| **Survives Gemini's 20s MCP timeout & reconnects** | Tied to sandbox call | Subprocess dies with MCP stdio | **Decoupled Worker + SQLite WAL recovery** |
| **Immune to macOS `path_helper` `PATH` inversion** | N/A | Often runs `bash -lc` | **3-tier deterministic env + `/bin/bash -c`** |
| **Concurrent safety across Git worktrees** | None | None | **Serial per Git worktree root; parallel across roots** |
| **Idempotent retries after disconnect** | None | None | **Optional `request_id` + payload conflict detection** |
| **Bounded memory & huge output safety** | Truncated inline | Can OOM or deadlock pipes | **10 MiB disk cap + continuous pipe drain (zero deadlock)** |
| **Token-efficient failure diagnosis** | Raw dump | Raw dump | **ANSI-cleaned evidence windows + exact `next_read` lines** |
| **MCP schema context cost** | Built-in | Varies | **6 tools, 0 resources, ~3.9 KB `tools/list` JSON** |

> [!NOTE]
> **Why keep the `agy-bus` name if `agy` CLI is gone?**
> v2.0 removes 100% of `agy` CLI orchestration—you do **not** need `agy` installed. To keep upgrades seamless for existing users and MCP registries, the package (`agy_bus`), CLI commands (`agy-bus`, `agy-bus-mcp`, `agy-bus-worker`), default directory (`~/.agy-bus`), LaunchAgent label (`com.local.agy-bus.worker`), and MCP Registry ID (`io.github.backtomyfuture/agy-bus`) remain unchanged.

---

## Architecture

<img src="assets/architecture.svg" alt="agy-bus v2.0 Architecture Diagram" width="100%" />

### Key Design Highlights

1. **Decoupled Bridge & Single-Instance Worker** — `agy-bus-mcp` is a lightweight stdio FastMCP bridge that spawns **zero subprocesses** and only reads/writes `.agy_bus/`. A single-instance macOS `LaunchAgent` (`agy-bus-worker`, guarded by `fcntl.flock`) owns execution, process-group cleanup (`SIGTERM → SIGKILL`), and crash recovery (`interrupted` state — never silently re-runs commands with unknown side effects).
2. **Calibrated for Gemini Desktop's 20s Local MCP Timeout** — Empirical testing on Gemini Desktop shows Local MCP tool calls hit a hard `20.0s` `CLIENT_TIMEOUT` that terminates the stdio process. `run_host_command` defaults to `wait_seconds=15` and clamps to `AGY_MAX_WAIT_SECONDS=17` (configurable up to `120s` for other MCP clients), returning cleanly before client timeout while longer jobs continue undisturbed in the Worker.
3. **3-Tier Deterministic Host Environment** — Commands always execute via `/bin/bash -c` (never `-lc`, avoiding macOS `/etc/profile` `path_helper` overriding Homebrew), with `stdin=DEVNULL` and standard Bash pipeline semantics (no forced `set -o pipefail`, so `... | head` stays exit `0`):
   - **L1 (Base):** Deterministic `PATH` prioritizing Apple Silicon & Intel Homebrew, `~/.local/bin`, `~/.bun/bin`, `~/.cargo/bin` ahead of `/usr/bin`; strips `BASH_ENV`, `ENV`, `CDPATH`, `PROMPT_COMMAND`.
   - **L2 (Bounded Login Probe):** 2-second sentinel-framed probe importing only a strict toolchain whitelist (`PATH`, `HOMEBREW_*`, `BUN_INSTALL`, `PNPM_HOME`, `NVM_DIR`, `PYENV_ROOT`, `GOPATH`, `CARGO_HOME`, `RUSTUP_HOME`, `UV_CACHE_DIR`, `VOLTA_HOME`, `ASDF_DATA_DIR`)—never arbitrary API keys or secrets. Degrades cleanly to L1 on failure; refresh anytime with `agy-bus refresh-env`.
   - **L3 (Project):** Executes inside your canonical `cwd` using project-local `.venv`, `node_modules/.bin`, or `uv run`.

---

## Quick Start

### 1. Install & Start the macOS LaunchAgent Worker

```bash
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash
```

The installer bootstraps `uv` (and Python 3.11+ if needed), installs into `~/.agy-bus`, runs a fast self-check (pass `--test` for the full `pytest` suite), writes & loads `~/Library/LaunchAgents/com.local.agy-bus.worker.plist` (unless `--no-service` is set), links `~/.local/bin/agy-bus`, and copies `~/.agy-bus/.venv/bin/agy-bus-mcp` to your clipboard.

<details>
<summary>Installer options & manual installation from source</summary>

```bash
# Custom install directory, skip LaunchAgent, run full pytest, or uninstall
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- --dir ~/tools/agy-bus
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- --no-service
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- --test
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- --uninstall

# Or install from a local git clone
git clone https://github.com/backtomyfuture/agy-bus.git ~/.agy-bus
cd ~/.agy-bus && uv sync && .venv/bin/agy-bus install-service
```

</details>

### 2. Add `agy-bus` in Gemini Desktop App

Open **Gemini Desktop → Settings → Connected Apps → Local MCP → Add**:

| Field | Value |
| :--- | :--- |
| **Name** | `agy-bus` |
| **Command** | `~/.agy-bus/.venv/bin/agy-bus-mcp` *(already in clipboard)* |
| **Allow full file access** | Checked *(or add `~/.agy-bus` to Connected Folders)* |

Paste this recommended **Description** (also printed by `agy-bus doctor` and `agy-bus install-service`):

```text
Host macOS shell command runner for tests, builds, linters, package managers (npm/node/pytest/uv), gh CLI, and host-side scripts that need real host PATH, network, or credentials.
Rules:
- Use run_host_command for host shell execution instead of retrying sandboxed client:run_command when host toolchains, network, or auth are needed.
- Keep using Gemini's native file tools for reading/editing local files, and keep using enabled official MCPs (e.g. Git MCP, GitHub MCP) for operations they cover.
- When command output is truncated or fails, call read_task_output using the returned next_read range instead of re-running the command with grep/tail.
- If a command may have been interrupted by an MCP reconnect, call list_tasks(cwd=...) before re-running commands with side effects.
```

### 3. Verify Your Setup

```bash
agy-bus doctor
```

Verify all checks are green (`worker_alive`, `version_compatible`, Homebrew tool paths, `0700`/`0600` permissions, and clean LaunchAgent plist).

<details>
<summary>Dual-mode workflow & coexisting with Gemini's official Git MCP</summary>

- **Standard Chat + GitHub MCP** works best for Issues, PR reviews, release planning, and merges.
- **Task Mode + Connected Folders + `agy-bus`** works best for editing local files natively and running real host tests/builds/CLIs.
- **Official Git MCP coexistence:** The recommended Description respects enabled official MCPs. If you prefer running compound `git` commands (`git add && git commit && git push`, `--amend`, `--force-with-lease`) via `run_host_command` without competing routing rules, disable Gemini's built-in **Git** MCP. See [`docs/workflow.md`](./docs/workflow.md) for the full guide.

</details>

---

## MCP Tools

`agy-bus-mcp` exposes **6 tools and 0 resources** (~3.9 KB serialized `tools/list` payload, zero `outputSchema` bloat):

| Tool | Parameters | Annotations | Purpose |
| :--- | :--- | :--- | :--- |
| `run_host_command` | `command`, `cwd`, `timeout_seconds=120`, `wait_seconds=-1`, `request_id=""` | `readOnly=false` | Enqueue a host command and wait briefly (`-1` → `15s`, end-to-end call budget clamped to `AGY_MAX_WAIT_SECONDS=17`). Supports `request_id` idempotency (valid while the task remains in history, default 14d / ≥50 tasks) with payload conflict detection. |
| `get_task_status` | `task_id`, `wait_seconds=0` | `readOnly=true`, `idempotent=true` | Non-blocking async wait (`50ms → 100ms → 250ms`), returning status, `exit_code`, bounded ANSI-cleaned `summary`, `next_read`, and `hint`. |
| `read_task_output` | `task_id`, `start_line=0`, `end_line=0`, `search=""`, `context_lines=3`, `max_chars=4000`, `cursor=""` | `readOnly=true`, `idempotent=true` | Read 1-based line ranges or literal search matches with deterministic pagination. `start_line=0` auto-jumps to the failure evidence window when truncated. |
| `cancel_task` | `task_id` | `idempotent=true` | Immediately cancel a `pending` command or terminate a `running` process group (`SIGTERM → SIGKILL`). |
| `list_tasks` | `limit=10`, `status=""`, `cwd=""` | `readOnly=true`, `idempotent=true` | Inspect recent tasks filtered by `status` or `cwd` (essential for post-reconnect recovery). |
| `get_host_info` | `cwd=""`, `include_path=false` | `readOnly=true`, `idempotent=true` | Zero-subprocess diagnostic snapshot: Worker liveness, heartbeat age, version compatibility, `env_source`, `cwd_allowed`, and `shutil.which` paths (`git`, `gh`, `node`, `npm`, `python3`, `uv`). |

<details>
<summary>Real structured response examples (failure evidence window, idempotency conflict, host diagnostics)</summary>

**1. Truncated failure with exact `next_read` evidence window (`run_host_command`)**

```json
{
  "found": true,
  "task_id": "task_1797856857690_0907fd7a",
  "status": "failed",
  "cwd": "/Users/you/project",
  "workspace_key": "/Users/you/project",
  "exit_code": 1,
  "elapsed_seconds": 0.1,
  "output_lines": 182,
  "log_bytes": 4620,
  "truncated": true,
  "summary": "... 116 lines omitted ...\n120: AssertionError: expected 200 got 500\n...",
  "next_read": { "start_line": 108, "end_line": 170 },
  "hint": "Call read_task_output(task_id='task_1797856857690_0907fd7a', start_line=108, end_line=170)."
}
```

**2. `request_id` payload mismatch guard (`run_host_command`)**

```json
{
  "error": "request_id_conflict",
  "existing_task_id": "task_1797856852256_4f777510",
  "message": "request_id 'deploy-step-1' already exists with different command/cwd/timeout (existing task_id=task_1797856852256_4f777510)."
}
```

**3. Live host diagnostics (`get_host_info`)**

```json
{
  "worker_alive": true,
  "bridge_version": "2.0.0",
  "worker_version": "2.0.0",
  "version_compatible": true,
  "worker_pid": 57990,
  "heartbeat_age_seconds": 4.2,
  "shell": "/bin/zsh",
  "env_source": "login_probe",
  "env_degraded": false,
  "active_tasks": 0,
  "tools": {
    "git": "/opt/homebrew/bin/git",
    "gh": "/opt/homebrew/bin/gh",
    "node": "/opt/homebrew/bin/node",
    "npm": "/opt/homebrew/bin/npm",
    "python3": "/opt/homebrew/bin/python3",
    "uv": "/Users/you/.local/bin/uv"
  }
}
```

</details>

---

## Security & Trust Boundary

> [!IMPORTANT]
> **Connected Folders do NOT sandbox the LaunchAgent Worker.**
> `agy-bus-mcp` stays inside Gemini's Local MCP sandbox touching only `.agy_bus/`, while the host `LaunchAgent` Worker executes approved `run_host_command` calls directly under your macOS user account with your real host `PATH`, network, SSH agent, and Keychain. Only connect `agy-bus` to trusted workspaces.

- **No brittle regex blocklists:** Shell string blacklists give false security and break legitimate commands. Instead, `agy-bus` invests in explicit consent, strict file hygiene, and deterministic execution boundaries.
- **Optional `AGY_ALLOWED_ROOTS` guardrail:** Colon-separated absolute paths verified via `os.path.realpath` + `os.path.commonpath` before spawning `/bin/bash -c` (fails closed if configured with only invalid/relative paths). Treat this as a wrong-directory guardrail, not an OS container.
- **Private permissions & symlink/FIFO defense:** `.agy_bus/` and `logs/` enforce mode `0700`; `bus.db`, `host_state.json`, `worker.lock`, `refresh_env.request`, and task logs enforce `0600`. Log paths are derived exclusively from strict `task_id` validation (`^task_\d+_[0-9a-f]{8}$`), opened with `O_NOFOLLOW | O_NONBLOCK` + `S_ISREG` verification.
- **Kill switch:** Set `AGY_ALLOW_HOST_COMMANDS=0` on the Worker to disable command execution without uninstalling.

See [`SECURITY.md`](./SECURITY.md) for the full threat model and vulnerability reporting policy.

---

## CLI & Configuration

### CLI Commands

```bash
agy-bus doctor [--json]     # Health check: Python, DB perms, legacy rows, Worker, tools, plist drift
agy-bus status [--cwd DIR]  # Show Worker liveness and recent tasks
agy-bus logs [task_id]      # Tail Worker/MCP stderr logs or inspect a task log
agy-bus install-service     # Render (preserving custom env vars) & load v2.0 LaunchAgent plist
agy-bus refresh-env         # Trigger live Worker to re-probe whitelisted login-shell env
agy-bus unlock [DIR|--all]  # Clear workspace quarantine after verifying orphan processes
agy-bus restart             # Reload the LaunchAgent Worker
agy-bus update              # Git pull, uv sync, warn on legacy state, refresh LaunchAgent
agy-bus clean [--dry-run]   # Prune old terminal tasks & logs (default: >14 days, keep >=50)
agy-bus worker | mcp        # Run Worker or stdio MCP server in the foreground
```

### Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `AGY_BUS_DIR` | `<project_dir>/.agy_bus` | Runtime state directory (`bus.db`, `host_state.json`, `worker.lock`, `logs/`) |
| `AGY_POLL_INTERVAL` | `0.5` | Max idle poll interval in seconds (adaptive `0.05 → 0.1 → 0.25 → 0.5s`) |
| `AGY_MAX_WORKERS` | `2` | Max concurrent commands across distinct Git worktree roots |
| `AGY_TASK_TIMEOUT` | `120` | Default per-command timeout in seconds (`1..3600`) |
| `AGY_QUEUE_TTL` | `300` | Max queue wait before pending tasks auto-cancel |
| `AGY_MAX_LOG_BYTES` | `10485760` | Per-task disk log cap (10 MiB); stdout/stderr continues draining past cap |
| `AGY_DEFAULT_WAIT_SECONDS` | `15` | Default sync wait when `wait_seconds=-1` |
| `AGY_MAX_WAIT_SECONDS` | `17` | Max end-to-end MCP call wait budget (`15..120`; default `17s` stays below Gemini's `20s` timeout) |
| `AGY_MCP_DB_BUSY_TIMEOUT_MS` | `2000` | Max SQLite lock wait in MCP Bridge (`100..5000` ms) before returning retryable `db_busy` |
| `AGY_NOTIFY` | `1` | macOS Notification Center alerts (`0` to disable) |
| `AGY_NOTIFY_MIN_SECONDS` | `25` | Minimum execution duration before sending a completion notification |
| `AGY_ALLOW_HOST_COMMANDS` | `1` | Set `0` to disable command execution on the Worker |
| `AGY_ALLOWED_ROOTS` | `""` | Optional colon-separated absolute directory allowlist guardrail |
| `AGY_SKIP_SHELL_PROBE` | `0` | Set `1` to skip L2 login-shell probe and run with L1 base env only |

---

## Upgrading from v0.3 to v2.0

> [!WARNING]
> **Breaking Release:** v2.0 removes all `agy` CLI orchestration (`enqueue_task`, `get_agy_capabilities`, `agy://capabilities`, presets, models/agents/usage, and `agy-bus-orchestrator` Skill).
>
> **Action required in Gemini Desktop:** Gemini Desktop persists custom Local MCP tool lists in CoreData across restarts and does not allow editing servers in place. After upgrading, **delete `agy-bus` and re-add it** in **Gemini Desktop → Settings → Connected Apps → Local MCP** with the updated **Description** above so the new 6-tool schema loads cleanly.

1. **Upgrade & migrate LaunchAgent:** Run `agy-bus update` (or `agy-bus install-service`). Custom environment variables (such as `AGY_ALLOWED_ROOTS` or `AGY_TASK_TIMEOUT`) are automatically preserved while deprecated `AGY_BIN` / `AGY_ALLOW_SKIP_PERMISSIONS` keys are removed.
2. **Historical data is safe:** Existing v0.3 `bus.db` tasks remain readable (`list_tasks`, `read_task_output`). Any leftover `pending` non-shell (`kind='agy'`) rows are safely rejected (`failed`, `exit_code: -4`) and never sent to Bash.
3. **Remove legacy Skill (if installed):** `rm -rf ~/.gemini/skills/agy-bus-orchestrator`.
4. **Need v0.3 `agy` CLI orchestration?** Check out the frozen legacy tag [`v0.3.0-legacy`](https://github.com/backtomyfuture/agy-bus/tree/v0.3.0-legacy).

---

## Development & Contributing

```bash
git clone https://github.com/backtomyfuture/agy-bus.git
cd agy-bus
uv sync --frozen
uv run pytest -v
```

CI runs automatically on both `macos-latest` and `ubuntu-latest` across Python 3.11 and 3.12.

- Read [`CONTRIBUTING.md`](./CONTRIBUTING.md) before opening a PR.
- Read [`docs/workflow.md`](./docs/workflow.md) for operations, recovery, and troubleshooting.
- See [`CHANGELOG.md`](./CHANGELOG.md) for release history.

## License

Released under the [MIT License](./LICENSE).
