# Workflow & Operations Guide

> `agy-bus · Host Command MCP` (v2.0) — **No `agy` CLI required.**

## Dual-Mode Gemini Desktop Workflow

Use each Gemini Desktop mode for what it does best:

- **Standard Chat + GitHub MCP** — Issues, PR reviews, release discussions, merges, and web research.
- **Task Mode + Connected Folders + `agy-bus`** — Local file reading/editing via Gemini's native tools, and real host shell execution via `run_host_command` (tests, builds, linters, `npm`/`node`/`pytest`/`uv`, `gh` CLI, and host scripts requiring host `PATH`, network, or credentials).

## Coexisting with Gemini's Official Git MCP

By default, the recommended MCP description instructs Gemini to keep using enabled official MCPs (such as **Git MCP** or **GitHub MCP**) for operations they cover, while routing host test/build/package-manager/CLI commands to `run_host_command`.

If you prefer running compound git commands in a single shell call (for example `git add && git commit && git push`, `--amend`, or `--force-with-lease`) without competing tool rules, disable the built-in **Git** MCP in Gemini Desktop settings.

## Honest Trust Boundary

`agy-bus` is designed for **your own local Mac** and intentionally drops brittle command-regex blocklists:

- **Connected Folders do NOT sandbox the LaunchAgent Worker.** `agy-bus-mcp` stays inside the Local MCP sandbox and only touches `.agy_bus/`, but the background LaunchAgent Worker executes approved `run_host_command` calls directly under your macOS user account with your real host `PATH`, network, SSH agent, and Keychain access.
- **Optional `AGY_ALLOWED_ROOTS` is a typo/wrong-directory guardrail, not OS process isolation.** When set (colon-separated), the Worker verifies `realpath(cwd)` sits under one of those roots using `os.path.commonpath` before spawning `/bin/bash -c`. It prevents accidentally running commands in the wrong folder, but shell commands themselves still run with normal user permissions.
- **Structural hygiene:** `.agy_bus/` and `.agy_bus/logs/` use mode `0700`; `bus.db`, `host_state.json`, `worker.lock`, `refresh_env.request`, and task logs use mode `0600`. Both Worker and `read_task_output` derive log paths strictly from validated `task_id` values (`^task_\d+_[0-9a-f]{8}$`) and open files with `O_NOFOLLOW`.

## Environment Model & Refreshing Host `PATH`

Commands run via `/bin/bash -c <command>` (never `-lc`) so macOS `path_helper` cannot reorder `PATH`. No forced `set -o pipefail` is injected, so pipelines like `... | head` preserve standard Bash exit codes.

1. **L1 · Deterministic base env:** Deduplicated base `PATH` prioritizing `/opt/homebrew/bin`, `/opt/homebrew/sbin`, `/usr/local/bin`, `~/.local/bin`, `~/.bun/bin`, `~/.cargo/bin`, and system directories; strips `BASH_ENV`, `ENV`, `CDPATH`, and `PROMPT_COMMAND`.
2. **L2 · Bounded login-shell probe:** At Worker startup (and on `agy-bus refresh-env`), probes your login shell (`$SHELL -lc ...`) with a 2.0s timeout, unique sentinel markers, and a strict toolchain whitelist (`PATH`, `HOMEBREW_*`, `BUN_INSTALL`, `PNPM_HOME`, `NVM_DIR`, `PYENV_ROOT`, `GOPATH`, `CARGO_HOME`, `RUSTUP_HOME`, `UV_CACHE_DIR`, `VOLTA_HOME`, `ASDF_DATA_DIR`). Secrets and arbitrary tokens are never imported. If probing fails or times out, the Worker degrades cleanly to L1 (`env_degraded: true` in `get_host_info`).
3. **L3 · Project tools:** Your command runs in `cwd` with the merged environment and `stdin` closed (`DEVNULL`).

After editing `~/.zprofile` or installing a new Homebrew toolchain:

```bash
agy-bus refresh-env
```

## Recovering from Interruptions & Reconnects

- **MCP reconnect / client timeout:** Background tasks keep running in the LaunchAgent Worker. Before re-running a command with side effects, call `list_tasks(cwd=...)` to inspect recent tasks. Pass an optional `request_id` on `run_host_command` for idempotent retries (note: idempotency applies while the task record remains in history—default 14 days and at least 50 newest tasks; once pruned by `agy-bus clean` or auto-prune, the same `request_id` can be submitted again).
- **`interrupted` status & workspace quarantine:** If the Worker restarts while a command was `running`, it marks that task `interrupted` rather than re-running it. If the orphaned process group still responds to signal 0, its workspace is persisted in quarantine so new tasks cannot run concurrently against the same directory (surviving further Worker restarts). Quarantine clears automatically once the orphan process group exits, or can be cleared manually after verification via `agy-bus unlock <workspace>` (or `agy-bus unlock --all`).
- **Bounded command process-group cleanup:** `run_host_command` only supports bounded commands. Whenever a command finishes (normal exit, non-zero exit, cancel, timeout, or internal launch error), the Worker cleans up any lingering child processes left in the task's POSIX process group. Note that standard POSIX process groups cannot track descendants that deliberately detach into a new session (`setsid`).
- **`timed_out` vs `cancelled`:** `timed_out` (`exit_code: 124`) means execution exceeded `timeout_seconds` and its process group was terminated. `cancelled` means either `cancel_task` was called or the Worker's authoritative `AGY_QUEUE_TTL` (default `300s`, configured in the LaunchAgent plist) elapsed before launch.
- **Truncated output:** Summaries keep up to `1,500` chars for `done` and `3,800` chars for non-`done` results with continuous error-anchor windows and exact 1-based `next_read` line coordinates. Use `read_task_output(task_id=..., start_line=0)` to jump straight to the evidence window.

## Troubleshooting

- `agy-bus doctor` — checks DB permissions, legacy tasks, Worker heartbeat/version compatibility, `env_source`, `which` tool paths, LaunchAgent plist drift, and prints the recommended Gemini Desktop MCP Description.
- `agy-bus install-service` — rewrites `~/Library/LaunchAgents/com.local.agy-bus.worker.plist` from the v2.0 template and reloads LaunchAgent.
- `agy-bus logs [task_id]` — tails Worker stderr/MCP logs or a specific task log.
- `agy-bus clean [--dry-run]` — prunes old terminal tasks and logs (default: 14 days, keep at least 50).

## Upgrading from v0.3 to v2.0

v2.0 is a **breaking change** that removes all `agy` CLI orchestration (`enqueue_task`, `get_agy_capabilities`, `agy://capabilities`, presets, models/agents/usage).

- **Historical data:** Existing v0.3 `bus.db` rows remain readable. Any leftover `pending` non-shell (`kind='agy'`) tasks are safely marked `failed` (`exit_code: -4`) and are never passed to Bash.
- **Old LaunchAgent plist:** Run `agy-bus install-service` (or `agy-bus update`) to drop deprecated `AGY_BIN` / `AGY_ALLOW_SKIP_PERMISSIONS` keys and add v2.0 defaults (`AGY_POLL_INTERVAL=0.5`, `AGY_TASK_TIMEOUT=120`, `AGY_QUEUE_TTL=300`, `AGY_NOTIFY_MIN_SECONDS=25`).
- **Refresh Gemini Desktop MCP cache (required):** Gemini Desktop caches custom Local MCP tool definitions in CoreData across restarts and does not support editing servers in place. Delete and re-add `agy-bus` in **Gemini Desktop → Settings → Connected Apps → Local MCP** with the recommended **Description** so the new 6-tool v2.0 schema (including `get_host_info` and `request_id`) takes effect.
- **Legacy Skill cleanup:** If you previously imported `~/.gemini/skills/agy-bus-orchestrator`, remove it manually:
  ```bash
  rm -rf ~/.gemini/skills/agy-bus-orchestrator
  ```
- **Rollback:** Pin or check out the frozen tag `v0.3.0-legacy` if you still need v0.3 `agy` CLI orchestration.
