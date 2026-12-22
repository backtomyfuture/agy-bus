# Workflow & Operations Guide

> `agy-bus · Host Command MCP` (v2.0.3) — **No `agy` CLI required.**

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
- **Structural hygiene & persistence:** `.agy_bus/` and `.agy_bus/logs/` use mode `0700`; `bus.db`, `host_state.json`, `worker.lock`, `refresh_env.request`, `mcp_server.log`, and task logs use mode `0600`. Both Worker and `read_task_output` derive log paths strictly from validated `task_id` values (`^task_\d+_[0-9a-f]{8}$`) and open files with `O_NOFOLLOW | O_NONBLOCK` + `S_ISREG`. Never pass plaintext secrets or tokens in command arguments—commands, output, and metadata persist in `bus.db` and `logs/task_*.log` (14 days / ≥50 tasks). Pre-v2.0 `0644` logs are reported by `agy-bus doctor` with a symlink-safe remediation command.
- **Shared `AGY_BUS_DIR` trust boundary:** Any local process that can write to `AGY_BUS_DIR` can enqueue commands to the Worker.
- **Honest tool annotations & error contract:** `run_host_command` is `destructiveHint=true, openWorldHint=true`; `cancel_task` is `destructiveHint=true, idempotentHint=true`. Pre-enqueue/validation/lookup/cursor errors return MCP `isError=true`; post-enqueue polling errors return `isError=false` with `accepted=true`, `task_id`, `status="unknown"`, and `poll_error` (do not re-run); command failures/`timed_out`/`cancelled`/`interrupted` return `isError=false`.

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

- **MCP reconnect / client timeout:** Background tasks keep running in the LaunchAgent Worker. Before re-running a command with side effects, call `list_tasks(cwd=...)` (or `list_tasks(workspace=...)` to group across subdirectories of a resolved Git worktree root) to inspect recent tasks. Note the boundary: `workspace` matches the persisted `workspace_key` exactly, so unresolved `pending` tasks and legacy v0.3 rows lacking `workspace_key` will not match `workspace=...`; continue using `cwd=...` for exact directory matching. Pass an optional `request_id` on `run_host_command` for idempotent retries (note: idempotency applies while the task record remains in history—default 14 days and at least 50 newest tasks; once pruned by `agy-bus clean` or auto-prune, the same `request_id` can be submitted again).
- **Conservative workspace probing & per-tick budget:** The Worker probes at most `AGY_MAX_WORKSPACE_PROBES_PER_TICK` (default `16`, `>= 1`) unique unresolved `cwd` directories per poll tick (pinning `LC_ALL=C` and clearing `LANGUAGE`/`GIT_CEILING_DIRECTORIES` so locale overrides cannot mask `"not a git repository"`), caching repeated `cwd`s within the tick and keeping short poll intervals until remaining directories are probed. If a Git probe fails (missing `git`, timeout, dubious ownership, unexpected non-zero Git exit, or unstatable `cwd` such as a `0000` parent directory or `ENAMETOOLONG`; Git exit `128` reporting `"not a git repository"` is classified as `not_git`), the Worker logs a warning, assigns the canonical `cwd` as fallback `workspace_key` to avoid starvation, and conservatively serializes that task against any overlapping ancestor/descendant busy or quarantined workspaces while unaffected repositories still run in parallel. On Worker restart, pending shell `workspace_key` values are reset to `NULL` so they re-probe, and active `workspace_quarantine` entries are probed (cached by key and refreshed after `agy-bus refresh-env`) to keep conservative or resolved-root protection intact. Valid Git worktree probes continue running in parallel across distinct worktree roots.
- **CLI inspection:** Use `agy-bus status [--cwd DIR] [--workspace DIR]` to filter recent tasks by exact `cwd` or resolved `workspace_key`.
- **`interrupted` status & workspace quarantine:** If the Worker restarts while a command was `running`, it marks that task `interrupted` rather than re-running it. If the orphaned process group still responds to signal 0, its workspace is persisted in quarantine so new tasks cannot run concurrently against the same directory (surviving further Worker restarts). Quarantine clears automatically once the orphan process group exits, or can be cleared manually after verification via `agy-bus unlock <workspace>` (or `agy-bus unlock --all`).
- **Bounded command process-group cleanup:** `run_host_command` only supports bounded commands. Whenever a command finishes (normal exit, non-zero exit, cancel, timeout, or internal launch error), the Worker cleans up any lingering child processes left in the task's POSIX process group. Note that standard POSIX process groups cannot track descendants that deliberately detach into a new session (`setsid`).
- **`timed_out` vs `cancelled` & `AGY_TASK_TIMEOUT`:** `run_host_command` omitting `timeout_seconds` always uses `120s` (explicit calls validate `0..3600`s; `0` inherits the Worker setting). `AGY_TASK_TIMEOUT` is the Worker-side fallback when a task record lacks an explicit timeout or specifies `0` (default `120`, integer `>= 1` with no 3600 upper cap); if a migrated v0.3 plist preserves `AGY_TASK_TIMEOUT=1800`, `agy-bus doctor` emits a non-blocking hint rather than silently modifying it. `timed_out` (`exit_code: 124`) means execution exceeded `timeout_seconds` and its process group was terminated. `cancelled` means either `cancel_task` was called or the Worker's authoritative `AGY_QUEUE_TTL` (default `300s`, configured in the LaunchAgent plist) elapsed before launch.
- **Truncated output:** Summaries keep up to `1,500` chars for `done` and `3,800` chars for non-`done` results with continuous error-anchor windows and exact 1-based `next_read` line coordinates. Use `read_task_output(task_id=..., start_line=0)` to jump straight to the evidence window.

## Troubleshooting

- `agy-bus doctor [--json] [--strict] [--read-only]` — checks DB permissions/schema readiness, legacy tasks, Worker heartbeat/version compatibility/degradation, `env_source`, `which` tool paths, whitelisted service log sizes (`service_logs`), and LaunchAgent plist drift, reporting both `ok` (DB health) and `ready` / `issues` (end-to-end readiness, distinct from non-blocking `hints`). Pass `--strict` in automation/CI to exit non-zero unless `ready` is `true` (default mode keeps `0 if db_ok else 1`). Pass `--read-only` to inspect without modifying the bus directory or migrating older schemas. SQLite DB and WAL are copied to a temporary directory for inspection; a changing snapshot is rejected and may require a retry.
- `agy-bus install-service` — rewrites `~/Library/LaunchAgents/com.local.agy-bus.worker.plist` from the v2.0 template and reloads LaunchAgent.
- `agy-bus logs [task_id]` — tails Worker stderr/MCP logs or a specific task log.
- `agy-bus clean [--dry-run] [--service-logs] [--service-log-max-bytes N]` — prunes old terminal tasks and logs (default: 14 days, keep at least 50). With `--service-logs`, previews (`--dry-run`, without changing the bus directory) or truncates whitelisted service logs (`mcp_server.log`, `worker.launchd.stdout.log`, `worker.launchd.stderr.log`) **in place** while preserving their inode, tightening mode to `0600`, aligning kept tails (default `512 KiB`; `0` truncates to empty) to line boundaries, and refusing symlinks, hard links and FIFOs. Stop all service log writers before truncating: external writers do not share the cleanup lock, so concurrent writes can be lost or create sparse files. Cleanup processes serialize with each other. `doctor` emits a non-blocking hint when total service logs exceed `5 MiB`. With a custom `AGY_BUS_DIR`, launchd output may still be in the project `.agy_bus/logs` directory and is not included in these figures.

## Upgrading from v0.3 to v2.0

v2.0 is a **breaking change** that removes all `agy` CLI orchestration (`enqueue_task`, `get_agy_capabilities`, `agy://capabilities`, presets, models/agents/usage).

- **Historical data:** Existing v0.3 `bus.db` rows remain readable. Any leftover `pending` non-shell (`kind='agy'`) tasks are safely marked `failed` (`exit_code: -4`) and are never passed to Bash; leftover v0.3 `pending` `shell` rows without `queue_expires_at` are cancelled (`exit_code: -15`) during migration.
- **Two-stage upgrade (source/`.venv` → service):**
  1. Git clone: `git -C ~/.agy-bus pull --ff-only && uv --directory ~/.agy-bus sync` (or `agy-bus update`). Tarball install / one-shot upgrade: re-run `curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- --dir ~/.agy-bus` (in `v2.0.2+`, `agy-bus update` explicitly fails on tarball installs and points back to the installer; older `v0.3–v2.0.1` printed `Skipping git pull` and skipped pulling source code).
  2. Run `~/.agy-bus/.venv/bin/agy-bus install-service` to drop deprecated `AGY_BIN` / `AGY_ALLOW_SKIP_PERMISSIONS` keys, preserve custom env vars, and add v2.0 defaults (`AGY_POLL_INTERVAL=0.5`, `AGY_TASK_TIMEOUT=120`, `AGY_QUEUE_TTL=300`, `AGY_NOTIFY_MIN_SECONDS=25`), then verify with `agy-bus doctor`.
- **Refresh Gemini Desktop MCP cache (required for v0.3 → v2.0; recommended for v2.0.0/v2.0.1 → v2.0.2):** Gemini Desktop caches custom Local MCP tool definitions in CoreData across restarts and does not support editing servers in place. Delete and re-add `agy-bus` in **Gemini Desktop → Settings → Connected Apps → Local MCP** with the recommended **Description** so the 6-tool schema and updated `ToolAnnotations` take effect.
- **Legacy Skill cleanup:** If you previously imported `~/.gemini/skills/agy-bus-orchestrator`, remove it manually:
  ```bash
  rm -rf ~/.gemini/skills/agy-bus-orchestrator
  ```
- **Rollback:** Pin or check out the frozen tag `v0.3.0-legacy` if you still need v0.3 `agy` CLI orchestration.

New installs use `~/.local/state/agy-bus`. Existing source and `~/.agy-bus/.agy_bus` databases are reused without migration. If multiple databases exist, set `AGY_BUS_DIR` explicitly for both the MCP bridge and Worker. Custom older install locations require explicitly setting `AGY_BUS_DIR`.
