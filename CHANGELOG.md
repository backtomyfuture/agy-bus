# Changelog

All notable changes to `agy-bus` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.0.0] - 2026-12-21

### Breaking Changes

- **Removed all `agy` CLI orchestration:** `agy-bus` is now **`agy-bus · Host Command MCP`**—a dedicated, reliable macOS host command runner for Gemini Desktop (Task Mode). **No `agy` CLI installation is required.**
- **Removed MCP tools & resources:** `enqueue_task`, `get_agy_capabilities`, and the `agy://capabilities` resource are removed. `get_task_status` drops `include_log_tail` and `tail_lines` (use `read_task_output` instead).
- **Removed legacy artifacts:** Deleted `skills/agy-bus-orchestrator/SKILL.md` and `docs/benchmarks.md`.
- **Deprecated environment variables:** `AGY_BIN` and `AGY_ALLOW_SKIP_PERMISSIONS` are removed (auto-stripped by `agy-bus install-service`).
- **Gemini Desktop upgrade requirement:** Because Gemini Desktop caches custom Local MCP schemas in CoreData and does not support editing servers in place, upgrading users must **delete and re-add `agy-bus`** in Gemini Desktop settings.
- **Legacy rollback:** Frozen git tag `v0.3.0-legacy` preserves the final v0.3 `agy` CLI release.

### Added

- **Deterministic 3-tier host environment (`src/agy_bus/env.py`):**
  - L1 base `PATH` prioritizing Homebrew (Apple Silicon & Intel), `~/.local/bin`, `~/.bun/bin`, and `~/.cargo/bin` ahead of `/usr/bin`, stripping `BASH_ENV`, `ENV`, `CDPATH`, and `PROMPT_COMMAND`.
  - L2 bounded (2.0s) sentinel-framed login-shell probe importing only a strict toolchain whitelist, degrading cleanly to L1 without leaking secrets.
  - Non-login `/bin/bash -c` execution immune to macOS `path_helper`, with `stdin=DEVNULL` and standard Bash pipeline semantics (no forced `set -o pipefail`).
- **New `get_host_info` MCP tool:** Zero-subprocess diagnostics reporting Worker liveness, heartbeat age, major-version compatibility, `env_source` / degradation state, `cwd_allowed`, and `shutil.which` paths for `git`, `gh`, `node`, `npm`, `python3`, and `uv`.
- **Execution reliability & crash safety:**
  - Single-instance Worker lock (`fcntl.flock` on `.agy_bus/worker.lock`).
  - Git worktree root mutex: tasks in `/repo` and `/repo/sub` serialize automatically while separate Git worktrees execute in parallel; `GIT_DIR` / `GIT_WORK_TREE` are scrubbed before root resolution.
  - Optional `request_id` idempotency on `run_host_command` with SHA-256 payload fingerprinting (`request_id_conflict` on mismatched command/cwd/timeout).
  - Dedicated `timed_out` (`exit_code: 124`) and `interrupted` states (crashed Worker runs are never silently replayed).
  - Unconditional process-group termination (`SIGTERM → SIGKILL` via `killpg`) for cancelled and timed-out jobs, including `TERM`-ignoring grandchildren.
  - Queue expiration TTL (`AGY_QUEUE_TTL`, default `300s`).
- **Bounded streaming logs & evidence windows (`src/agy_bus/output.py`):**
  - 10 MiB per-task disk cap (`AGY_MAX_LOG_BYTES`) with continuous pipe draining (`select.select`) so high-output or stdout-holding background children never deadlock or leak threads.
  - ANSI/C0 control stripping in summaries while preserving raw disk logs.
  - Failure evidence windows anchored on common test/compiler/linter error lines with exact 1-based `next_read` ranges, `log_capped` / `readable_lines` signaling, and live zero-newline `partial` reads.
- **CLI & operations (`src/agy_bus/cli.py`, `docs/workflow.md`):**
  - `agy-bus install-service` (XML-safe via `plistlib`, preserving custom user env vars like `AGY_ALLOWED_ROOTS` while stripping deprecated v0.3 keys).
  - `agy-bus refresh-env` to re-probe login-shell toolchains without restarting the LaunchAgent.
  - `agy-bus doctor --json` with plist drift detection, permission audit, and legacy task count.
  - `agy-bus status --cwd DIR` and `list_tasks(cwd=...)` for reconnect recovery.
- **Calibrated Gemini Desktop defaults:** `AGY_DEFAULT_WAIT_SECONDS=15` and `AGY_MAX_WAIT_SECONDS=17` to stay safely under Gemini Desktop's empirically verified `20.0s` Local MCP `CLIENT_TIMEOUT`; `AGY_NOTIFY_MIN_SECONDS=25` to eliminate notification noise on fast commands.

### Security & Hardening

- Enforced private permissions (`0700` on `.agy_bus/` & `logs/`, `0600` on `bus.db`, `host_state.json`, `worker.lock`, `refresh_env.request`, and task logs).
- Strict `task_id` regex path derivation (`^task_\d+_[0-9a-f]{8}$`), `O_NOFOLLOW | O_NONBLOCK` + `fstat(S_ISREG)` + `ftruncate(0)` log opening, and symlinked `logs/` refusal across DB, writer, MCP logging, prune, and CLI.
- `AGY_ALLOWED_ROOTS` fails closed when configured with only relative/invalid paths.
- Command length cap (128 KiB), `cwd` control-character rejection, and sanitized log headers.
- Legacy pending non-shell (`kind != 'shell'`) rows in migrated v0.3 databases are marked `failed` (`exit_code: -4`) and never executed.

---

## [0.3.0] - 2026-12-20

- Added `read_task_output`, smart shell output summaries, and adaptive polling.
- Added `run_host_command` (0 `agy` tokens), Glama badge, and MCP Registry `server.json`.
- Frozen as [`v0.3.0-legacy`](https://github.com/backtomyfuture/agy-bus/tree/v0.3.0-legacy) prior to the v2.0 Host Command MCP rewrite.
