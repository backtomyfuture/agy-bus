# Changelog

All notable changes to `agy-bus` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.1.0] - 2026-12-23

### Changed

- Support wheel installations with bundled LaunchAgent resources and a separate user state directory, while detecting recognized legacy databases and rejecting ambiguous locations.
- Permit `timeout_seconds=0` to inherit the Worker timeout; omitted values remain 120 seconds for compatibility.
- Verify isolated wheel installation and shared state in CI.

## [2.0.3] - 2026-12-22

### Added

- **Doctor readiness model, `--strict`, and `--read-only` (`src/agy_bus/db.py`, `src/agy_bus/cli.py`):** Added `connect_db_readonly()` (strict regular-file check, symlink refusal on `bus.db`/`logs/`, a temporary SQLite DB/WAL snapshot with `PRAGMA query_only = ON`, no bus directory/DB creation or `chmod`) and `inspect_db_readonly()` (verifies `tasks` and `workspace_quarantine` via `sqlite_master` so unmigrated v0.3 DBs report `schema_ready=false` without triggering migrations). Added `ready`, `issues`, `read_only`, and `service_logs` fields to `agy-bus doctor --json` plus `Readiness` / `Issues` / `Service logs` lines in text output. Non-blocking `hints` (legacy `AGY_TASK_TIMEOUT=1800`, non-`0600` task logs, service logs > 5 MiB) never mark the system unready. Added `--strict` (exit `0 if ready else 1`, while keeping default exit `0 if db_ok else 1` and `"ok": bool(db_ok)` backward-compatible) and `--read-only` (no bus directory writes; uses temporary snapshot files, clean `db_ok=false` when DB is absent).
- **In-place service log audit & maintenance (`src/agy_bus/output.py`, `src/agy_bus/cli.py`):** Added `inspect_service_logs()` and `clean_service_logs()` restricted to the fixed whitelist `mcp_server.log`, `worker.launchd.stdout.log`, and `worker.launchd.stderr.log`. Refuses symlinked `logs/` and skips symlink/hard-link/FIFO entries without blocking; `--dry-run` is strictly read-only (`O_RDONLY | O_NOFOLLOW | O_NONBLOCK`) and reports exact `would_reclaim_bytes`; non-dry-run opens via `dir_fd` + `O_NOFOLLOW | O_NONBLOCK` + `S_ISREG` race checks, tightens permissions to `0600` via `os.fchmod`, and truncates **in place** using `os.pwrite` + `os.ftruncate` (preserving the inode, never `unlink`/`rename`; stop all writers before truncation because they do not share the cleanup lock), aligning kept tails to line boundaries (default `512 KiB`; `0` truncates to empty). Integrated into `agy-bus doctor` (`service_logs` + non-blocking > `5 MiB` hint) and `agy-bus clean --service-logs [--service-log-max-bytes N]`.
- **Explicit `workspace` filtering (`src/agy_bus/db.py`, `src/agy_bus/mcp_server.py`, `src/agy_bus/cli.py`):** Added `list_tasks(workspace=...)` and `agy-bus status --workspace DIR` matching persisted `workspace_key` exactly while preserving exact `cwd` matching (unresolved pending tasks and legacy v0.3 rows lacking `workspace_key` do not match `workspace=...`). Added control-character and lone UTF-16 surrogate validation for CLI `--cwd` / `--workspace` flags and MCP `list_tasks`.

### Fixed

- **Conservative Git probe mutex & per-tick probe budget (`src/agy_bus/env.py`, `src/agy_bus/worker.py`, `src/agy_bus/db.py`):** Added structured `WorkspaceProbeResult` (`git_root` / `not_git` / `probe_failed`) pinning `LC_ALL=C` and clearing `LANGUAGE`/`GIT_CEILING_DIRECTORIES` so locale overrides cannot mask `"not a git repository"`. When probing fails (missing `git`, timeout, dubious ownership, unexpected exit, or unstatable `cwd`), the Worker logs a warning, falls back to canonical `cwd` to prevent starvation, and conservatively serializes overlapping ancestor/descendant busy or quarantined workspaces while unrelated repos remain parallel. Added `AGY_MAX_WORKSPACE_PROBES_PER_TICK` (default `16`, `>= 1`) per-tick unique `cwd` probe budget with in-tick caching, `reset_pending_workspace_keys()` on Worker startup to re-probe stale pending tasks, and quarantine entry probing refreshed after `agy-bus refresh-env`.

### Documentation

- **Version bump to `2.0.3` & docs sync (`pyproject.toml`, `uv.lock`, `server.json`, `README.md`, `README.zh-CN.md`, `docs/workflow.md`, `SECURITY.md`, `assets/architecture.svg`, `tests/test_metadata_and_docs.py`):** Updated version references to `2.0.3` (keeping `server.json` free of PyPI `packages`, deferred to `v2.1.0`) and documented `doctor --strict --read-only`, `clean --service-logs`, conservative Git probing, and `list_tasks(workspace=...)`.

---

## [2.0.2] - 2026-12-22

### Fixed

- **Atomic SQLite migrations & read-only schema fast path (`src/agy_bus/db.py`):** Switched `init_db` to verify WAL mode, `PRAGMA user_version = 2`, tables, indexes, and required v2.0 columns via a pure read-only fast path before acquiring a write lock. Wrapped schema creation, `ALTER TABLE` migrations, legacy v0.3 pending shell cancellation, indexes, and `user_version` bump inside a single `BEGIN IMMEDIATE` transaction so upgrades commit or roll back atomically. Added bounded retry for `PRAGMA journal_mode=WAL` under active `busy_timeout`.
- **Worker completion self-heal & graceful shutdown (`src/agy_bus/worker.py`, `src/agy_bus/db.py`):** Added an in-memory `_pending_completions` retry queue to avoid losing completion results during transient SQLite write-lock contention via retries and bounded shutdown flushing; while flushing, the Worker reports `degraded=true`, `pending_completions`, and `last_persistence_error` in `host_state.json` and pauses launching new tasks until recovered, with shutdown draining and final flush attempts. Surfaced `allow_host_commands`, `default_task_timeout`, and `queue_ttl` in `host_state.json`.
- **Strict fail-closed `AGY_ALLOWED_ROOTS` (`src/agy_bus/env.py`):** Fails closed when `AGY_ALLOWED_ROOTS` is non-empty and contains no valid absolute roots (including separator-only values such as `":"`), while ignoring individual invalid relative entries when mixed with valid absolute roots.
- **MCP protocol compliance & error contract (`src/agy_bus/mcp_server.py`, `pyproject.toml`, `uv.lock`):** Raised verified dependency floors to `mcp>=1.30.0,<2.0.0` and `pydantic>=2.11.0,<3.0.0`; converted MCP tool handlers to async with `asyncio.to_thread` DB offloading and explicit `CallToolResult` payloads (`isError=true` for invalid parameters, pre-enqueue `db_busy`, `request_id_conflict`, `task_not_found`, `invalid_cursor`, and `log_unavailable`; `isError=false` with `accepted=true`, `task_id`, `status="unknown"`, and `poll_error` when post-enqueue polling fails; `isError=false` for shell failure/`timed_out`/`cancelled`/`interrupted`). Added `server._mcp_server.version = __version__`, UTF-8 surrogate-safe JSON serialization (`_dumps`), strict `allowed_roots` validation in `get_host_info`, and `_SafePrivateFileHandler` (`O_NOFOLLOW | O_NONBLOCK`, `S_ISREG`, `0600`, refusing symlinked `logs/`).
- **Live `read_task_output` pagination & search accuracy (`src/agy_bus/output.py`):** Added live zero-newline `partial` reads, continuous chunk-boundary literal search matching, SHA-256 query-fingerprinted cursors bound to file `(dev, ino)` with strict canonical integer parsing (`invalid_cursor` on tamper/drift), and accurate byte-offset mapping across invalid UTF-8 sequences (`_utf8_span_error_handler`).
- **Installer safety, honest tarball updates & doctor resilience (`install.sh`, `src/agy_bus/cli.py`, `src/agy_bus/db.py`):** Hardened `install.sh` to validate target project directories, verify git repo roots and expected remote fetch URLs before pulling, stage tarball extractions while preserving `.agy_bus`/`.venv`/`.git`, and support `AGY_BUS_REPO_URL` / `AGY_BUS_TARBALL_URL` / `AGY_BUS_GIT_BIN` test overrides. Made `agy-bus update` fail explicitly with installer guidance on tarball/non-git installs and verify git toplevel root before pulling. Hardened `agy-bus doctor` to report `db_ok=false` and `db_error` cleanly on SQLite init failures, and added non-blocking hints for legacy `AGY_TASK_TIMEOUT=1800` plist entries and pre-v2.0 non-`0600` `task_*.log` files.

### Changed

- **Honest `ToolAnnotations` (`src/agy_bus/mcp_server.py`):** Annotated `run_host_command` as `readOnlyHint=false, destructiveHint=true, idempotentHint=false, openWorldHint=true`, `cancel_task` as `readOnlyHint=false, destructiveHint=true, idempotentHint=true, openWorldHint=false`, and the four read-only tools explicitly with `readOnlyHint=true, destructiveHint=false, idempotentHint=true, openWorldHint=false`.
- **Package metadata & linting (`pyproject.toml`, `server.json`, `uv.lock`):** Added `authors`, PyPI `classifiers`, `Documentation` and `Changelog` URLs, and a dedicated `lint` dependency group (`ruff>=0.8.0`, `pyyaml>=6.0.0`, keeping `dev` lean with `pytest>=8.0.0` only) plus `[tool.ruff]` configuration (`target-version = "py311"`, `line-length = 120`, rules `E`/`F`/`W`/`B`, ignoring `E501`). Kept `server.json` without PyPI `packages` (deferred to v2.1.0).

### Documentation & CI

- **Calibrated bilingual docs, diagram & security disclosure (`README.md`, `README.zh-CN.md`, `docs/workflow.md`, `SECURITY.md`, `CONTRIBUTING.md`, `assets/architecture.svg`):** Updated version badges to `v2.0.2` and unified `tools/list` size wording to `~4 KB`; aligned all JSON response examples with live runtime output (10-digit Unix-second `task_id`, `log_capped`/`readable_lines`, `[lines ...]` window format, `next_read.task_id`, `already used` conflict message, `env_source: "login_shell"`, `bus_dir`, `allow_host_commands`); documented MCP `isError` and `AGY_TASK_TIMEOUT` contracts; replaced absolute claims ("zero deadlock", "immune to `path_helper`"); placed an upfront `> [!IMPORTANT]` security and persistence notice before Quick Start; rewrote v0.3 → v2.0 (and v2.0.0/v2.0.1 → v2.0.2) upgrade instructions as a reachable two-stage flow.
- **CI hardening & metadata tests (`.github/workflows/ci.yml`, `.github/dependabot.yml`, `tests/test_metadata_and_docs.py`):** Added top-level `permissions: contents: read`, expanded test matrix to Python `3.11` / `3.12` / `3.13` across `macos-latest` and `ubuntu-latest`, added `uv lock --check`, `compileall`, `ruff check`, `bash -n install.sh`, a `compat-deps` matrix job (`mcp==1.30.0` + `pydantic==2.11.0` and latest compatible range), weekly Dependabot checks for `uv` and `github-actions`, and automated tests validating versions, `server.json`, SVG XML, README JSON examples, relative Markdown links, and CI/Dependabot config structure.

---

## [2.0.1] - 2026-12-21

### Fixed

- **Installer cwd regression (`install.sh`):** Replaced bare `.venv/bin/pytest -q` (which collected tests in the caller's `$PWD`) with a fast (<0.5s) self-check anchored to `PROJECT_DIR` and an explicit `--test` flag running `(cd "$PROJECT_DIR" && .venv/bin/pytest -q tests/)`.
- **`--no-service` semantics (`install.sh`):** `--no-service` now skips `install-service` completely so `~/Library/LaunchAgents/com.local.agy-bus.worker.plist` is neither created nor modified.
- **v0.3 pending shell migration (`src/agy_bus/db.py`):** Legacy v0.3 `pending` `kind='shell'` tasks without `queue_expires_at` are cancelled (`exit_code=-15`) during v2.0 schema migration so stale pre-upgrade commands never silently run.
- **Live-orphan workspace quarantine (`src/agy_bus/db.py`, `worker.py`, `mcp_server.py`, `cli.py`):** Persisted `workspace_quarantine` across Worker restarts whenever crash recovery detects a still-live process group (`pgid_alive=True`), auto-releasing when the orphan exits and adding `agy-bus unlock [workspace | --all]`, plus `doctor` / `status` / `get_host_info` / pending `hint` visibility.
- **Unified process-group lifecycle cleanup (`src/agy_bus/worker.py`):** Lifted process cleanup into a single `execute_task` `finally` guard with a 0ms `killpg(pgid, 0)` fast path, terminating lingering background children after normal exit, cancel/exit races, and post-`Popen` internal failures.
- **Worker-authoritative `AGY_QUEUE_TTL` (`src/agy_bus/db.py`, `worker.py`, `mcp_server.py`):** MCP Bridge defers `queue_expires_at` to the Worker unless explicitly overridden in the bridge environment, so LaunchAgent plist `AGY_QUEUE_TTL` changes (shorter or longer) take real effect.
- **End-to-end MCP call deadline & non-blocking DB access (`src/agy_bus/db.py`, `mcp_server.py`):** Enforced an absolute call-entry deadline deducting SQLite enqueue time from the wait window, moved async tool DB operations into `asyncio.to_thread` with a bounded `2000ms` bridge `busy_timeout` (`AGY_MCP_DB_BUSY_TIMEOUT_MS`), and returned structured retryable `db_busy` responses under lock contention.
- **Strict `task_id`-only log access & cleanup (`src/agy_bus/output.py`, `cli.py`, `db.py`):** Removed legacy DB `log_path` fallbacks in `agy-bus logs` and `prune_tasks`, unifying CLI and MCP log reads onto `output.open_regular_log_readonly` (`O_NOFOLLOW | O_NONBLOCK` + `S_ISREG`).

### Documentation

- Clarified `request_id` idempotency retention window (active while the task remains in history, default 14d / ≥50 newest tasks), POSIX process-group cleanup boundaries, `--test`, `agy-bus unlock`, and `AGY_MCP_DB_BUSY_TIMEOUT_MS`.

---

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
