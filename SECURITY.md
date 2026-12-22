# Security Policy

## Trust Model

`agy-bus` is a **local developer tool** designed for a single macOS user running Gemini Desktop (or another local stdio MCP client) on their own machine.

Please understand its security boundary clearly before installing:

1. **Connected Folders do NOT sandbox the LaunchAgent Worker.**
   - `agy-bus-mcp` operates inside the MCP client's local sandbox and only touches `.agy_bus/`.
   - `agy-bus-worker` runs as your macOS user `LaunchAgent` with your real host `PATH`, network access, SSH agent, and Keychain credentials.
   - Any approved `run_host_command` call executes with those host user privileges. Only connect `agy-bus` to trusted repositories and workspaces.
2. **`AGY_ALLOWED_ROOTS` is a wrong-directory guardrail, not OS isolation.**
   - Setting `AGY_ALLOWED_ROOTS=/path/a:/path/b` ensures the Worker checks `os.path.realpath(cwd)` via `os.path.commonpath` before spawning `/bin/bash -c` (and fails closed if non-empty with no valid absolute roots).
   - It prevents accidentally running commands in the wrong folder, but does not restrict what a script inside an allowed folder can read or write once started.
3. **No command-string regex blocklists.**
   - Shell regex blacklists are trivial to bypass (quoting, scripts, indirect execution) and create false confidence. `agy-bus` relies on explicit MCP client approval, trusted workspace hygiene, honest tool annotations (`run_host_command`: `destructiveHint=true, openWorldHint=true`; `cancel_task`: `destructiveHint=true`), and the optional `AGY_ALLOW_HOST_COMMANDS=0` kill switch instead.
4. **Shared `AGY_BUS_DIR` trust boundary & command persistence.**
   - Any local process that can write to `AGY_BUS_DIR` can enqueue commands to the Worker.
   - Never pass plaintext secrets or tokens in command arguments: commands, output, and metadata persist in `.agy_bus/bus.db` and `.agy_bus/logs/task_*.log` (default `0700`/`0600`, retained 14 days / ≥50 newest tasks). If pre-v2.0 `0644` logs remain, `agy-bus doctor` detects them and prints a symlink-safe remediation command.
5. **POSIX process-group cleanup boundary.**
   - Worker termination uses `killpg` (`SIGTERM → SIGKILL`) on the task's process group and cannot track descendants that deliberately detach into a new session via `setsid`.

## Built-In Hardening Controls

- **Private file permissions:** `.agy_bus/` and `.agy_bus/logs/` are created/tightened to `0700`; `bus.db`, `host_state.json`, `worker.lock`, `refresh_env.request`, `mcp_server.log`, and task logs use `0600`.
- **Path & symlink/FIFO defense:** All task log paths are derived exclusively from strict `task_id` validation (`^task_\d+_[0-9a-f]{8}$`), ignoring arbitrary `log_path` DB values. Log opens use `O_NOFOLLOW | O_NONBLOCK` + `fstat(S_ISREG)` verification, and symlinked `logs/` directories are refused.
- **Whitelisted environment import:** The L2 login-shell probe imports only explicit toolchain variables (`PATH`, `HOMEBREW_*`, `BUN_INSTALL`, `PNPM_HOME`, `NVM_DIR`, `PYENV_ROOT`, `GOPATH`, `CARGO_HOME`, `RUSTUP_HOME`, `UV_CACHE_DIR`, `VOLTA_HOME`, `ASDF_DATA_DIR`) and strips `BASH_ENV`, `ENV`, `CDPATH`, and `PROMPT_COMMAND`.
- **No replay of legacy or unknown-state commands:** Legacy non-shell rows from v0.3 databases are rejected (`exit_code: -4`), and tasks in flight across a Worker crash are marked `interrupted` rather than re-run.

## Supported Versions

| Version | Supported |
| :--- | :--- |
| `2.0.x` (current: `2.0.3`) | Yes |
| `0.3.x` (`v0.3.0-legacy`) | Frozen / no security fixes |

## Reporting a Vulnerability

If you discover a security vulnerability (such as symlink traversal, privilege/boundary bypass, lock/queue tampering, or credential leakage in logs/diagnostics):

- **Do not** open a public GitHub Issue with exploit details.
- Report it privately via [GitHub Security Advisories](https://github.com/backtomyfuture/agy-bus/security/advisories/new).
- Include reproduction steps, macOS/Python versions, and affected file paths. We aim to acknowledge reports within 72 hours.
