"""Unified CLI for agy-bus · Host Command MCP."""

from __future__ import annotations

import argparse
import json
import os
import platform
import plistlib
import shlex
import shutil
import sqlite3
import stat
import subprocess
import sys
from collections import deque
from pathlib import Path
from xml.sax.saxutils import escape as xml_escape

from agy_bus import __version__, db, env, mcp_server, output, worker

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PLIST_LABEL = "com.local.agy-bus.worker"
PLIST_TEMPLATE_PATH = Path(__file__).resolve().parent / "worker.plist.example"

RECOMMENDED_MCP_DESCRIPTION = """\
Host macOS shell command runner for tests, builds, linters, package managers (npm/node/pytest/uv), gh CLI, and host-side scripts that need real host PATH, network, or credentials.
Rules:
- Use run_host_command for host shell execution instead of retrying sandboxed client:run_command when host toolchains, network, or auth are needed.
- Keep using Gemini's native file tools for reading/editing local files, and keep using enabled official MCPs (e.g. Git MCP, GitHub MCP) for operations they cover.
- When command output is truncated or fails, call read_task_output using the returned next_read range instead of re-running the command with grep/tail.
- If a command may have been interrupted by an MCP reconnect, call list_tasks(cwd=...) before re-running commands with side effects."""


def get_plist_path() -> Path:
    """Resolve the LaunchAgent plist path (honors AGY_PLIST_PATH for tests)."""
    override = os.environ.get("AGY_PLIST_PATH")
    if override and override.strip():
        return Path(os.path.expanduser(override.strip()))
    return Path.home() / "Library" / "LaunchAgents" / f"{PLIST_LABEL}.plist"


def _dir_size_bytes(path: Path) -> int:
    total = 0
    try:
        if path.is_symlink() or not path.is_dir():
            return 0
        for root, _dirs, files in os.walk(path, onerror=lambda _err: None, followlinks=False):
            for fname in files:
                fpath = os.path.join(root, fname)
                try:
                    st = os.lstat(fpath)
                    if stat.S_ISREG(st.st_mode):
                        total += st.st_size
                except OSError:
                    pass
    except OSError:
        return 0
    return total


def _format_bytes(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    return f"{num_bytes / (1024 * 1024):.2f} MB"


def _octal_mode(path: Path) -> str | None:
    try:
        return oct(stat.S_IMODE(path.stat().st_mode))
    except OSError:
        return None


def _check_plist_drift(plist_path: Path) -> list[str]:
    if not plist_path.is_file():
        return []
    try:
        text = plist_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ["Unable to read LaunchAgent plist."]
    issues: list[str] = []
    if "<key>AGY_BIN</key>" in text:
        issues.append("Deprecated AGY_BIN key present in plist; run `agy-bus install-service`.")
    if "<key>AGY_ALLOW_SKIP_PERMISSIONS</key>" in text:
        issues.append("Deprecated AGY_ALLOW_SKIP_PERMISSIONS key present in plist; run `agy-bus install-service`.")
    if "<key>AGY_NOTIFY_MIN_SECONDS</key>" not in text:
        issues.append("Missing AGY_NOTIFY_MIN_SECONDS key in plist; run `agy-bus install-service`.")
    return issues


DEPRECATED_PLIST_ENV_KEYS = frozenset({"AGY_BIN", "AGY_ALLOW_SKIP_PERMISSIONS"})


def _render_plist(
    project_dir: Path,
    existing_plist_path: Path | None = None,
) -> tuple[str, list[str]]:
    resolved_dir = str(project_dir.resolve())
    template = PLIST_TEMPLATE_PATH.read_text(encoding="utf-8")
    rendered_xml = template.replace("__PROJECT_DIR__", xml_escape(resolved_dir))
    plist_data = plistlib.loads(rendered_xml.encode("utf-8"))
    env_vars = dict(plist_data.get("EnvironmentVariables") or {})
    preserved_keys: list[str] = []

    if existing_plist_path is not None and existing_plist_path.is_file():
        try:
            existing_data = plistlib.loads(existing_plist_path.read_bytes())
        except Exception:
            existing_data = None
        if isinstance(existing_data, dict):
            old_env = existing_data.get("EnvironmentVariables")
            old_dir = existing_data.get("WorkingDirectory")
            same_dir = isinstance(old_dir, str) and old_dir == resolved_dir
            if isinstance(old_env, dict):
                old_bus = old_env.get("AGY_BUS_DIR")
                if Path(__file__).resolve().parent.parent.name == "site-packages" and isinstance(old_bus, str):
                    if Path(os.path.expanduser(old_bus)).resolve() != db.get_bus_dir():
                        raise OSError(f"Existing LaunchAgent uses {old_bus}; set AGY_BUS_DIR to the existing database before reinstalling")
                for key, value in old_env.items():
                    if not isinstance(key, str) or not isinstance(value, str):
                        continue
                    if key in DEPRECATED_PLIST_ENV_KEYS:
                        continue
                    if key == "AGY_POLL_INTERVAL" and value == "1.5":
                        continue
                    if key == "AGY_BUS_DIR" and not same_dir:
                        continue
                    if key == "PATH" and env_vars.get("PATH") == value:
                        continue
                    if key not in env_vars or env_vars[key] != value:
                        preserved_keys.append(key)
                    env_vars[key] = value

    source_worker = project_dir / ".venv" / "bin" / "agy-bus-worker"
    if Path(__file__).resolve().parent.parent.name == "site-packages":
        source_worker = Path(sys.executable).parent / "agy-bus-worker"
        if not source_worker.is_file():
            raise OSError(f"Worker executable not found: {source_worker}")
    bus_path = db.get_bus_dir()
    if "AGY_BUS_DIR" in preserved_keys:
        old_bus_path = Path(os.path.expanduser(env_vars["AGY_BUS_DIR"])).resolve()
        if old_bus_path != bus_path:
            raise OSError(f"Existing LaunchAgent uses {old_bus_path}, but this process uses {bus_path}; set AGY_BUS_DIR explicitly before reinstalling")
    env_vars["AGY_BUS_DIR"] = str(bus_path)
    plist_data["ProgramArguments"] = [str(source_worker)]
    plist_data["WorkingDirectory"] = str(Path.home() if Path(__file__).resolve().parent.parent.name == "site-packages" else project_dir)
    plist_data["StandardOutPath"] = str(bus_path / "logs" / "worker.launchd.stdout.log")
    plist_data["StandardErrorPath"] = str(bus_path / "logs" / "worker.launchd.stderr.log")
    plist_data["EnvironmentVariables"] = env_vars
    output_bytes = plistlib.dumps(plist_data, sort_keys=False)
    # Sanity-parse rendered XML before writing to disk.
    plistlib.loads(output_bytes)
    return output_bytes.decode("utf-8"), sorted(set(preserved_keys))


def _print_recommended_description() -> None:
    print("\nRecommended Gemini Desktop MCP Description:")
    print("-" * 56)
    print(RECOMMENDED_MCP_DESCRIPTION)
    print("-" * 56)
    print(
        "Tip: Gemini Desktop caches custom Local MCP tools in CoreData and does not edit servers in place. "
        "When upgrading v0.3 -> v2.0, delete and re-add `agy-bus` in Settings -> Connected Apps -> Local MCP "
        "with the Description above so Gemini loads the 6 v2.0 tools."
    )


def _check_plist_legacy_timeout_hint(plist_path: Path) -> str | None:
    if not plist_path.is_file():
        return None
    try:
        plist_data = plistlib.loads(plist_path.read_bytes())
    except Exception:
        return None
    if not isinstance(plist_data, dict):
        return None
    env_vars = plist_data.get("EnvironmentVariables")
    if isinstance(env_vars, dict) and env_vars.get("AGY_TASK_TIMEOUT") == "1800":
        return (
            "LaunchAgent plist preserves legacy v0.3 AGY_TASK_TIMEOUT=1800 (1800s); "
            "MCP calls omitting timeout_seconds still use 120s. "
            "Edit the plist manually if you want to align with the v2.0 template default (120s)."
        )
    return None


def _count_legacy_log_permissions(bus_dir: Path) -> tuple[int, str | None]:
    try:
        logs_dir = db.get_logs_dir(bus_dir)
        if logs_dir.is_symlink() or not logs_dir.is_dir():
            return 0, None
        entries = list(logs_dir.iterdir())
    except (OSError, RuntimeError):
        return 0, None
    count = 0
    for entry in entries:
        if not (entry.name.startswith("task_") and entry.name.endswith(".log")):
            continue
        try:
            st = entry.lstat()
        except OSError:
            continue
        if not stat.S_ISREG(st.st_mode):
            continue
        if stat.S_IMODE(st.st_mode) != 0o600:
            count += 1
    if count > 0:
        hint = (
            f"Found {count} legacy task_*.log file(s) in {logs_dir} without 0600 permissions. "
            f"The parent logs/ directory is 0700 (isolated from other users); "
            f"tighten permissions with `find {shlex.quote(str(logs_dir))} -maxdepth 1 -type f -name 'task_*.log' -exec chmod 600 {{}} +` "
            f"or prune old logs with `agy-bus clean`."
        )
        return count, hint
    return 0, None


def _format_service_logs_summary(service_logs_info: dict) -> str:
    if service_logs_info.get("logs_dir_unsafe"):
        return "UNSAFE (symlinked or unreadable logs/)"
    files = service_logs_info.get("files") or {}
    skipped = service_logs_info.get("skipped_unsafe") or []
    total_bytes = int(service_logs_info.get("total_bytes") or 0)
    if not files:
        base = "none (0 B)"
    else:
        detail = ", ".join(f"{name}={_format_bytes(int(size))}" for name, size in files.items())
        base = f"{_format_bytes(total_bytes)} ({detail})"
    if skipped:
        base += f" [skipped unsafe: {', '.join(skipped)}]"
    return base


def _cmd_doctor(as_json: bool = False, strict: bool = False, read_only: bool = False) -> int:
    bus_dir: Path | None = None
    db_path: Path | None = None
    db_error: str | None = None
    db_ok = False
    schema_version: int | None = None
    schema_ready = False
    state = None
    legacy: dict[str, int] = {"total": 0, "pending": 0}
    quarantined: list[dict] = []
    try:
        bus_dir = db.get_bus_dir()
        db_path = db.get_db_path(bus_dir)
        if read_only:
            try:
                db_info = db.inspect_db_readonly(bus_dir)
            except FileNotFoundError:
                db_ok = False
                db_error = "SQLite DB does not exist (read-only mode did not create it)"
            else:
                db_path = db_info["db_path"]
                db_ok = True
                schema_version = db_info["schema_version"]
                schema_ready = bool(db_info["schema_ready"])
                legacy = db_info["legacy"]
                quarantined = db_info["quarantined"]
        else:
            db_path = db.init_db(bus_dir)
            db_ok = db_path.is_file()
            schema_version = db.CURRENT_SCHEMA_VERSION if db_ok else None
            schema_ready = bool(db_ok)
            legacy = db.count_legacy_tasks(bus_dir)
            quarantined = db.list_quarantined_workspaces(bus_dir)
    except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
        db_ok = False
        db_error = str(exc)
        schema_version = None
        schema_ready = False
        legacy = {"total": 0, "pending": 0}
        quarantined = []

    if bus_dir is not None:
        try:
            state = db.read_host_state(bus_dir)
        except (OSError, ValueError, RuntimeError):
            state = None

    state_valid = isinstance(state, dict)
    worker_alive, hb_age = mcp_server._compute_worker_liveness(state if state_valid else None)
    worker_version = state.get("worker_version") if state_valid else None
    version_compatible = mcp_server._is_version_compatible(__version__, worker_version)
    worker_degraded = bool(state.get("degraded")) if (worker_alive and state_valid) else False
    raw_pending = state.get("pending_completions") if (worker_alive and state_valid) else None
    pending_completions = (
        raw_pending
        if isinstance(raw_pending, int) and not isinstance(raw_pending, bool) and raw_pending >= 0
        else 0
    )
    raw_last_error = state.get("last_persistence_error") if (worker_alive and state_valid and worker_degraded) else None
    last_persistence_error = raw_last_error if isinstance(raw_last_error, str) and raw_last_error else None
    host_path = state.get("path") if state_valid and isinstance(state.get("path"), str) else None
    tools = env.resolve_tools(env_path=host_path)
    plist_path = get_plist_path()
    plist_drift = _check_plist_drift(plist_path)
    if bus_dir is not None:
        service_logs_info = output.inspect_service_logs(bus_dir)
    else:
        service_logs_info = {
            "logs_dir_unsafe": True,
            "logs_dir_exists": False,
            "files": {},
            "total_bytes": 0,
            "skipped_unsafe": [],
        }

    issues: list[str] = []
    if not db_ok:
        issues.append(f"SQLite DB not ready: {db_error or 'missing'}")
    elif read_only and not schema_ready:
        issues.append(
            f"SQLite schema or journal mode is not ready for v{db.CURRENT_SCHEMA_VERSION} "
            f"(user_version={schema_version}); run `agy-bus doctor` or start the Worker to migrate."
        )
    if not worker_alive:
        if state is None:
            issues.append("Worker is not started (run `agy-bus install-service` or `agy-bus worker`).")
        elif hb_age is None:
            issues.append("Worker is offline (heartbeat timestamp invalid or missing).")
        else:
            issues.append(f"Worker is offline (last heartbeat {hb_age}s ago).")
    elif not version_compatible:
        issues.append(
            f"Bridge/Worker major version mismatch (bridge={__version__}, worker={worker_version})."
        )
    if worker_alive and state_valid and state.get("allow_host_commands") is False:
        issues.append("Worker has host commands disabled (AGY_ALLOW_HOST_COMMANDS=0).")
    if worker_degraded:
        issues.append(
            f"Worker persistence degraded (pending_completions={pending_completions}, "
            f"error={last_persistence_error or 'unknown'})."
        )
    for drift_issue in plist_drift:
        issues.append(drift_issue)
    if quarantined:
        issues.append(
            f"{len(quarantined)} quarantined workspace(s); verify orphan processes and run `agy-bus unlock`."
        )
    if legacy["pending"] > 0:
        issues.append(
            f"{legacy['pending']} pending legacy non-shell task(s) must be rejected by the v2.0 Worker."
        )
    ready = len(issues) == 0

    hints: list[str] = []
    if db_error is not None:
        hints.append(f"SQLite bus initialization failed: {db_error}")
    timeout_hint = _check_plist_legacy_timeout_hint(plist_path)
    if timeout_hint:
        hints.append(timeout_hint)
    if bus_dir is not None:
        legacy_log_permissions_count, log_perm_hint = _count_legacy_log_permissions(bus_dir)
        if log_perm_hint:
            hints.append(log_perm_hint)
    else:
        legacy_log_permissions_count = 0
    if int(service_logs_info.get("total_bytes") or 0) > output.SERVICE_LOG_WARN_TOTAL_BYTES:
        hints.append(
            f"Service logs total {_format_bytes(int(service_logs_info['total_bytes']))} "
            f"(> {_format_bytes(output.SERVICE_LOG_WARN_TOTAL_BYTES)}); "
            "preview cleanup with `agy-bus clean --service-logs --dry-run`."
        )

    venv_mcp = Path(sys.executable).parent / "agy-bus-mcp"
    mcp_path = str(venv_mcp) if venv_mcp.exists() else (shutil.which("agy-bus-mcp") or str(venv_mcp))
    cli_in_path = shutil.which("agy-bus")

    if bus_dir is not None:
        try:
            bus_is_symlink = bus_dir.is_symlink()
        except (OSError, RuntimeError):
            bus_is_symlink = True
        bus_size_bytes = 0 if bus_is_symlink else _dir_size_bytes(bus_dir)
        dir_mode = _octal_mode(bus_dir)
        bus_dir_display = str(bus_dir)
    else:
        bus_size_bytes = 0
        dir_mode = None
        bus_dir_display = os.environ.get("AGY_BUS_DIR") or str(db.DEFAULT_BUS_DIR)
    db_mode = _octal_mode(db_path) if db_path is not None else None
    db_path_display = str(db_path) if db_path is not None else None
    exit_code = (0 if ready else 1) if strict else (0 if db_ok else 1)

    if as_json:
        payload = {
            "ok": bool(db_ok),
            "ready": ready,
            "issues": issues,
            "read_only": bool(read_only),
            "version": __version__,
            "platform": platform.system(),
            "python_version": platform.python_version(),
            "bus_dir": bus_dir_display,
            "bus_dir_mode": dir_mode,
            "bus_size_bytes": bus_size_bytes,
            "db_path": db_path_display,
            "db_mode": db_mode,
            "db_ok": db_ok,
            "db_error": db_error,
            "cli_in_path": cli_in_path,
            "mcp_command": mcp_path,
            "worker_alive": worker_alive,
            "worker_pid": state.get("worker_pid") if state_valid else None,
            "worker_version": worker_version,
            "version_compatible": version_compatible,
            "worker_degraded": worker_degraded,
            "pending_completions": pending_completions,
            "last_persistence_error": last_persistence_error,
            "heartbeat_age_seconds": hb_age,
            "shell": state.get("shell") if state_valid else None,
            "env_source": state.get("env_source") if state_valid else None,
            "env_degraded": state.get("env_degraded") if state_valid else None,
            "env_degraded_reason": state.get("env_degraded_reason") if state_valid else None,
            "tools": tools,
            "legacy_tasks": legacy,
            "legacy_log_permissions_count": legacy_log_permissions_count,
            "service_logs": service_logs_info,
            "quarantined_workspaces": quarantined,
            "plist_path": str(plist_path),
            "plist_exists": plist_path.is_file(),
            "plist_drift": plist_drift,
            "hints": hints,
            "recommended_mcp_description": RECOMMENDED_MCP_DESCRIPTION,
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
        return exit_code

    mode_suffix = " [read-only]" if read_only else ""
    print(f"agy-bus · Host Command MCP doctor (v{__version__}){mode_suffix}")
    print("=" * 56)
    readiness_label = "READY" if ready else f"NOT READY ({len(issues)} issue(s))"
    print(f"Readiness      : {readiness_label}")
    print(f"Platform       : {platform.system()} {platform.release()} (Python {platform.python_version()})")
    print(f"Bus directory  : {bus_dir_display} ({_format_bytes(bus_size_bytes)}, mode={dir_mode})")
    db_status_label = "OK" if db_ok else (f"ERROR ({db_error})" if db_error else "MISSING")
    print(f"SQLite DB      : {db_path_display} ({db_status_label}, mode={db_mode})")
    print(f"Service logs   : {_format_service_logs_summary(service_logs_info)}")
    print(f"Legacy tasks   : total={legacy['total']} pending={legacy['pending']}")
    print(f"agy-bus in PATH: {cli_in_path or 'NOT IN PATH (symlink ~/.local/bin/agy-bus)'}")
    if worker_alive:
        compat = "OK" if version_compatible else f"MISMATCH (bridge={__version__}, worker={worker_version})"
        degraded_suffix = (
            f" DEGRADED (pending_completions={pending_completions}, error={last_persistence_error or 'unknown'})"
            if worker_degraded
            else ""
        )
        print(
            f"Worker status  : RUNNING (pid={state.get('worker_pid')}, version={worker_version}, compat={compat}, hb={hb_age}s ago)"
            f"{degraded_suffix}"
        )
    elif state is not None:
        if hb_age is None:
            print("Worker status  : STALE / OFFLINE (heartbeat timestamp invalid or missing)")
        else:
            print(f"Worker status  : STALE / OFFLINE (last heartbeat {hb_age}s ago)")
    else:
        print("Worker status  : NOT STARTED (run `agy-bus install-service` or `agy-bus worker`)")
    if state is not None:
        degraded_note = f" [DEGRADED: {state.get('env_degraded_reason')}]" if state.get("env_degraded") else ""
        print(f"Host env       : shell={state.get('shell')} source={state.get('env_source')}{degraded_note}")
    print("Tools (which)  : " + ", ".join(f"{k}={'OK' if v else 'missing'}" for k, v in tools.items()))
    if issues:
        print("Issues         :")
        for issue in issues:
            print(f"  - {issue}")
    if quarantined:
        print("Quarantined    :")
        for q in quarantined:
            print(
                f"  - {q['workspace_key']} (task={q['task_id']}, pgid={q['pgid']}; "
                f"unlock via `agy-bus unlock {q['workspace_key']}`)"
            )
    if plist_drift:
        print("Plist warnings :")
        for issue in plist_drift:
            print(f"  - {issue}")
    if hints:
        print("Hints          :")
        for hint in hints:
            print(f"  - {hint}")
    print("-" * 56)
    print("Gemini Desktop Local MCP Command:")
    print(f"  {mcp_path}")
    _print_recommended_description()
    return exit_code


def _validate_status_filter_path(value: str | None, flag: str) -> str | None:
    if not value:
        return None
    try:
        if mcp_server._has_control_chars(value):
            raise ValueError(f"{flag} must not contain control characters")
        value.encode("utf-8")
    except (UnicodeError, ValueError) as exc:
        raise ValueError(f"Invalid {flag}: {exc}") from exc
    return value


def _cmd_status(
    limit: int,
    status: str | None,
    cwd: str | None,
    workspace: str | None = None,
) -> int:
    try:
        safe_cwd = _validate_status_filter_path(cwd, "--cwd")
        safe_workspace = _validate_status_filter_path(workspace, "--workspace")
    except (UnicodeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    bus_dir = db.get_bus_dir()
    state = db.read_host_state(bus_dir)
    worker_alive, hb_age = mcp_server._compute_worker_liveness(state)
    env_label = f", env={state.get('env_source')}" if state and state.get("env_source") else ""
    hb_label = f" (heartbeat {hb_age}s ago{env_label})" if hb_age is not None else ""
    print(f"Worker: {'ONLINE' if worker_alive else 'OFFLINE'}{hb_label}")
    quarantined = db.list_quarantined_workspaces(bus_dir)
    if quarantined:
        print("Quarantined workspaces:")
        for q in quarantined:
            print(f"  - {q['workspace_key']} (task={q['task_id']}, pgid={q['pgid']})")

    try:
        tasks = db.list_tasks(
            limit=limit,
            status=status or None,
            cwd=safe_cwd,
            workspace=safe_workspace,
            bus_dir=bus_dir,
        )
    except (UnicodeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    if not tasks:
        print("No tasks found.")
        return 0

    print(f"\n{'TASK ID':<26} {'STATUS':<12} {'EXIT':<6} {'TIME':<8} {'KIND':<8} {'CWD'}")
    print("-" * 96)
    for t in tasks:
        exit_str = "-" if t["exit_code"] is None else str(t["exit_code"])
        elapsed = mcp_server._compute_elapsed_seconds(t)
        time_str = "-" if elapsed is None else f"{elapsed:.1f}s"
        kind = t.get("kind") or "shell"
        print(f"{t['id']:<26} {t['status']:<12} {exit_str:<6} {time_str:<8} {kind:<8} {t['cwd']}")
    return 0


def _cmd_logs(task_id: str | None, lines: int) -> int:
    bus_dir = db.get_bus_dir()
    safe_lines = max(1, min(int(lines), 1000))
    logs_dir = db.get_logs_dir(bus_dir)

    if logs_dir.is_symlink():
        print(f"Refusing symlinked logs directory: {logs_dir}", file=sys.stderr)
        return 1

    if task_id:
        if not db.validate_task_id(task_id):
            print(f"Invalid task_id (refusing log access): {task_id}", file=sys.stderr)
            return 1
        target = db.derive_log_path(task_id, bus_dir)
    else:
        candidates = [
            logs_dir / "worker.launchd.stderr.log",
            logs_dir / "mcp_server.log",
        ]
        existing = [p for p in candidates if p.is_file() and not p.is_symlink()]
        if not existing:
            print(f"No worker log files found in {logs_dir}", file=sys.stderr)
            return 1
        target = max(existing, key=lambda p: p.stat().st_mtime)

    try:
        with output.open_regular_log_readonly(target, mode="r", expected_dir=logs_dir) as (fh, _info):
            tail = deque(fh, maxlen=safe_lines)
    except FileNotFoundError:
        print(f"Log file does not exist yet: {target}", file=sys.stderr)
        return 1
    except OSError as exc:
        print(f"Refusing unsafe or unreadable log file {target}: {exc}", file=sys.stderr)
        return 1

    print(f"==> {target} (last {safe_lines} lines) <==")
    sys.stdout.write("".join(tail))
    return 0


def _cmd_clean(
    days: int,
    keep_min: int,
    dry_run: bool,
    service_logs: bool = False,
    service_log_max_bytes: int = output.DEFAULT_SERVICE_LOG_MAX_BYTES,
) -> int:
    if service_log_max_bytes < 0:
        print(f"Error: --service-log-max-bytes must be >= 0, got {service_log_max_bytes}.", file=sys.stderr)
        return 1
    try:
        bus_dir = db.get_bus_dir()
    except (OSError, RuntimeError) as exc:
        print(f"Error: invalid AGY_BUS_DIR: {exc}", file=sys.stderr)
        return 1

    svc_res: dict | None = None
    if service_logs:
        if not dry_run:
            print("Warning: stop all service log writers before truncation; concurrent writes may be lost.", file=sys.stderr)
        try:
            svc_res = output.clean_service_logs(
                bus_dir,
                max_bytes=service_log_max_bytes,
                dry_run=dry_run,
            )
        except (OSError, ValueError) as exc:
            print(f"Error: failed to maintain service logs: {exc}", file=sys.stderr)
            return 1

    try:
        res = db.prune_tasks(keep_days=days, keep_min=keep_min, dry_run=dry_run, bus_dir=bus_dir)
    except (OSError, sqlite3.Error, ValueError) as exc:
        if svc_res is not None:
            if not dry_run and svc_res["files_cleaned"]:
                print(f"Service logs already truncated: {svc_res['files_cleaned']} file(s), "
                      f"{_format_bytes(svc_res['freed_bytes'])} reclaimed.", file=sys.stderr)
            for name, error in svc_res["errors"].items():
                print(f"Error cleaning {name}: {error}", file=sys.stderr)
        print(f"Error: failed to prune tasks: {exc}", file=sys.stderr)
        return 1
    prefix = "[dry-run] Would prune" if dry_run else "Pruned"
    print(
        f"{prefix} {res['deleted_tasks']} task(s) and {res['deleted_logs']} log file(s) "
        f"({_format_bytes(res['freed_bytes'])}; retention={res['keep_days']}d, keep_min={res['keep_min']})."
    )
    if svc_res is not None:
        svc_prefix = "[dry-run] Would truncate" if dry_run else "Truncated"
        reclaimed = svc_res["would_reclaim_bytes"] if dry_run else svc_res["freed_bytes"]
        print(
            f"{svc_prefix} {svc_res['files_cleaned']}/{svc_res['files_checked']} service log file(s) "
            f"({_format_bytes(reclaimed)}; max_bytes={svc_res['max_bytes']})."
        )
        for fname, info in svc_res["details"].items():
            if info["freed_bytes"] > 0:
                print(
                    f"  - {fname}: {_format_bytes(info['before_bytes'])} -> "
                    f"{_format_bytes(info['after_bytes'])} (freed {_format_bytes(info['freed_bytes'])})"
                )
        if svc_res["errors"]:
            for name, error in svc_res["errors"].items():
                print(f"Error cleaning {name}: {error}", file=sys.stderr)
        if svc_res["skipped_unsafe"]:
            print(
                f"Warning: skipped unsafe service log path(s): {', '.join(svc_res['skipped_unsafe'])}",
                file=sys.stderr,
            )
    return 1 if svc_res is not None and svc_res["errors"] else 0


def _cmd_install_service(target_dir: str | None = None, no_load: bool = False) -> int:
    project_dir = Path(os.path.expanduser(target_dir)).resolve() if target_dir else PROJECT_ROOT.resolve()
    if not PLIST_TEMPLATE_PATH.is_file():
        print(f"Plist template not found: {PLIST_TEMPLATE_PATH}", file=sys.stderr)
        return 1
    plist_path = get_plist_path()
    try:
        rendered, preserved = _render_plist(project_dir, existing_plist_path=plist_path)
        if not no_load:
            config = plistlib.loads(rendered.encode("utf-8"))
            logs_dir = Path(config["EnvironmentVariables"]["AGY_BUS_DIR"]) / "logs"
            db._ensure_private_dir(logs_dir.parent)
            db._ensure_private_dir(logs_dir)
    except (OSError, ValueError) as exc:
        print(f"Cannot prepare LaunchAgent: {exc}", file=sys.stderr)
        return 1
    plist_path.parent.mkdir(parents=True, exist_ok=True)
    plist_path.write_text(rendered, encoding="utf-8")
    print(f"Wrote LaunchAgent plist: {plist_path}")
    if preserved:
        print(f"Preserved custom EnvironmentVariables: {', '.join(preserved)}")

    if not no_load:
        if sys.platform != "darwin":
            print("Skipping launchctl load on non-macOS platform.")
        else:
            subprocess.run(["launchctl", "unload", "-w", str(plist_path)], check=False)
            proc = subprocess.run(["launchctl", "load", "-w", str(plist_path)], check=False)
            if proc.returncode != 0:
                print("Failed to load macOS LaunchAgent.", file=sys.stderr)
                return proc.returncode
            print(f"Loaded macOS LaunchAgent: {PLIST_LABEL}")

    _print_recommended_description()
    return 0


def _cmd_unlock(workspace: str | None, unlock_all: bool) -> int:
    bus_dir = db.get_bus_dir()
    if not unlock_all and not (workspace and workspace.strip()):
        print("Specify a workspace path or pass --all.", file=sys.stderr)
        return 1
    unlocked = db.unlock_workspace(workspace, unlock_all=unlock_all, bus_dir=bus_dir)
    if not unlocked:
        print("No matching quarantined workspace found.")
        return 0
    for ws in unlocked:
        print(f"Unlocked quarantined workspace: {ws}")
    return 0


def _cmd_refresh_env() -> int:
    bus_dir = db.get_bus_dir()
    try:
        marker = db.request_env_refresh(bus_dir)
    except OSError as exc:
        print(f"Failed to request environment refresh: {exc}", file=sys.stderr)
        return 1
    print(f"Requested host shell environment refresh ({marker}).")
    print("The running Worker will reload its whitelisted L2 env on its next poll cycle.")
    return 0


def _cmd_restart() -> int:
    plist = get_plist_path()
    if not plist.is_file():
        print(f"macOS LaunchAgent plist not found: {plist}", file=sys.stderr)
        print("Run `agy-bus install-service` first, or start foreground worker with `agy-bus worker`.", file=sys.stderr)
        return 1
    subprocess.run(["launchctl", "unload", "-w", str(plist)], check=False)
    proc = subprocess.run(["launchctl", "load", "-w", str(plist)], check=False)
    if proc.returncode == 0:
        print(f"Restarted macOS LaunchAgent: {PLIST_LABEL}")
        return 0
    print("Failed to reload macOS LaunchAgent.", file=sys.stderr)
    return proc.returncode


def _cmd_update(no_restart: bool) -> int:
    bus_dir = db.get_bus_dir()
    if db.get_db_path(bus_dir).is_file():
        running = db.list_tasks(limit=200, status="running", bus_dir=bus_dir)
        pending = db.list_tasks(limit=200, status="pending", bus_dir=bus_dir)
        legacy = db.count_legacy_tasks(bus_dir)
        if running:
            print(f"Warning: {len(running)} running task(s) detected; restarting Worker marks them 'interrupted'.", file=sys.stderr)
        if pending:
            print(f"Info: {len(pending)} pending task(s) currently queued.", file=sys.stderr)
        if legacy["pending"] > 0:
            print(
                f"Warning: {legacy['pending']} legacy pending non-shell task(s) will be rejected by v2.0 Worker.",
                file=sys.stderr,
            )

    git_bin = shutil.which("git")
    uv_bin = shutil.which("uv")

    if Path(__file__).resolve().parent.parent.name == "site-packages":
        print("This is a package installation. Update it with the package manager used to install it (uv tool, pipx, or pip).", file=sys.stderr)
        return 1
    if not (PROJECT_ROOT / ".git").exists() or not git_bin:
        reason = (
            f"{PROJECT_ROOT} is not a git clone (likely a tarball install)"
            if not (PROJECT_ROOT / ".git").exists()
            else "git is not available in PATH"
        )
        print(
            f"Error: cannot update via `agy-bus update` because {reason}.\n"
            f"No source code was pulled or updated. To upgrade, re-run the installer:\n"
            f"  curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- --dir {shlex.quote(str(PROJECT_ROOT))}",
            file=sys.stderr,
        )
        return 1

    toplevel_proc = subprocess.run(
        [git_bin, "-C", str(PROJECT_ROOT), "rev-parse", "--show-toplevel"],
        capture_output=True,
        text=True,
        check=False,
    )
    if toplevel_proc.returncode != 0:
        print(
            f"Error: failed to verify git repository root for {PROJECT_ROOT}: "
            f"{(toplevel_proc.stderr or '').strip() or 'rev-parse failed'}",
            file=sys.stderr,
        )
        return 1
    raw_toplevel = toplevel_proc.stdout.rstrip("\r\n")
    try:
        same_root = bool(raw_toplevel) and os.path.samefile(raw_toplevel, PROJECT_ROOT)
    except OSError:
        same_root = False
    if not same_root:
        print(
            f"Error: refusing to pull mismatched git repository root "
            f"({raw_toplevel or '<empty>'} != {PROJECT_ROOT.resolve()}).",
            file=sys.stderr,
        )
        return 1

    print(f"==> Updating repository in {PROJECT_ROOT}...")
    pull = subprocess.run([git_bin, "-C", str(PROJECT_ROOT), "pull", "--ff-only"], check=False)
    if pull.returncode != 0:
        print("git pull failed (local uncommitted changes or network issue).", file=sys.stderr)
        return pull.returncode

    if uv_bin:
        print("==> Syncing dependencies with uv...")
        sync = subprocess.run([uv_bin, "--directory", str(PROJECT_ROOT), "sync"], check=False)
        if sync.returncode != 0:
            return sync.returncode
    else:
        print("Warning: uv not found in PATH; skipping dependency sync.", file=sys.stderr)

    legacy_skill_dir = Path.home() / ".gemini" / "skills" / "agy-bus-orchestrator"
    if legacy_skill_dir.exists():
        print(
            f"Warning: legacy skill directory still exists at {legacy_skill_dir}; "
            "you may remove it manually.",
            file=sys.stderr,
        )

    if not no_restart:
        return _cmd_install_service(target_dir=str(PROJECT_ROOT), no_load=False)
    _print_recommended_description()
    return 0


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="agy-bus",
        description="agy-bus · Host Command MCP — reliable async host command runner for macOS.",
    )
    sub = parser.add_subparsers(dest="command")

    p_doctor = sub.add_parser("doctor", help="Check Python, bus.db perms, Worker health, tools, and plist drift.")
    p_doctor.add_argument("--json", action="store_true", dest="as_json", help="Emit machine-readable JSON output.")
    p_doctor.add_argument(
        "--strict",
        action="store_true",
        help="Exit non-zero unless end-to-end readiness checks pass.",
    )
    p_doctor.add_argument(
        "--read-only",
        action="store_true",
        dest="read_only",
        help="Inspect bus state strictly read-only without creating files or migrating schema.",
    )

    p_status = sub.add_parser("status", help="Show Worker status and recent tasks.")
    p_status.add_argument("--limit", type=int, default=10, help="Max tasks to show (default: 10).")
    p_status.add_argument("--status", default="", help="Filter by status.")
    p_status.add_argument("--cwd", default="", help="Filter by working directory.")
    p_status.add_argument("--workspace", default="", help="Filter by resolved workspace_key root.")

    p_logs = sub.add_parser("logs", help="View recent Worker logs or a specific task log.")
    p_logs.add_argument("task_id", nargs="?", default=None, help="Optional task_id to inspect.")
    p_logs.add_argument("--lines", "-n", type=int, default=60, help="Number of tail lines (default: 60).")

    p_clean = sub.add_parser("clean", help="Prune old terminal tasks and log files.")
    p_clean.add_argument("--days", type=int, default=14, help="Remove terminal tasks older than N days (default: 14).")
    p_clean.add_argument("--keep-min", type=int, default=50, help="Always retain at least N newest tasks (default: 50).")
    p_clean.add_argument("--dry-run", action="store_true", help="Preview what would be removed without deleting.")
    p_clean.add_argument(
        "--service-logs",
        action="store_true",
        dest="service_logs",
        help="Also preview or truncate service logs in place; stop all writers first to prevent data loss.",
    )
    p_clean.add_argument(
        "--service-log-max-bytes",
        type=int,
        default=output.DEFAULT_SERVICE_LOG_MAX_BYTES,
        dest="service_log_max_bytes",
        help=f"Max tail bytes to keep per service log (default: {output.DEFAULT_SERVICE_LOG_MAX_BYTES}; 0 truncates to empty).",
    )

    p_install = sub.add_parser("install-service", help="Render and optionally load the macOS LaunchAgent plist.")
    p_install.add_argument("--dir", default="", dest="target_dir", help="Project install directory (default: repo root).")
    p_install.add_argument("--no-load", action="store_true", help="Write plist without invoking launchctl.")

    sub.add_parser("refresh-env", help="Ask the running Worker to re-probe its whitelisted login-shell env.")
    p_unlock = sub.add_parser("unlock", help="Manually clear quarantined workspace(s) after verifying orphan processes.")
    p_unlock.add_argument("workspace", nargs="?", default="", help="Workspace root path to unlock.")
    p_unlock.add_argument("--all", action="store_true", dest="unlock_all", help="Unlock all quarantined workspaces.")
    sub.add_parser("restart", help="Restart the macOS LaunchAgent Worker service.")

    p_update = sub.add_parser("update", help="Pull latest agy-bus, sync dependencies, and refresh Worker service.")
    p_update.add_argument("--no-restart", action="store_true", help="Skip rewriting/reloading the LaunchAgent.")

    sub.add_parser("worker", help="Run the background Worker in the foreground.")
    sub.add_parser("mcp", help="Run the stdio MCP server.")

    args = parser.parse_args(argv)
    if args.command == "doctor":
        sys.exit(_cmd_doctor(as_json=args.as_json, strict=args.strict, read_only=args.read_only))
    elif args.command == "status":
        sys.exit(_cmd_status(args.limit, args.status or None, args.cwd or None, args.workspace or None))
    elif args.command == "logs":
        sys.exit(_cmd_logs(args.task_id, args.lines))
    elif args.command == "clean":
        sys.exit(
            _cmd_clean(
                args.days,
                args.keep_min,
                args.dry_run,
                service_logs=args.service_logs,
                service_log_max_bytes=args.service_log_max_bytes,
            )
        )
    elif args.command == "install-service":
        sys.exit(_cmd_install_service(target_dir=args.target_dir or None, no_load=args.no_load))
    elif args.command == "refresh-env":
        sys.exit(_cmd_refresh_env())
    elif args.command == "unlock":
        sys.exit(_cmd_unlock(args.workspace or None, args.unlock_all))
    elif args.command == "restart":
        sys.exit(_cmd_restart())
    elif args.command == "update":
        sys.exit(_cmd_update(args.no_restart))
    elif args.command == "worker":
        worker.main()
    elif args.command == "mcp":
        mcp_server.main()
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
