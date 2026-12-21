"""Unified CLI for agy-bus · Host Command MCP."""

from __future__ import annotations

import argparse
import json
import os
import platform
import plistlib
import shutil
import stat
import subprocess
import sys
from collections import deque
from pathlib import Path
from xml.sax.saxutils import escape as xml_escape

from agy_bus import __version__, db, env, mcp_server, worker

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PLIST_LABEL = "com.local.agy-bus.worker"
PLIST_TEMPLATE_PATH = PROJECT_ROOT / "scripts" / "com.local.agy-bus.worker.plist.example"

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
    if not path.exists():
        return 0
    for p in path.rglob("*"):
        if p.is_file():
            try:
                total += p.stat().st_size
            except OSError:
                pass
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


def _cmd_doctor(as_json: bool = False) -> int:
    bus_dir = db.get_bus_dir()
    db_path = db.init_db(bus_dir)
    state = db.read_host_state(bus_dir)
    worker_alive, hb_age = mcp_server._compute_worker_liveness(state)
    worker_version = state.get("worker_version") if state else None
    version_compatible = mcp_server._is_version_compatible(__version__, worker_version)
    legacy = db.count_legacy_tasks(bus_dir)
    quarantined = db.list_quarantined_workspaces(bus_dir)
    host_path = state.get("path") if isinstance(state, dict) and isinstance(state.get("path"), str) else None
    tools = env.resolve_tools(env_path=host_path)
    plist_path = get_plist_path()
    plist_drift = _check_plist_drift(plist_path)

    venv_mcp = Path(sys.executable).parent / "agy-bus-mcp"
    mcp_path = str(venv_mcp) if venv_mcp.exists() else (shutil.which("agy-bus-mcp") or str(venv_mcp))
    cli_in_path = shutil.which("agy-bus")

    bus_size_bytes = _dir_size_bytes(bus_dir)
    db_ok = db_path.is_file()
    dir_mode = _octal_mode(bus_dir)
    db_mode = _octal_mode(db_path)

    if as_json:
        payload = {
            "ok": bool(db_ok),
            "version": __version__,
            "platform": platform.system(),
            "python_version": platform.python_version(),
            "bus_dir": str(bus_dir),
            "bus_dir_mode": dir_mode,
            "bus_size_bytes": bus_size_bytes,
            "db_path": str(db_path),
            "db_mode": db_mode,
            "db_ok": db_ok,
            "cli_in_path": cli_in_path,
            "mcp_command": mcp_path,
            "worker_alive": worker_alive,
            "worker_pid": state.get("worker_pid") if state else None,
            "worker_version": worker_version,
            "version_compatible": version_compatible,
            "heartbeat_age_seconds": hb_age,
            "shell": state.get("shell") if state else None,
            "env_source": state.get("env_source") if state else None,
            "env_degraded": state.get("env_degraded") if state else None,
            "env_degraded_reason": state.get("env_degraded_reason") if state else None,
            "tools": tools,
            "legacy_tasks": legacy,
            "quarantined_workspaces": quarantined,
            "plist_path": str(plist_path),
            "plist_exists": plist_path.is_file(),
            "plist_drift": plist_drift,
            "recommended_mcp_description": RECOMMENDED_MCP_DESCRIPTION,
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0 if db_ok else 1

    print(f"agy-bus · Host Command MCP doctor (v{__version__})")
    print("=" * 56)
    print(f"Platform       : {platform.system()} {platform.release()} (Python {platform.python_version()})")
    print(f"Bus directory  : {bus_dir} ({_format_bytes(bus_size_bytes)}, mode={dir_mode})")
    print(f"SQLite DB      : {db_path} ({'OK' if db_ok else 'MISSING'}, mode={db_mode})")
    print(f"Legacy tasks   : total={legacy['total']} pending={legacy['pending']}")
    print(f"agy-bus in PATH: {cli_in_path or 'NOT IN PATH (symlink ~/.local/bin/agy-bus)'}")
    if worker_alive:
        compat = "OK" if version_compatible else f"MISMATCH (bridge={__version__}, worker={worker_version})"
        print(f"Worker status  : RUNNING (pid={state.get('worker_pid')}, version={worker_version}, compat={compat}, hb={hb_age}s ago)")
    elif state is not None:
        print(f"Worker status  : STALE / OFFLINE (last heartbeat {hb_age}s ago)")
    else:
        print("Worker status  : NOT STARTED (run `agy-bus install-service` or `agy-bus worker`)")
    if state is not None:
        degraded_note = f" [DEGRADED: {state.get('env_degraded_reason')}]" if state.get("env_degraded") else ""
        print(f"Host env       : shell={state.get('shell')} source={state.get('env_source')}{degraded_note}")
    print("Tools (which)  : " + ", ".join(f"{k}={'OK' if v else 'missing'}" for k, v in tools.items()))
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
    print("-" * 56)
    print("Gemini Desktop Local MCP Command:")
    print(f"  {mcp_path}")
    _print_recommended_description()
    return 0 if db_ok else 1


def _cmd_status(limit: int, status: str | None, cwd: str | None) -> int:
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

    tasks = db.list_tasks(limit=limit, status=status or None, cwd=cwd or None, bus_dir=bus_dir)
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

    if task_id:
        if logs_dir.is_symlink():
            print(f"Refusing symlinked logs directory: {logs_dir}", file=sys.stderr)
            return 1
        if db.validate_task_id(task_id):
            target = db.derive_log_path(task_id, bus_dir)
        else:
            task = db.get_task(task_id, bus_dir=bus_dir)
            if task is None or not task.get("log_path"):
                print(f"Task not found: {task_id}", file=sys.stderr)
                return 1
            candidate = Path(task["log_path"])
            if candidate.parent != logs_dir:
                print(f"Log path rejected outside {logs_dir}", file=sys.stderr)
                return 1
            target = candidate
        if target.is_symlink():
            print(f"Refusing symlinked log file: {target}", file=sys.stderr)
            return 1
    else:
        if logs_dir.is_symlink():
            print(f"Refusing symlinked logs directory: {logs_dir}", file=sys.stderr)
            return 1
        candidates = [
            logs_dir / "worker.launchd.stderr.log",
            logs_dir / "mcp_server.log",
        ]
        existing = [p for p in candidates if p.is_file() and not p.is_symlink()]
        if not existing:
            print(f"No worker log files found in {logs_dir}", file=sys.stderr)
            return 1
        target = max(existing, key=lambda p: p.stat().st_mtime)

    if not target.is_file():
        print(f"Log file does not exist yet: {target}", file=sys.stderr)
        return 1

    print(f"==> {target} (last {safe_lines} lines) <==")
    with target.open("r", encoding="utf-8", errors="replace") as fh:
        tail = deque(fh, maxlen=safe_lines)
    sys.stdout.write("".join(tail))
    return 0


def _cmd_clean(days: int, keep_min: int, dry_run: bool) -> int:
    bus_dir = db.get_bus_dir()
    res = db.prune_tasks(keep_days=days, keep_min=keep_min, dry_run=dry_run, bus_dir=bus_dir)
    prefix = "[dry-run] Would prune" if dry_run else "Pruned"
    print(
        f"{prefix} {res['deleted_tasks']} task(s) and {res['deleted_logs']} log file(s) "
        f"({_format_bytes(res['freed_bytes'])}; retention={res['keep_days']}d, keep_min={res['keep_min']})."
    )
    return 0


def _cmd_install_service(target_dir: str | None = None, no_load: bool = False) -> int:
    project_dir = Path(os.path.expanduser(target_dir)).resolve() if target_dir else PROJECT_ROOT.resolve()
    if not PLIST_TEMPLATE_PATH.is_file():
        print(f"Plist template not found: {PLIST_TEMPLATE_PATH}", file=sys.stderr)
        return 1
    plist_path = get_plist_path()
    rendered, preserved = _render_plist(project_dir, existing_plist_path=plist_path)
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

    if (PROJECT_ROOT / ".git").is_dir() and git_bin:
        print(f"==> Updating repository in {PROJECT_ROOT}...")
        pull = subprocess.run([git_bin, "-C", str(PROJECT_ROOT), "pull", "--ff-only"], check=False)
        if pull.returncode != 0:
            print("git pull failed (local uncommitted changes or network issue).", file=sys.stderr)
            return pull.returncode
    else:
        print(f"==> Skipping git pull ({PROJECT_ROOT} is not a git clone).")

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

    p_status = sub.add_parser("status", help="Show Worker status and recent tasks.")
    p_status.add_argument("--limit", type=int, default=10, help="Max tasks to show (default: 10).")
    p_status.add_argument("--status", default="", help="Filter by status.")
    p_status.add_argument("--cwd", default="", help="Filter by working directory.")

    p_logs = sub.add_parser("logs", help="View recent Worker logs or a specific task log.")
    p_logs.add_argument("task_id", nargs="?", default=None, help="Optional task_id to inspect.")
    p_logs.add_argument("--lines", "-n", type=int, default=60, help="Number of tail lines (default: 60).")

    p_clean = sub.add_parser("clean", help="Prune old terminal tasks and log files.")
    p_clean.add_argument("--days", type=int, default=14, help="Remove terminal tasks older than N days (default: 14).")
    p_clean.add_argument("--keep-min", type=int, default=50, help="Always retain at least N newest tasks (default: 50).")
    p_clean.add_argument("--dry-run", action="store_true", help="Preview what would be removed without deleting.")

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
        sys.exit(_cmd_doctor(as_json=args.as_json))
    elif args.command == "status":
        sys.exit(_cmd_status(args.limit, args.status or None, args.cwd or None))
    elif args.command == "logs":
        sys.exit(_cmd_logs(args.task_id, args.lines))
    elif args.command == "clean":
        sys.exit(_cmd_clean(args.days, args.keep_min, args.dry_run))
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
