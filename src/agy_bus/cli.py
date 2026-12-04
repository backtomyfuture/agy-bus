"""Unified CLI entry point for agy-bus (`agy-bus doctor|status|logs|clean|restart|update|worker|mcp`)."""

from __future__ import annotations

import argparse
import json
import platform
import shutil
import subprocess
import sys
from collections import deque
from pathlib import Path

from agy_bus import db, mcp_server, worker

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PLIST_LABEL = "com.local.agy-bus.worker"
SYSTEMD_SERVICE_NAME = "agy-bus-worker.service"
WIN_TASK_NAME = "AgyBusWorker"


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


def _skill_source_path() -> Path:
    return PROJECT_ROOT / "skills" / "agy-bus-orchestrator" / "SKILL.md"


def _skill_dest_path() -> Path:
    return Path.home() / ".gemini" / "skills" / "agy-bus-orchestrator" / "SKILL.md"


def _sync_skill() -> tuple[bool, str]:
    src = _skill_source_path()
    dst = _skill_dest_path()
    if not src.is_file():
        return False, f"Source skill not found: {src}"
    try:
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        return True, str(dst)
    except OSError as exc:
        return False, str(exc)


def _cmd_doctor(as_json: bool = False) -> int:
    bus_dir = db.get_bus_dir()
    db_path = db.init_db(bus_dir)
    agy_bin = worker._default_agy_bin()
    caps = db.read_capabilities(bus_dir)
    worker_alive, hb_age = mcp_server._compute_worker_liveness(caps)

    exe_name = "agy-bus-mcp.exe" if sys.platform == "win32" else "agy-bus-mcp"
    venv_mcp = Path(sys.executable).parent / exe_name
    mcp_path = str(venv_mcp) if venv_mcp.exists() else (shutil.which(exe_name) or str(venv_mcp))
    cli_in_path = shutil.which("agy-bus")

    skill_dst = _skill_dest_path()
    skill_src = _skill_source_path()
    skill_synced = False
    if skill_dst.is_file():
        if skill_src.is_file() and skill_dst.read_text(encoding="utf-8", errors="ignore") == skill_src.read_text(encoding="utf-8", errors="ignore"):
            skill_status = f"SYNCED ({skill_dst})"
            skill_synced = True
        else:
            skill_status = f"INSTALLED / OUTDATED ({skill_dst})"
    else:
        skill_status = "NOT INSTALLED (run `agy-bus update` or reinstall)"

    bus_size_bytes = _dir_size_bytes(bus_dir)
    bus_size = _format_bytes(bus_size_bytes)

    agy_version = None
    agy_ok = False
    try:
        proc = subprocess.run([agy_bin, "--version"], capture_output=True, text=True, timeout=6, check=False)
        if proc.returncode == 0:
            agy_ok = True
            agy_version = (proc.stdout or proc.stderr or "").strip()
    except Exception:
        pass

    if as_json:
        payload = {
            "ok": bool(agy_ok and db_path.is_file()),
            "platform": platform.system(),
            "python_version": platform.python_version(),
            "bus_dir": str(bus_dir),
            "bus_size_bytes": bus_size_bytes,
            "db_path": str(db_path),
            "db_ok": db_path.is_file(),
            "agy_bin": agy_bin,
            "agy_ok": agy_ok,
            "agy_version": agy_version,
            "cli_in_path": cli_in_path,
            "mcp_command": mcp_path,
            "skill_path": str(skill_dst),
            "skill_synced": skill_synced,
            "worker_alive": worker_alive,
            "worker_pid": caps.get("worker_pid") if caps else None,
            "heartbeat_age_seconds": hb_age,
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0 if agy_ok else 1

    print("agy-bus doctor")
    print("=" * 56)
    print(f"Platform       : {platform.system()} {platform.release()} (Python {platform.python_version()})")
    print(f"Bus directory  : {bus_dir} ({bus_size})")
    print(f"SQLite DB      : {db_path} ({'OK' if db_path.is_file() else 'MISSING'})")
    print(f"agy CLI        : {agy_bin} ({agy_version if agy_ok else 'NOT FOUND / ERROR'})")
    print(f"agy-bus in PATH: {cli_in_path or 'NOT IN PATH (symlink ~/.local/bin/agy-bus)'}")
    print(f"Orchestrator   : {skill_status}")
    if worker_alive:
        print(f"Worker status  : RUNNING (pid={caps.get('worker_pid')}, heartbeat {hb_age}s ago)")
    elif caps is not None:
        print(f"Worker status  : STALE / OFFLINE (last heartbeat {hb_age}s ago)")
    else:
        print("Worker status  : NOT STARTED (run `agy-bus worker` or `agy-bus restart`)")
    print("-" * 56)
    print("Gemini Desktop Local MCP Command:")
    print(f"  {mcp_path}")
    return 0 if agy_ok else 1


def _cmd_status(limit: int, status: str | None) -> int:
    bus_dir = db.get_bus_dir()
    caps = db.read_capabilities(bus_dir)
    worker_alive, hb_age = mcp_server._compute_worker_liveness(caps)
    print(f"Worker: {'ONLINE' if worker_alive else 'OFFLINE'}" + (f" (heartbeat {hb_age}s ago)" if hb_age is not None else ""))

    tasks = db.list_tasks(limit=limit, status=status or None, bus_dir=bus_dir)
    if not tasks:
        print("No tasks found.")
        return 0

    print(f"\n{'TASK ID':<26} {'STATUS':<10} {'EXIT':<6} {'TIME':<8} {'MODE':<13} {'CWD'}")
    print("-" * 96)
    for t in tasks:
        exit_str = "-" if t["exit_code"] is None else str(t["exit_code"])
        elapsed = mcp_server._compute_elapsed_seconds(t)
        time_str = "-" if elapsed is None else f"{elapsed:.1f}s"
        print(f"{t['id']:<26} {t['status']:<10} {exit_str:<6} {time_str:<8} {t['mode']:<13} {t['cwd']}")
    return 0


def _cmd_logs(task_id: str | None, lines: int) -> int:
    bus_dir = db.get_bus_dir()
    safe_lines = max(1, min(int(lines), 1000))

    if task_id:
        task = db.get_task(task_id, bus_dir=bus_dir)
        if task is None:
            print(f"Task not found: {task_id}", file=sys.stderr)
            return 1
        target = Path(task["log_path"])
    else:
        logs_dir = db.get_logs_dir(bus_dir)
        candidates = [
            logs_dir / "worker.launchd.stderr.log",
            logs_dir / "worker.systemd.stderr.log",
            logs_dir / "worker.stderr.log",
            logs_dir / "mcp_server.log",
        ]
        existing = [p for p in candidates if p.is_file()]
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


def _cmd_restart() -> int:
    if sys.platform == "darwin":
        plist = Path.home() / "Library" / "LaunchAgents" / f"{PLIST_LABEL}.plist"
        if not plist.is_file():
            print(f"macOS LaunchAgent plist not found: {plist}", file=sys.stderr)
            print("Run install.sh first, or start foreground worker with `agy-bus worker`.", file=sys.stderr)
            return 1
        subprocess.run(["launchctl", "unload", "-w", str(plist)], check=False)
        proc = subprocess.run(["launchctl", "load", "-w", str(plist)], check=False)
        if proc.returncode == 0:
            print(f"Restarted macOS LaunchAgent: {PLIST_LABEL}")
            return 0
        print("Failed to reload macOS LaunchAgent.", file=sys.stderr)
        return proc.returncode

    if sys.platform.startswith("linux"):
        if not shutil.which("systemctl"):
            print("systemctl not found; restart `agy-bus-worker` manually.", file=sys.stderr)
            return 1
        proc = subprocess.run(["systemctl", "--user", "restart", SYSTEMD_SERVICE_NAME], check=False)
        if proc.returncode == 0:
            print(f"Restarted systemd user service: {SYSTEMD_SERVICE_NAME}")
            return 0
        print(f"Failed to restart {SYSTEMD_SERVICE_NAME}.", file=sys.stderr)
        return proc.returncode

    if sys.platform == "win32":
        ps_cmd = (
            f"Stop-ScheduledTask -TaskName '{WIN_TASK_NAME}' -ErrorAction SilentlyContinue; "
            f"Start-ScheduledTask -TaskName '{WIN_TASK_NAME}'"
        )
        proc = subprocess.run(["powershell.exe", "-NoProfile", "-Command", ps_cmd], check=False)
        if proc.returncode == 0:
            print(f"Restarted Windows Scheduled Task: {WIN_TASK_NAME}")
            return 0
        print(f"Failed to restart Scheduled Task {WIN_TASK_NAME}.", file=sys.stderr)
        return proc.returncode

    print(f"Unsupported platform for service restart: {sys.platform}", file=sys.stderr)
    return 1


def _cmd_update(no_restart: bool, no_skill: bool) -> int:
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

    if not no_skill:
        ok, detail = _sync_skill()
        if ok:
            print(f"==> Synced orchestrator skill to {detail}")
        else:
            print(f"Warning: skill sync skipped ({detail})", file=sys.stderr)

    if not no_restart:
        return _cmd_restart()
    return 0


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="agy-bus",
        description="Local async MCP task bus bridging Gemini Desktop and agy CLI.",
    )
    sub = parser.add_subparsers(dest="command")

    p_doctor = sub.add_parser("doctor", help="Check environment, agy CLI, SQLite DB, PATH, Skill, and Worker health.")
    p_doctor.add_argument("--json", action="store_true", dest="as_json", help="Emit machine-readable JSON for AI Agents and scripts.")

    p_status = sub.add_parser("status", help="Show Worker status and recent tasks.")
    p_status.add_argument("--limit", type=int, default=10, help="Max tasks to show (default: 10).")
    p_status.add_argument("--status", default="", help="Filter by status (pending/running/done/failed/cancelled).")

    p_logs = sub.add_parser("logs", help="View recent Worker logs or a specific task log.")
    p_logs.add_argument("task_id", nargs="?", default=None, help="Optional task_id to inspect.")
    p_logs.add_argument("--lines", "-n", type=int, default=60, help="Number of tail lines (default: 60).")

    p_clean = sub.add_parser("clean", help="Prune old finished tasks and log files.")
    p_clean.add_argument("--days", type=int, default=14, help="Remove terminal tasks older than N days (default: 14).")
    p_clean.add_argument("--keep-min", type=int, default=50, help="Always retain at least N newest tasks (default: 50).")
    p_clean.add_argument("--dry-run", action="store_true", help="Preview what would be removed without deleting.")

    sub.add_parser("restart", help="Restart the background agy-bus Worker service.")

    p_update = sub.add_parser("update", help="Pull latest agy-bus, sync dependencies, update Skill, and restart Worker.")
    p_update.add_argument("--no-restart", action="store_true", help="Skip restarting the background Worker.")
    p_update.add_argument("--no-skill", action="store_true", help="Skip syncing ~/.gemini/skills/agy-bus-orchestrator.")

    sub.add_parser("worker", help="Run the background Worker in the foreground.")
    sub.add_parser("mcp", help="Run the stdio MCP server.")

    args = parser.parse_args(argv)
    if args.command == "doctor":
        sys.exit(_cmd_doctor(as_json=args.as_json))
    elif args.command == "status":
        sys.exit(_cmd_status(args.limit, args.status or None))
    elif args.command == "logs":
        sys.exit(_cmd_logs(args.task_id, args.lines))
    elif args.command == "clean":
        sys.exit(_cmd_clean(args.days, args.keep_min, args.dry_run))
    elif args.command == "restart":
        sys.exit(_cmd_restart())
    elif args.command == "update":
        sys.exit(_cmd_update(args.no_restart, args.no_skill))
    elif args.command == "worker":
        worker.main()
    elif args.command == "mcp":
        mcp_server.main()
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
