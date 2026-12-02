"""Unified CLI entry point for agy-bus (`agy-bus doctor|status|worker|mcp`)."""

from __future__ import annotations

import argparse
import platform
import shutil
import subprocess
import sys
from pathlib import Path

from agy_bus import db, mcp_server, worker


def _cmd_doctor() -> int:
    bus_dir = db.get_bus_dir()
    db_path = db.init_db(bus_dir)
    agy_bin = worker._default_agy_bin()
    caps = db.read_capabilities(bus_dir)
    worker_alive, hb_age = mcp_server._compute_worker_liveness(caps)

    exe_name = "agy-bus-mcp.exe" if sys.platform == "win32" else "agy-bus-mcp"
    venv_mcp = Path(sys.executable).parent / exe_name
    mcp_path = str(venv_mcp) if venv_mcp.exists() else (shutil.which(exe_name) or str(venv_mcp))

    agy_version = None
    agy_ok = False
    try:
        proc = subprocess.run([agy_bin, "--version"], capture_output=True, text=True, timeout=6, check=False)
        if proc.returncode == 0:
            agy_ok = True
            agy_version = (proc.stdout or proc.stderr or "").strip()
    except Exception:
        pass

    print("agy-bus doctor")
    print("=" * 48)
    print(f"Platform       : {platform.system()} {platform.release()} (Python {platform.python_version()})")
    print(f"Bus directory  : {bus_dir}")
    print(f"SQLite DB      : {db_path} ({'OK' if db_path.is_file() else 'MISSING'})")
    print(f"agy CLI        : {agy_bin} ({agy_version if agy_ok else 'NOT FOUND / ERROR'})")
    if worker_alive:
        print(f"Worker status  : RUNNING (pid={caps.get('worker_pid')}, heartbeat {hb_age}s ago)")
    elif caps is not None:
        print(f"Worker status  : STALE / OFFLINE (last heartbeat {hb_age}s ago)")
    else:
        print("Worker status  : NOT STARTED (run `agy-bus worker` or install background service)")
    print("-" * 48)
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

    print(f"\n{'TASK ID':<26} {'STATUS':<10} {'EXIT':<6} {'MODE':<13} {'CWD'}")
    print("-" * 88)
    for t in tasks:
        exit_str = "-" if t["exit_code"] is None else str(t["exit_code"])
        print(f"{t['id']:<26} {t['status']:<10} {exit_str:<6} {t['mode']:<13} {t['cwd']}")
    return 0


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="agy-bus",
        description="Local async MCP task bus bridging Gemini Desktop and agy CLI.",
    )
    sub = parser.add_subparsers(dest="command")

    sub.add_parser("doctor", help="Check environment, agy CLI, SQLite DB, and Worker health.")
    p_status = sub.add_parser("status", help="Show Worker status and recent tasks.")
    p_status.add_argument("--limit", type=int, default=10, help="Max tasks to show (default: 10).")
    p_status.add_argument("--status", default="", help="Filter by status (pending/running/done/failed/cancelled).")
    sub.add_parser("worker", help="Run the background Worker in the foreground.")
    sub.add_parser("mcp", help="Run the stdio MCP server.")

    args = parser.parse_args(argv)
    if args.command == "doctor":
        sys.exit(_cmd_doctor())
    elif args.command == "status":
        sys.exit(_cmd_status(args.limit, args.status or None))
    elif args.command == "worker":
        worker.main()
    elif args.command == "mcp":
        mcp_server.main()
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
