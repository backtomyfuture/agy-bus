"""Stdio MCP bridge for agy-bus · Host Command MCP.

Pure SQLite + read-only log/state access; never spawns subprocesses.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone
from typing import Annotated, Any, Callable, Literal, TypeVar

from pydantic import Field

try:
    from mcp.server.mcpserver import MCPServer as FastMCP
except ImportError:
    from mcp.server.fastmcp import FastMCP  # type: ignore[no-redef]

from mcp.types import ToolAnnotations

from agy_bus import __version__, db, env, output

SERVER_INSTRUCTIONS = """\
Host macOS shell command runner (agy-bus v2.0).
- Use run_host_command for host tests, builds, linters, package managers, gh CLI, and host scripts.
- Keep native file tools for reading/editing files and official MCPs for what they cover.
- When output is truncated or fails, call read_task_output with next_read instead of re-running.
- After reconnects, call list_tasks(cwd=...) before re-running commands with side effects.
- Never blindly retry tasks in 'interrupted' state.
"""

WORKER_HEARTBEAT_STALE_SECONDS = 90.0
PROMPT_PREVIEW_CHARS = 120
DEFAULT_MCP_DB_BUSY_TIMEOUT_MS = 2000

_T = TypeVar("_T")


def _mcp_db_busy_timeout_ms(remaining_seconds: float | None = None) -> int:
    raw = os.environ.get("AGY_MCP_DB_BUSY_TIMEOUT_MS", str(DEFAULT_MCP_DB_BUSY_TIMEOUT_MS))
    try:
        base_ms = int(raw)
    except ValueError:
        base_ms = DEFAULT_MCP_DB_BUSY_TIMEOUT_MS
    base_ms = max(100, min(base_ms, 5000))
    if remaining_seconds is not None:
        return max(100, min(base_ms, int(max(0.1, remaining_seconds) * 1000)))
    return base_ms


def _is_db_busy_error(exc: sqlite3.OperationalError) -> bool:
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def _db_busy_response(action: str) -> dict[str, Any]:
    return {
        "error": "db_busy",
        "retryable": True,
        "message": (
            f"SQLite queue is temporarily busy during {action}. "
            "Call list_tasks(cwd=...) before retrying commands with side effects "
            "(or retry with the same request_id)."
        ),
    }


async def _run_db(
    fn: Callable[..., _T],
    *args: Any,
    busy_timeout_ms: int | None = None,
    **kwargs: Any,
) -> _T:
    """Run a blocking SQLite operation off the asyncio event loop with bounded busy_timeout."""
    ms = busy_timeout_ms if busy_timeout_ms is not None else _mcp_db_busy_timeout_ms()

    def _call() -> _T:
        with db.db_busy_timeout(ms):
            return fn(*args, **kwargs)

    return await asyncio.to_thread(_call)


def _max_wait_seconds() -> int:
    # Gemini Desktop v1.159 enforces a hard 20s Local MCP tool call timeout;
    # default cap 17s leaves safe headroom for enqueue/stdio overhead.
    raw = os.environ.get("AGY_MAX_WAIT_SECONDS", "17")
    try:
        val = int(raw)
    except ValueError:
        val = 17
    return max(15, min(val, 120))


def _default_wait_seconds() -> int:
    cap = _max_wait_seconds()
    raw = os.environ.get("AGY_DEFAULT_WAIT_SECONDS", "15")
    try:
        val = int(raw)
    except ValueError:
        val = 15
    return max(0, min(val, cap))


def _explicit_queue_ttl() -> int | None:
    """Return explicit bridge-side AGY_QUEUE_TTL override, or None to defer to Worker config."""
    raw = os.environ.get("AGY_QUEUE_TTL")
    if raw is None or not raw.strip():
        return None
    try:
        return max(1, int(raw.strip()))
    except ValueError:
        return None


def _configure_logging(*, attach_file: bool = False) -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stderr)]
    skip_warning: str | None = None
    if attach_file:
        try:
            logs_dir = db.get_logs_dir()
            if logs_dir.is_symlink():
                skip_warning = f"Refusing symlinked logs directory for MCP log: {logs_dir}"
            else:
                logs_dir.mkdir(parents=True, exist_ok=True)
                try:
                    os.chmod(logs_dir, 0o700)
                except OSError:
                    pass
                log_file = logs_dir / "mcp_server.log"
                if log_file.is_symlink():
                    skip_warning = f"Refusing symlinked MCP log file: {log_file}"
                else:
                    handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
                    try:
                        os.chmod(log_file, 0o600)
                    except OSError:
                        pass
        except OSError:
            pass
    logging.basicConfig(
        level=logging.INFO,
        handlers=handlers,
        format="%(asctime)s [agy-bus-mcp] %(levelname)s %(name)s: %(message)s",
        force=True,
    )
    if skip_warning:
        logging.getLogger("agy_bus.mcp_server").warning("%s", skip_warning)


logger = logging.getLogger("agy_bus.mcp_server")

mcp = FastMCP("agy-bus", instructions=SERVER_INSTRUCTIONS)


def _add_optional_fields(target: dict[str, Any], fields: dict[str, Any]) -> dict[str, Any]:
    """Add fields omitting None, False, and empty strings/containers (numeric 0 is kept)."""
    for key, value in fields.items():
        if value is None or value is False:
            continue
        if isinstance(value, (str, list, tuple, dict, set)) and not value:
            continue
        target[key] = value
    return target


def _parse_iso_utc(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def _compute_worker_liveness(state: dict[str, Any] | None) -> tuple[bool, float | None]:
    if not state or not state.get("heartbeat_at"):
        return False, None
    hb = _parse_iso_utc(state.get("heartbeat_at"))
    if hb is None:
        return False, None
    age = max(0.0, (datetime.now(timezone.utc) - hb).total_seconds())
    return age <= WORKER_HEARTBEAT_STALE_SECONDS, round(age, 1)


def _is_version_compatible(bridge_ver: str, worker_ver: Any) -> bool:
    if not isinstance(worker_ver, str) or not worker_ver.strip():
        return False
    try:
        return int(bridge_ver.split(".", 1)[0]) == int(worker_ver.strip().split(".", 1)[0])
    except ValueError:
        return False


def _compute_elapsed_seconds(task: dict[str, Any]) -> float | None:
    start_dt = _parse_iso_utc(task.get("started_at"))
    if start_dt is None:
        return None
    if task["status"] in db.TERMINAL_STATUSES:
        end_dt = _parse_iso_utc(task.get("updated_at")) or datetime.now(timezone.utc)
    else:
        end_dt = datetime.now(timezone.utc)
    return round(max(0.0, (end_dt - start_dt).total_seconds()), 1)


def _find_matching_quarantine(
    path: str,
    quarantined: list[dict[str, Any]],
) -> dict[str, Any] | None:
    if not path or not quarantined:
        return None
    canon = db.canonicalize_cwd(path)
    for item in quarantined:
        ws = item.get("workspace_key")
        if not isinstance(ws, str) or not ws:
            continue
        canon_ws = db.canonicalize_cwd(ws)
        try:
            if canon == canon_ws or os.path.commonpath([canon_ws, canon]) == canon_ws:
                return item
        except ValueError:
            continue
    return None


def _read_quarantined_workspaces() -> list[dict[str, Any]]:
    try:
        if db.get_db_path().is_file():
            with db.db_busy_timeout(_mcp_db_busy_timeout_ms(0.5)):
                return db.list_quarantined_workspaces()
    except Exception:
        pass
    state = db.read_host_state()
    if isinstance(state, dict) and isinstance(state.get("quarantined_workspaces"), list):
        return [q for q in state["quarantined_workspaces"] if isinstance(q, dict)]
    return []


def _build_hint(task: dict[str, Any], next_read: dict[str, Any] | None) -> str | None:
    status = task["status"]
    tid = task["id"]
    default_wait = _default_wait_seconds()
    if status == "pending":
        worker_alive, _ = _compute_worker_liveness(db.read_host_state())
        if not worker_alive:
            return "Worker appears offline or stale. Run `agy-bus doctor` or `agy-bus restart`."
        ws_candidate = task.get("workspace_key") or task.get("cwd") or ""
        q = _find_matching_quarantine(ws_candidate, _read_quarantined_workspaces())
        if q is not None:
            return (
                f"Workspace {q['workspace_key']} is quarantined because interrupted task "
                f"{q['task_id']} (pgid={q['pgid']}) may still be running. Wait for it to exit, "
                f"or run `agy-bus unlock {q['workspace_key']}` after verifying."
            )
        return f"Queued. Poll with get_task_status(task_id, wait_seconds={default_wait})."
    if status == "running":
        if task.get("cancel_requested"):
            return "Cancellation requested; Worker is terminating the process group."
        return f"Running. Call get_task_status(task_id, wait_seconds={default_wait}) or cancel_task(task_id)."
    if status == "interrupted":
        return "Outcome unknown after Worker restart; inspect logs or list_tasks before retrying."
    if status in ("failed", "timed_out", "cancelled"):
        if next_read:
            return (
                f"Call read_task_output(task_id='{tid}', "
                f"start_line={next_read['start_line']}, end_line={next_read['end_line']})."
            )
        return f"Call read_task_output(task_id='{tid}') to inspect output."
    if status == "done" and task.get("truncated"):
        if next_read:
            return (
                f"Output truncated. Call read_task_output(task_id='{tid}', "
                f"start_line={next_read['start_line']}, end_line={next_read['end_line']})."
            )
        return f"Output truncated. Call read_task_output(task_id='{tid}')."
    return None


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False),
)
async def run_host_command(
    command: Annotated[str, Field(description="Shell command run via /bin/bash -c.")],
    cwd: Annotated[str, Field(description="Absolute working directory.")],
    timeout_seconds: Annotated[int, Field(description="Timeout in seconds (1..3600).")] = 120,
    wait_seconds: Annotated[int, Field(description="Wait seconds (0..max_wait; -1 default).")] = -1,
    request_id: Annotated[str, Field(description="Optional idempotency key.")] = "",
) -> dict[str, Any]:
    """Run a shell command on the host Worker and wait briefly for its result."""
    call_started = time.monotonic()
    max_wait = _max_wait_seconds()
    raw_wait = _default_wait_seconds() if wait_seconds < 0 else wait_seconds
    safe_wait = max(0, min(int(raw_wait), max_wait))
    deadline = call_started + safe_wait

    try:
        task, deduplicated = await _run_db(
            db.enqueue_command,
            command=command,
            cwd=cwd,
            timeout_seconds=timeout_seconds,
            queue_ttl_seconds=_explicit_queue_ttl(),
            request_id=request_id or None,
            busy_timeout_ms=_mcp_db_busy_timeout_ms(safe_wait if safe_wait > 0 else None),
        )
    except db.RequestIdConflictError as exc:
        return {
            "error": "request_id_conflict",
            "existing_task_id": exc.existing_task_id,
            "message": str(exc),
        }
    except sqlite3.OperationalError as exc:
        if _is_db_busy_error(exc):
            return _db_busy_response("run_host_command")
        raise

    logger.info(
        "Command %s (cwd=%s, deduplicated=%s, wait=%ds)",
        task["task_id"],
        task["cwd"],
        deduplicated,
        safe_wait,
    )
    if deduplicated or safe_wait > 0:
        status_deadline = deadline if task["status"] in ("pending", "running") else time.monotonic()
        res = await _get_task_status_until(task["task_id"], deadline=status_deadline)
        if deduplicated:
            res["deduplicated"] = True
        return res
    response: dict[str, Any] = {
        "task_id": task["task_id"],
        "status": task["status"],
        "cwd": task["cwd"],
        "log_path": task["log_path"],
    }
    if task.get("workspace_key"):
        response["workspace_key"] = task["workspace_key"]
    return response


async def _get_task_status_until(task_id: str, *, deadline: float) -> dict[str, Any]:
    loop_started = time.monotonic()
    try:
        remaining = max(0.0, deadline - time.monotonic())
        task = await _run_db(
            db.get_task,
            task_id,
            busy_timeout_ms=_mcp_db_busy_timeout_ms(remaining if remaining > 0 else 0.5),
        )
        while task is not None and task["status"] in ("pending", "running"):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            elapsed = time.monotonic() - loop_started
            interval = 0.05 if elapsed < 1.0 else 0.1 if elapsed < 3.0 else 0.25
            await asyncio.sleep(min(interval, remaining))
            rem_after_sleep = max(0.0, deadline - time.monotonic())
            task = await _run_db(
                db.get_task,
                task_id,
                busy_timeout_ms=_mcp_db_busy_timeout_ms(rem_after_sleep if rem_after_sleep > 0 else 0.25),
            )
    except sqlite3.OperationalError as exc:
        if _is_db_busy_error(exc):
            return _db_busy_response("get_task_status")
        raise

    if task is None:
        return {
            "found": False,
            "task_id": task_id,
            "error": f"Task not found: {task_id}",
        }

    evidence = task.get("evidence") if isinstance(task.get("evidence"), dict) else None
    next_read = evidence.get("next_read") if evidence and isinstance(evidence.get("next_read"), dict) else None
    try:
        hint = await _run_db(_build_hint, task, next_read, busy_timeout_ms=_mcp_db_busy_timeout_ms(0.5))
    except sqlite3.OperationalError:
        hint = None

    response: dict[str, Any] = {
        "found": True,
        "task_id": task["id"],
        "status": task["status"],
        "cwd": task["cwd"],
        "created_at": task["created_at"],
        "updated_at": task["updated_at"],
    }
    _add_optional_fields(
        response,
        {
            "workspace_key": task.get("workspace_key"),
            "exit_code": task["exit_code"],
            "elapsed_seconds": _compute_elapsed_seconds(task),
            "output_lines": task.get("output_lines"),
            "log_bytes": task.get("log_bytes"),
            "log_capped": task.get("log_capped", False),
            "readable_lines": task.get("readable_lines") if task.get("log_capped") else None,
            "truncated": task.get("truncated", False),
            "cancel_requested": task.get("cancel_requested", False),
            "summary": task.get("summary"),
            "next_read": next_read,
            "log_path": task.get("log_path"),
            "started_at": task.get("started_at"),
            "hint": hint,
        },
    )
    return response


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
async def get_task_status(
    task_id: Annotated[str, Field(description="Task ID.")],
    wait_seconds: Annotated[int, Field(description="Wait seconds (0..max_wait).")] = 0,
) -> dict[str, Any]:
    """Check task status, exit code, bounded summary, and next_read range."""
    call_started = time.monotonic()
    safe_wait = max(0, min(int(wait_seconds), _max_wait_seconds()))
    return await _get_task_status_until(task_id, deadline=call_started + safe_wait)


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
async def read_task_output(
    task_id: Annotated[str, Field(description="Task ID.")],
    start_line: Annotated[int, Field(description="1-based start line (0 auto).")] = 0,
    end_line: Annotated[int, Field(description="1-based end line (0 EOF).")] = 0,
    search: Annotated[str, Field(description="Literal search text.")] = "",
    context_lines: Annotated[int, Field(description="Context lines (0..10).")] = 3,
    max_chars: Annotated[int, Field(description="Max chars (256..8000).")] = 4000,
    cursor: Annotated[str, Field(description="Next-page cursor.")] = "",
) -> dict[str, Any]:
    """Read bounded slices or literal search matches from a task log."""
    try:
        return await _run_db(
            output.read_output,
            task_id,
            start_line,
            end_line,
            search,
            context_lines,
            max_chars,
            cursor,
        )
    except sqlite3.OperationalError as exc:
        if _is_db_busy_error(exc):
            return _db_busy_response("read_task_output")
        raise


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def cancel_task(
    task_id: Annotated[str, Field(description="Task ID to cancel.")],
) -> dict[str, Any]:
    """Cancel a pending task or terminate a running task's process group."""
    try:
        with db.db_busy_timeout(_mcp_db_busy_timeout_ms()):
            result = db.cancel_task(task_id)
    except sqlite3.OperationalError as exc:
        if _is_db_busy_error(exc):
            return _db_busy_response("cancel_task")
        raise
    logger.info("Cancel request for %s -> %s", task_id, result["status"])
    return result


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def list_tasks(
    limit: Annotated[int, Field(description="Max tasks (1..200).")] = 10,
    status: Annotated[
        Literal["", "pending", "running", "done", "failed", "cancelled", "timed_out", "interrupted"],
        Field(description="Status filter."),
    ] = "",
    cwd: Annotated[str, Field(description="Directory filter.")] = "",
) -> list[dict[str, Any]]:
    """List recent tasks with optional status and cwd filters."""
    with db.db_busy_timeout(_mcp_db_busy_timeout_ms()):
        tasks = db.list_tasks(limit=limit, status=status or None, cwd=cwd or None)
    overview: list[dict[str, Any]] = []
    for t in tasks:
        raw_prompt = " ".join((t.get("prompt") or "").split())
        preview = (
            raw_prompt
            if len(raw_prompt) <= PROMPT_PREVIEW_CHARS
            else raw_prompt[: PROMPT_PREVIEW_CHARS - 1] + "…"
        )
        item: dict[str, Any] = {
            "task_id": t["id"],
            "status": t["status"],
            "cwd": t["cwd"],
            "command_preview": preview,
            "created_at": t["created_at"],
            "updated_at": t["updated_at"],
        }
        _add_optional_fields(
            item,
            {
                "kind": t.get("kind") if t.get("kind") not in (None, "shell") else None,
                "exit_code": t.get("exit_code"),
                "elapsed_seconds": _compute_elapsed_seconds(t),
                "output_lines": t.get("output_lines"),
                "truncated": t.get("truncated", False),
                "workspace_key": t.get("workspace_key"),
            },
        )
        overview.append(item)
    return overview


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def get_host_info(
    cwd: Annotated[str, Field(description="Optional cwd to check.")] = "",
    include_path: Annotated[bool, Field(description="Include Worker PATH.")] = False,
) -> dict[str, Any]:
    """Inspect Worker health, env source, version compatibility, and tool paths."""
    state = db.read_host_state()
    worker_alive, hb_age = _compute_worker_liveness(state)
    host_path = state.get("path") if isinstance(state, dict) and isinstance(state.get("path"), str) else None
    worker_version = state.get("worker_version") if isinstance(state, dict) else None
    raw_roots = state.get("allowed_roots") if isinstance(state, dict) else None
    allowed_roots_invalid = raw_roots is not None and not isinstance(raw_roots, list)
    allowed_roots = (
        [r for r in raw_roots if isinstance(r, str) and r.strip()]
        if isinstance(raw_roots, list)
        else []
    )

    quarantined = _read_quarantined_workspaces()
    info: dict[str, Any] = {
        "worker_alive": worker_alive,
        "bridge_version": __version__,
        "version_compatible": _is_version_compatible(__version__, worker_version),
        "bus_dir": str(db.get_bus_dir()),
        "tools": env.resolve_tools(env_path=host_path),
    }
    _add_optional_fields(
        info,
        {
            "worker_version": worker_version,
            "worker_pid": state.get("worker_pid") if state else None,
            "heartbeat_age_seconds": hb_age,
            "shell": state.get("shell") if state else None,
            "env_source": state.get("env_source") if state else None,
            "env_degraded": state.get("env_degraded") if state else None,
            "env_degraded_reason": state.get("env_degraded_reason") if state else None,
            "env_refreshed_at": state.get("env_refreshed_at") if state else None,
            "active_tasks": state.get("active_tasks") if state else None,
            "quarantined_workspaces": quarantined or None,
            "allowed_roots": allowed_roots or None,
            "allowed_roots_invalid": allowed_roots_invalid or None,
        },
    )
    if cwd and cwd.strip():
        info["cwd"] = db.canonicalize_cwd(cwd)
        if not allowed_roots_invalid:
            info["cwd_allowed"] = env.is_cwd_allowed(cwd, allowed_roots)
        if _find_matching_quarantine(cwd, quarantined) is not None:
            info["cwd_quarantined"] = True
    if include_path and host_path:
        info["path"] = host_path
    return info


def main() -> None:
    """Entry point for stdio MCP server."""
    _configure_logging(attach_file=True)
    logger.info("Starting agy-bus-mcp v%s (pid=%s, bus_dir=%s)", __version__, os.getpid(), db.get_bus_dir())
    try:
        db.init_db()
        logger.info("SQLite initialized; entering stdio loop")
        mcp.run(transport="stdio")
    except Exception:
        logger.exception("Fatal error in agy-bus-mcp")
        raise
    finally:
        logger.info("agy-bus-mcp exiting")


if __name__ == "__main__":
    main()
