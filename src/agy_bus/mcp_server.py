"""Stdio MCP bridge for agy-bus · Host Command MCP.

Pure SQLite + read-only log/state access; never spawns subprocesses.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sqlite3
import stat
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Annotated, Any, Callable, Literal, TypeVar

from pydantic import Field

from mcp.server.fastmcp import FastMCP
from mcp.types import CallToolResult, TextContent, ToolAnnotations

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


class _SafePrivateFileHandler(logging.FileHandler):
    """Append-only file handler refusing symlinked dirs/files and non-regular files."""

    def __init__(self, logs_dir: Path, filename: str = "mcp_server.log") -> None:
        self._logs_dir = logs_dir
        target = logs_dir / filename
        super().__init__(str(target), mode="a", encoding="utf-8", delay=False)

    def _open(self) -> Any:
        if self._logs_dir.is_symlink():
            raise OSError(f"Refusing symlinked logs directory: {self._logs_dir}")
        self._logs_dir.mkdir(parents=True, exist_ok=True)
        if self._logs_dir.is_symlink():
            raise OSError(f"Refusing symlinked logs directory: {self._logs_dir}")
        try:
            os.chmod(self._logs_dir, 0o700)
        except OSError:
            pass
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK
        fd = os.open(self.baseFilename, flags, 0o600)
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise OSError(f"Refusing non-regular MCP log file: {self.baseFilename}")
            os.fchmod(fd, 0o600)
        except Exception:
            try:
                os.close(fd)
            except OSError:
                pass
            raise
        return os.fdopen(fd, "a", encoding=self.encoding or "utf-8")


def _configure_logging(*, attach_file: bool = False) -> None:
    stderr_handler = logging.StreamHandler(sys.stderr)
    stderr_handler.setLevel(logging.WARNING)
    handlers: list[logging.Handler] = [stderr_handler]
    skip_warning: str | None = None
    if attach_file:
        try:
            logs_dir = db.get_logs_dir()
            file_handler = _SafePrivateFileHandler(logs_dir, "mcp_server.log")
            file_handler.setLevel(logging.INFO)
            handlers.append(file_handler)
        except OSError as exc:
            skip_warning = f"Skipping MCP log file: {exc}"
    logging.basicConfig(
        level=logging.INFO,
        handlers=handlers,
        format="%(asctime)s [agy-bus-mcp] %(levelname)s %(name)s: %(message)s",
        force=True,
    )
    logging.getLogger("mcp.server.lowlevel.server").setLevel(logging.WARNING)
    logging.getLogger("mcp.server.fastmcp").setLevel(logging.WARNING)
    if skip_warning:
        logging.getLogger("agy_bus.mcp_server").warning("%s", skip_warning)


def _create_mcp_server() -> FastMCP:
    server = FastMCP("agy-bus", instructions=SERVER_INSTRUCTIONS)
    server._mcp_server.version = __version__
    return server


def _dumps(obj: Any) -> str:
    """Serialize JSON guaranteed to be valid UTF-8 (escapes lone UTF-16 surrogates)."""
    text = json.dumps(obj, ensure_ascii=False)
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        text = json.dumps(obj, ensure_ascii=True)
    return text


def _json_result(payload: dict[str, Any], *, is_error: bool = False) -> CallToolResult:
    return CallToolResult(
        content=[TextContent(type="text", text=_dumps(payload))],
        isError=is_error,
    )


def _json_list_result(items: list[dict[str, Any]]) -> CallToolResult:
    return CallToolResult(
        content=[TextContent(type="text", text=_dumps(item)) for item in items],
        isError=False,
    )


logger = logging.getLogger("agy_bus.mcp_server")

mcp = _create_mcp_server()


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
    delta = (datetime.now(timezone.utc) - hb).total_seconds()
    if delta < -60.0:
        return False, None
    age = max(0.0, delta)
    return age <= WORKER_HEARTBEAT_STALE_SECONDS, round(age, 1)


def _has_control_chars(value: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in value)


def _parse_state_allowed_roots(raw_roots: Any) -> tuple[list[str], bool]:
    """Validate allowed_roots strictly; any malformed entry invalidates the entire list."""
    if not isinstance(raw_roots, list):
        return [], True
    roots: list[str] = []
    for item in raw_roots:
        if not isinstance(item, str) or _has_control_chars(item):
            return [], True
        try:
            item.encode("utf-8")
        except UnicodeEncodeError:
            return [], True
        stripped = item.strip()
        if not stripped:
            return [], True
        expanded = os.path.expanduser(stripped)
        if not os.path.isabs(expanded):
            return [], True
        roots.append(stripped)
    return roots, False


def _accepted_unknown_response(task_id: str, poll_error: str, *, deduplicated: bool) -> dict[str, Any]:
    """Build a non-error post-enqueue response when subsequent status polling fails."""
    unknown_res: dict[str, Any] = {
        "accepted": True,
        "task_id": task_id,
        "status": "unknown",
        "poll_error": poll_error,
        "hint": "Command was enqueued. Poll get_task_status with this task_id. Do NOT re-run.",
    }
    if deduplicated:
        unknown_res["deduplicated"] = True
    return unknown_res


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
        try:
            canon_ws = db.canonicalize_cwd(ws)
            if canon == canon_ws or os.path.commonpath([canon_ws, canon]) == canon_ws:
                return item
        except (ValueError, OSError, UnicodeError):
            continue
    return None


def _read_quarantined_workspaces(state: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    try:
        if db.get_db_path().is_file():
            with db.db_busy_timeout(_mcp_db_busy_timeout_ms(0.5)):
                return db.list_quarantined_workspaces()
    except Exception:
        pass
    cached = db.read_host_state() if state is None else state
    if isinstance(cached, dict) and isinstance(cached.get("quarantined_workspaces"), list):
        return [q for q in cached["quarantined_workspaces"] if isinstance(q, dict)]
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


async def _run_host_command_impl(
    command: str,
    cwd: str,
    timeout_seconds: int = 120,
    wait_seconds: int = -1,
    request_id: str = "",
) -> tuple[dict[str, Any], bool]:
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
        return (
            {
                "error": "request_id_conflict",
                "existing_task_id": exc.existing_task_id,
                "message": str(exc),
            },
            True,
        )
    except ValueError as exc:
        return (
            {
                "error": "invalid_parameters",
                "message": str(exc),
            },
            True,
        )
    except sqlite3.OperationalError as exc:
        if _is_db_busy_error(exc):
            return _db_busy_response("run_host_command"), True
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
        try:
            res, status_is_error = await _get_task_status_until(task["task_id"], deadline=status_deadline)
        except Exception as exc:
            logger.exception(
                "Post-enqueue status poll failed for %s (deduplicated=%s)",
                task["task_id"],
                deduplicated,
            )
            poll_error = (
                "db_busy"
                if (isinstance(exc, sqlite3.OperationalError) and _is_db_busy_error(exc))
                else type(exc).__name__
            )
            return _accepted_unknown_response(task["task_id"], poll_error, deduplicated=deduplicated), False
        if status_is_error and res.get("error") == "db_busy":
            # Command is already committed in SQLite; keep task_id and never return
            # isError=True or top-level retryable=True that could trigger re-execution.
            logger.warning(
                "Post-enqueue status poll hit db_busy for %s (deduplicated=%s)",
                task["task_id"],
                deduplicated,
            )
            return _accepted_unknown_response(task["task_id"], "db_busy", deduplicated=deduplicated), False
        if deduplicated:
            res["deduplicated"] = True
        return res, status_is_error
    response: dict[str, Any] = {
        "task_id": task["task_id"],
        "status": task["status"],
        "cwd": task["cwd"],
        "log_path": task["log_path"],
    }
    if task.get("workspace_key"):
        response["workspace_key"] = task["workspace_key"]
    return response, False


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=True),
)
async def run_host_command(
    command: Annotated[str, Field(description="Shell command run via /bin/bash -c.")],
    cwd: Annotated[str, Field(description="Absolute working directory.")],
    timeout_seconds: Annotated[int, Field(description="Timeout in seconds (0 inherits Worker default; 1..3600 explicit).")] = 120,
    wait_seconds: Annotated[int, Field(description="Wait seconds (0..max_wait; -1 default).")] = -1,
    request_id: Annotated[str, Field(description="Optional idempotency key.")] = "",
) -> CallToolResult:
    """Run a shell command on the host Worker and wait briefly for its result."""
    payload, is_error = await _run_host_command_impl(
        command=command,
        cwd=cwd,
        timeout_seconds=timeout_seconds,
        wait_seconds=wait_seconds,
        request_id=request_id,
    )
    return _json_result(payload, is_error=is_error)


async def _get_task_status_until(task_id: str, *, deadline: float) -> tuple[dict[str, Any], bool]:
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
            return _db_busy_response("get_task_status"), True
        raise

    if task is None:
        return (
            {
                "found": False,
                "task_id": task_id,
                "error": "task_not_found",
                "message": f"Task not found: {task_id}",
            },
            True,
        )

    evidence = task.get("evidence") if isinstance(task.get("evidence"), dict) else None
    next_read = evidence.get("next_read") if evidence and isinstance(evidence.get("next_read"), dict) else None
    try:
        hint = await _run_db(_build_hint, task, next_read, busy_timeout_ms=_mcp_db_busy_timeout_ms(0.5))
    except Exception as exc:
        logger.warning("Failed building hint for task %s: %s", task["id"], exc)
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
    return response, False


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
async def get_task_status(
    task_id: Annotated[str, Field(description="Task ID.")],
    wait_seconds: Annotated[int, Field(description="Wait seconds (0..max_wait).")] = 0,
) -> CallToolResult:
    """Check task status, exit code, bounded summary, and next_read range."""
    call_started = time.monotonic()
    safe_wait = max(0, min(int(wait_seconds), _max_wait_seconds()))
    payload, is_error = await _get_task_status_until(task_id, deadline=call_started + safe_wait)
    return _json_result(payload, is_error=is_error)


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
) -> CallToolResult:
    """Read bounded slices or literal search matches from a task log."""
    try:
        result = await _run_db(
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
            return _json_result(_db_busy_response("read_task_output"), is_error=True)
        raise
    return _json_result(result, is_error=bool(isinstance(result, dict) and result.get("error")))


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=False),
)
async def cancel_task(
    task_id: Annotated[str, Field(description="Task ID to cancel.")],
) -> CallToolResult:
    """Cancel a pending task or terminate a running task's process group."""
    try:
        result = await _run_db(db.cancel_task, task_id)
    except sqlite3.OperationalError as exc:
        if _is_db_busy_error(exc):
            return _json_result(_db_busy_response("cancel_task"), is_error=True)
        raise
    logger.info("Cancel request for %s -> %s", task_id, result["status"])
    if result.get("status") is None:
        return _json_result({**result, "error": "task_not_found"}, is_error=True)
    return _json_result(result, is_error=False)


def _validate_filter_path(value: str, field_name: str) -> None:
    if not value:
        return
    if _has_control_chars(value):
        raise ValueError(f"{field_name} must not contain control characters")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(f"{field_name} must be valid UTF-8 (no lone surrogates)") from exc


def _list_tasks_sync(limit: int, status: str, cwd: str, workspace: str = "") -> list[dict[str, Any]]:
    _validate_filter_path(cwd, "cwd")
    _validate_filter_path(workspace, "workspace")
    tasks = db.list_tasks(
        limit=limit,
        status=status or None,
        cwd=cwd or None,
        workspace=workspace or None,
    )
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
async def list_tasks(
    limit: Annotated[int, Field(description="Max tasks (1..200).")] = 10,
    status: Annotated[
        Literal["", "pending", "running", "done", "failed", "cancelled", "timed_out", "interrupted"],
        Field(description="Status filter."),
    ] = "",
    cwd: Annotated[str, Field(description="Directory filter.")] = "",
    workspace: Annotated[str, Field(description="Workspace root filter.")] = "",
) -> CallToolResult:
    """List recent tasks with optional status, cwd, and workspace filters."""
    try:
        overview = await _run_db(_list_tasks_sync, limit, status, cwd, workspace)
    except ValueError as exc:
        return _json_result({"error": "invalid_parameters", "message": str(exc)}, is_error=True)
    except sqlite3.OperationalError as exc:
        if _is_db_busy_error(exc):
            return _json_result(_db_busy_response("list_tasks"), is_error=True)
        raise
    return _json_list_result(overview)


def _get_host_info_sync(cwd: str, include_path: bool) -> tuple[dict[str, Any], bool]:
    has_cwd = False
    if cwd:
        if _has_control_chars(cwd):
            return (
                {
                    "error": "invalid_parameters",
                    "message": "cwd must not contain control characters",
                },
                True,
            )
        try:
            cwd.encode("utf-8")
        except UnicodeEncodeError:
            return (
                {
                    "error": "invalid_parameters",
                    "message": "cwd must be valid UTF-8 (no lone surrogates)",
                },
                True,
            )
        if cwd.strip():
            expanded_cwd = os.path.expanduser(cwd.strip())
            if not os.path.isabs(expanded_cwd):
                return (
                    {
                        "error": "invalid_parameters",
                        "message": f"cwd must be an absolute path, got: {cwd!r}",
                    },
                    True,
                )
            has_cwd = True

    state = db.read_host_state()
    state_valid = isinstance(state, dict)
    worker_alive, hb_age = _compute_worker_liveness(state if state_valid else None)
    host_path = state.get("path") if state_valid and isinstance(state.get("path"), str) else None
    worker_version = state.get("worker_version") if state_valid else None
    has_allowed_roots_key = state_valid and "allowed_roots" in state
    if has_allowed_roots_key:
        allowed_roots, allowed_roots_invalid = _parse_state_allowed_roots(state.get("allowed_roots"))
    else:
        allowed_roots, allowed_roots_invalid = [], False
    allowed_roots_known = worker_alive and has_allowed_roots_key and not allowed_roots_invalid

    if worker_alive and host_path and host_path.strip():
        tools: dict[str, str | None] = env.resolve_tools(env_path=host_path)
        tools_unknown = False
    else:
        tools = {}
        tools_unknown = True

    quarantined = _read_quarantined_workspaces(state if state_valid else None)
    info: dict[str, Any] = {
        "worker_alive": worker_alive,
        "bridge_version": __version__,
        "version_compatible": _is_version_compatible(__version__, worker_version),
        "bus_dir": str(db.get_bus_dir()),
        "max_wait_seconds": _max_wait_seconds(),
        "default_wait_seconds": _default_wait_seconds(),
        "tools": tools,
    }
    if tools_unknown:
        info["tools_unknown"] = True
    raw_allow = state.get("allow_host_commands") if (worker_alive and state_valid) else None
    if isinstance(raw_allow, bool):
        info["allow_host_commands"] = raw_allow

    is_degraded = bool(state.get("degraded")) if (worker_alive and state_valid) else False
    raw_pending = state.get("pending_completions") if (worker_alive and state_valid) else None
    pending_completions = (
        raw_pending
        if isinstance(raw_pending, int) and not isinstance(raw_pending, bool) and raw_pending > 0
        else None
    )
    _add_optional_fields(
        info,
        {
            "worker_version": worker_version,
            "worker_pid": state.get("worker_pid") if state_valid else None,
            "heartbeat_age_seconds": hb_age,
            "shell": state.get("shell") if state_valid else None,
            "env_source": state.get("env_source") if state_valid else None,
            "env_degraded": state.get("env_degraded") if state_valid else None,
            "env_degraded_reason": state.get("env_degraded_reason") if state_valid else None,
            "env_refreshed_at": state.get("env_refreshed_at") if state_valid else None,
            "active_tasks": state.get("active_tasks") if state_valid else None,
            "default_task_timeout": state.get("default_task_timeout") if (worker_alive and state_valid) else None,
            "queue_ttl": state.get("queue_ttl") if (worker_alive and state_valid) else None,
            "degraded": is_degraded,
            "pending_completions": pending_completions,
            "last_persistence_error": state.get("last_persistence_error") if is_degraded else None,
            "quarantined_workspaces": quarantined or None,
            "allowed_roots": allowed_roots if (worker_alive and not allowed_roots_invalid and allowed_roots) else None,
            "allowed_roots_invalid": allowed_roots_invalid or None,
        },
    )
    if has_cwd:
        info["cwd"] = db.canonicalize_cwd(cwd)
        if allowed_roots_known:
            info["cwd_allowed"] = env.is_cwd_allowed(cwd, allowed_roots)
        else:
            info["cwd_allowed_unknown"] = True
        if _find_matching_quarantine(cwd, quarantined) is not None:
            info["cwd_quarantined"] = True
    if include_path and host_path:
        info["path"] = host_path
    return info, False


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
async def get_host_info(
    cwd: Annotated[str, Field(description="Optional cwd to check.")] = "",
    include_path: Annotated[bool, Field(description="Include Worker PATH.")] = False,
) -> CallToolResult:
    """Inspect Worker health, env source, version compatibility, and tool paths."""
    info, is_error = await asyncio.to_thread(_get_host_info_sync, cwd, include_path)
    return _json_result(info, is_error=is_error)


def main() -> None:
    """Entry point for stdio MCP server."""
    _configure_logging(attach_file=True)
    logger.info("Starting agy-bus-mcp v%s (pid=%s, bus_dir=%s)", __version__, os.getpid(), db.get_bus_dir())
    try:
        with db.db_busy_timeout(_mcp_db_busy_timeout_ms()):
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
