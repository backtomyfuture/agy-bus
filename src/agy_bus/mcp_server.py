"""Stdio FastMCP server for agy-bus.

Runs inside the Gemini Desktop Local MCP sandbox. Only reads/writes SQLite and
reads log/capabilities files; never spawns `agy` directly.
"""

from __future__ import annotations

import json
import logging
import sys
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import Field

try:
    # mcp 2.x renamed FastMCP -> MCPServer
    from mcp.server.mcpserver import MCPServer as FastMCP
except ImportError:
    from mcp.server.fastmcp import FastMCP  # type: ignore[no-redef]

from mcp.types import ToolAnnotations

from agy_bus import db

SERVER_INSTRUCTIONS = """\
agy-bus bridges this client with the local `agy` CLI through an asynchronous SQLite task queue.
Operating rules:
1. Call `get_agy_capabilities` first if you need to check Worker liveness, available `model` names, or `agent` names.
2. Enqueue self-contained prompts (goal, scope, constraints, verification command) via `enqueue_task`.
   - Tasks in different `cwd`s run in parallel; tasks in the same `cwd` serialize automatically.
   - For risky refactors, start with `mode="plan"`, then resume the returned `conversation_id` with `mode="accept-edits"` or `"auto"`.
   - Use `json_schema` when you need machine-parseable structured JSON output.
3. For short tasks, call `get_task_status(task_id, wait_seconds=15)` to avoid tight polling loops.
4. Follow reference-over-full-text: keep `include_log_tail=False` unless `status == "failed"` or debugging is needed.
"""


def _configure_logging() -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stderr)]
    try:
        logs_dir = db.get_logs_dir()
        logs_dir.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(logs_dir / "mcp_server.log", encoding="utf-8"))
    except OSError:
        pass
    logging.basicConfig(
        level=logging.INFO,
        handlers=handlers,
        format="%(asctime)s [agy-bus-mcp] %(levelname)s %(name)s: %(message)s",
        force=True,
    )


_configure_logging()
logger = logging.getLogger("agy_bus.mcp_server")

mcp = FastMCP("agy-bus", instructions=SERVER_INSTRUCTIONS)

PROMPT_PREVIEW_CHARS = 120
WORKER_HEARTBEAT_STALE_SECONDS = 90.0


def _read_log_tail(log_path: str, tail_lines: int) -> str:
    """Read the last N lines of a task log file safely."""
    safe_lines = max(1, min(int(tail_lines), 500))
    path = Path(log_path)
    if not path.exists():
        return "(log file not created yet)"
    try:
        with path.open("r", encoding="utf-8", errors="replace") as fh:
            tail = deque(fh, maxlen=safe_lines)
        return "".join(tail)
    except OSError as exc:
        return f"(failed to read log file: {exc})"


def _compute_worker_liveness(caps: dict[str, Any] | None) -> tuple[bool, float | None]:
    """Return (worker_alive, heartbeat_age_seconds) from cached capabilities."""
    if not caps or not caps.get("heartbeat_at"):
        return False, None
    try:
        hb = datetime.fromisoformat(str(caps["heartbeat_at"]))
        if hb.tzinfo is None:
            hb = hb.replace(tzinfo=timezone.utc)
        age = max(0.0, (datetime.now(timezone.utc) - hb).total_seconds())
        return age <= WORKER_HEARTBEAT_STALE_SECONDS, round(age, 1)
    except ValueError:
        return False, None


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False),
)
def enqueue_task(
    prompt: Annotated[str, Field(description="Complete task instruction for agy (include goal, constraints, and verification criteria).")],
    cwd: Annotated[str, Field(description="Absolute path to the target working directory (same cwd serializes, different cwds run concurrently).")],
    mode: Annotated[
        Literal["accept-edits", "auto", "plan"],
        Field(description="agy execution mode: 'accept-edits' (default), 'auto' (sandboxed autonomous), or 'plan' (read-only planning)."),
    ] = "accept-edits",
    use_sandbox: Annotated[bool, Field(description="Enable agy --sandbox terminal isolation (default True).")] = True,
    conversation_id: Annotated[str, Field(description="Optional existing conversation ID to resume via --conversation.")] = "",
    continue_latest: Annotated[bool, Field(description="Continue the most recent conversation in cwd via --continue (mutually exclusive with conversation_id).")] = False,
    model: Annotated[str, Field(description="Optional model name for --model (call get_agy_capabilities to list available models).")] = "",
    effort: Annotated[
        Literal["", "low", "medium", "high", "xhigh", "max"],
        Field(description="Optional reasoning effort tier for --effort (low/medium/high/xhigh/max)."),
    ] = "",
    agent: Annotated[str, Field(description="Optional agy agent name for --agent (call get_agy_capabilities to list available agents).")] = "",
    add_dirs: Annotated[list[str], Field(description="Optional extra workspace directory paths passed as repeatable --add-dir flags.")] = [],
    json_schema: Annotated[str, Field(description="Optional inline JSON Schema object or file path for --json-schema structured output.")] = "",
    timeout_seconds: Annotated[int, Field(description="Optional per-task timeout in seconds (0 uses Worker default; maps to --print-timeout and subprocess timeout).")] = 0,
    disable_slash_commands: Annotated[bool, Field(description="Pass --disable-slash-commands to prevent slash/skill expansion in print mode.")] = False,
    settings: Annotated[str, Field(description="Optional ephemeral session-only settings JSON object or file path for --settings.")] = "",
    project: Annotated[str, Field(description="Optional Antigravity project ID or name for --project.")] = "",
    remote_agent: Annotated[bool, Field(description="Pass --remote-agent to run the conversation on remote agents.")] = False,
    skip_permissions: Annotated[bool, Field(description="Pass --dangerously-skip-permissions (requires AGY_ALLOW_SKIP_PERMISSIONS=1 on Worker).")] = False,
) -> dict[str, Any]:
    """将一条编码或执行任务入队，由后台 Worker 异步调用本地 agy CLI 执行。
    Enqueue a task into the local agy-bus SQLite queue for asynchronous execution by the background Worker.
    """
    result = db.enqueue_task(
        prompt=prompt,
        cwd=cwd,
        mode=mode,
        use_sandbox=use_sandbox,
        conversation_id=conversation_id or None,
        continue_latest=continue_latest,
        model=model or None,
        effort=effort or None,
        agent=agent or None,
        add_dirs=add_dirs or None,
        json_schema=json_schema or None,
        timeout_seconds=timeout_seconds or None,
        disable_slash_commands=disable_slash_commands,
        settings=settings or None,
        project=project or None,
        remote_agent=remote_agent,
        skip_permissions=skip_permissions,
    )
    logger.info("Enqueued task %s (cwd=%s, mode=%s, model=%s)", result["task_id"], result["cwd"], mode, model or "default")
    return {
        "task_id": result["task_id"],
        "status": result["status"],
        "log_path": result["log_path"],
        "cwd": result["cwd"],
        "mode": result["mode"],
        "use_sandbox": result["use_sandbox"],
        "conversation_id": result["conversation_id"],
        "continue_latest": result["continue_latest"],
        "model": result["model"],
        "effort": result["effort"],
        "agent": result["agent"],
        "add_dirs": result["add_dirs"],
        "json_schema": result["json_schema"],
        "timeout_seconds": result["timeout_seconds"],
        "disable_slash_commands": result["disable_slash_commands"],
        "project": result["project"],
        "remote_agent": result["remote_agent"],
        "skip_permissions": result["skip_permissions"],
    }


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def get_task_status(
    task_id: Annotated[str, Field(description="Task ID returned by enqueue_task.")],
    include_log_tail: Annotated[bool, Field(description="Include the last tail_lines of the task log file (keep False unless debugging).")] = False,
    tail_lines: Annotated[int, Field(description="Number of log lines to return when include_log_tail=True (max 500).")] = 40,
    wait_seconds: Annotated[int, Field(description="Block up to N seconds (0..20) waiting for the task to reach a terminal state.")] = 0,
) -> dict[str, Any]:
    """查询指定任务的执行状态、退出码、精简摘要（<=1500字）、会话 ID 与日志路径。
    Query status, exit code, concise summary, conversation ID, and log file path for a task.
    """
    safe_wait = max(0, min(int(wait_seconds), 20))
    deadline = time.monotonic() + safe_wait
    task = db.get_task(task_id)
    while task is not None and task["status"] in ("pending", "running") and time.monotonic() < deadline:
        time.sleep(0.5)
        task = db.get_task(task_id)

    if task is None:
        return {
            "found": False,
            "task_id": task_id,
            "error": f"Task not found: {task_id}",
        }

    response: dict[str, Any] = {
        "found": True,
        "task_id": task["id"],
        "status": task["status"],
        "exit_code": task["exit_code"],
        "summary": task["summary"],
        "conversation_id": task["conversation_id"],
        "log_path": task["log_path"],
        "cwd": task["cwd"],
        "mode": task["mode"],
        "use_sandbox": task["use_sandbox"],
        "model": task.get("model"),
        "effort": task.get("effort"),
        "agent": task.get("agent"),
        "add_dirs": task.get("add_dirs", []),
        "json_schema": task.get("json_schema"),
        "continue_latest": task.get("continue_latest", False),
        "timeout_seconds": task.get("timeout_seconds"),
        "project": task.get("project"),
        "remote_agent": task.get("remote_agent", False),
        "created_at": task["created_at"],
        "updated_at": task["updated_at"],
    }

    if task["status"] == "pending":
        worker_alive, _ = _compute_worker_liveness(db.read_capabilities())
        if not worker_alive:
            response["hint"] = "Task is pending and background Worker heartbeat appears stale/offline. Run `agy-bus doctor` or start `agy-bus-worker`."
        else:
            response["hint"] = "Task is queued (waiting for worker slot or same-cwd mutex). Call get_task_status with wait_seconds=20."
    elif task["status"] == "running":
        response["hint"] = "Task is still running. Call get_task_status with wait_seconds=20 or check back shortly."

    if include_log_tail:
        response["log_tail"] = _read_log_tail(task["log_path"], tail_lines)
    return response


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def list_tasks(
    limit: Annotated[int, Field(description="Maximum number of tasks to return (1..200).")] = 10,
    status: Annotated[
        Literal["", "pending", "running", "done", "failed", "cancelled"],
        Field(description="Optional status filter; leave empty to list all statuses."),
    ] = "",
) -> list[dict[str, Any]]:
    """列出最近的任务概览（含截取后的 prompt 预览）。
    List recent tasks with truncated prompt previews.
    """
    tasks = db.list_tasks(limit=limit, status=status or None)
    overview: list[dict[str, Any]] = []
    for t in tasks:
        raw_prompt = " ".join(t["prompt"].split())
        preview = (
            raw_prompt
            if len(raw_prompt) <= PROMPT_PREVIEW_CHARS
            else raw_prompt[: PROMPT_PREVIEW_CHARS - 1] + "…"
        )
        overview.append(
            {
                "task_id": t["id"],
                "status": t["status"],
                "cwd": t["cwd"],
                "mode": t["mode"],
                "exit_code": t["exit_code"],
                "conversation_id": t["conversation_id"],
                "prompt_preview": preview,
                "log_path": t["log_path"],
                "created_at": t["created_at"],
                "updated_at": t["updated_at"],
            }
        )
    return overview


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def cancel_task(
    task_id: Annotated[str, Field(description="Task ID to cancel (only 'pending' tasks can be cancelled).")],
) -> dict[str, Any]:
    """取消尚处于 pending 状态的任务（已在运行或已结束的任务无法取消）。
    Cancel a task that is still in 'pending' status.
    """
    result = db.cancel_task(task_id)
    logger.info("Cancel request for %s -> %s", task_id, result["status"])
    return result


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def get_agy_capabilities() -> dict[str, Any]:
    """查询后台 Worker 心跳状态以及本机 agy CLI 的版本、可用模型、可用 Agent 与配额缓存。
    Inspect background Worker liveness and cached local agy CLI capabilities (version, models, agents, usage).
    """
    caps = db.read_capabilities()
    worker_alive, age_sec = _compute_worker_liveness(caps)
    if caps is None:
        return {
            "worker_alive": False,
            "heartbeat_age_seconds": None,
            "message": "No capabilities cache found yet. Start `agy-bus-worker` (or run `agy-bus doctor`) to populate local agy metadata.",
            "bus_dir": str(db.get_bus_dir()),
        }
    return {
        "worker_alive": worker_alive,
        "heartbeat_age_seconds": age_sec,
        "bus_dir": str(db.get_bus_dir()),
        **caps,
    }


@mcp.resource("agy://capabilities")
def capabilities_resource() -> str:
    """MCP resource exposing Worker liveness and cached local agy CLI capabilities."""
    return json.dumps(get_agy_capabilities(), ensure_ascii=False, indent=2)


def main() -> None:
    """Entry point for stdio MCP server."""
    import os

    logger.info("Starting agy-bus-mcp (pid=%s, bus_dir=%s)", os.getpid(), db.get_bus_dir())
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
