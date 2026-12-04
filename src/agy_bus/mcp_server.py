"""Stdio FastMCP server for agy-bus.

Runs inside the Gemini Desktop Local MCP sandbox. Only reads/writes SQLite and
reads log/capabilities files; never spawns `agy` directly.
"""

from __future__ import annotations

import asyncio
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

from agy_bus import db, worker as worker_mod

SERVER_INSTRUCTIONS = """\
agy-bus bridges this client with the local `agy` CLI through an asynchronous SQLite task queue.
Operating rules:
1. Call `get_agy_capabilities` first if you need to check Worker liveness, structured `models`/`agents`, or remaining `usage` quota.
   - Note: if a chosen `model` ID already encodes a tier suffix (e.g. `gemini-4-hydrogen-high`), leave `effort` empty.
2. Enqueue self-contained prompts (goal, scope, constraints, verification command) via `enqueue_task`.
   - You can pass `preset` ('quick', 'plan', 'code', 'deep') for sensible defaults; explicit `mode`/`effort`/`timeout_seconds` override the preset.
   - Tasks in different `cwd`s run in parallel; tasks in the same `cwd` serialize automatically.
   - For risky refactors, start with `preset="plan"` (or `mode="plan"`), then resume the returned `conversation_id` with `mode="accept-edits"` or `"auto"`.
3. Poll with `get_task_status(task_id, wait_seconds=12)` — waiting is async and non-blocking across parallel calls (capped at 15s to stay safely under client MCP timeouts).
   - Completed coding tasks in Git repos automatically include `git_diff_stat` for quick review.
   - Logs stream in real time while `running`; keep `include_log_tail=False` unless checking live progress or debugging failures.
4. `cancel_task(task_id)` works on both `pending` and `running` tasks (terminates the running process group cleanly).
"""

PRESET_DEFAULTS: dict[str, dict[str, Any]] = {
    "quick": {"mode": "accept-edits", "effort": "low", "timeout_seconds": 180},
    "plan": {"mode": "plan", "effort": "high"},
    "code": {"mode": "accept-edits"},
    "deep": {"mode": "accept-edits", "effort": "high", "timeout_seconds": 1800},
}

MODEL_TIER_SUFFIXES = ("-low", "-medium", "-high", "-xhigh", "-max")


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


def _compute_worker_liveness(caps: dict[str, Any] | None) -> tuple[bool, float | None]:
    """Return (worker_alive, heartbeat_age_seconds) from cached capabilities."""
    if not caps or not caps.get("heartbeat_at"):
        return False, None
    hb = _parse_iso_utc(caps.get("heartbeat_at"))
    if hb is None:
        return False, None
    age = max(0.0, (datetime.now(timezone.utc) - hb).total_seconds())
    return age <= WORKER_HEARTBEAT_STALE_SECONDS, round(age, 1)


def _compute_elapsed_seconds(task: dict[str, Any]) -> float | None:
    """Compute elapsed execution seconds for a running or finished task."""
    start_dt = _parse_iso_utc(task.get("started_at"))
    if start_dt is None:
        return None
    if task["status"] in ("done", "failed", "cancelled"):
        end_dt = _parse_iso_utc(task.get("updated_at")) or datetime.now(timezone.utc)
    else:
        end_dt = datetime.now(timezone.utc)
    return round(max(0.0, (end_dt - start_dt).total_seconds()), 1)


def _resolve_preset(
    preset: str,
    mode: str,
    effort: str,
    timeout_seconds: int,
    model: str,
) -> tuple[str, str, int]:
    """Apply preset defaults without overriding explicit caller arguments."""
    defaults = PRESET_DEFAULTS.get(preset, {})
    effective_mode = mode or defaults.get("mode", "accept-edits")
    model_has_tier = bool(model) and model.strip().lower().endswith(MODEL_TIER_SUFFIXES)
    if effort:
        effective_effort = effort
    elif not model_has_tier and defaults.get("effort"):
        effective_effort = defaults["effort"]
    else:
        effective_effort = ""
    effective_timeout = timeout_seconds if timeout_seconds > 0 else int(defaults.get("timeout_seconds", 0))
    return effective_mode, effective_effort, effective_timeout


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False),
)
def enqueue_task(
    prompt: Annotated[str, Field(description="Complete task instruction for agy (include goal, scope, constraints, and verification command).")],
    cwd: Annotated[str, Field(description="Absolute path to the target working directory (same cwd serializes, different cwds run concurrently).")],
    preset: Annotated[
        Literal["", "quick", "plan", "code", "deep"],
        Field(description="Optional preset ('quick', 'plan', 'code', 'deep') for sensible defaults; explicit mode/effort/timeout override preset."),
    ] = "",
    mode: Annotated[
        Literal["", "accept-edits", "auto", "plan"],
        Field(description="agy execution mode: 'accept-edits' (default), 'auto' (sandboxed autonomous), or 'plan' (read-only planning)."),
    ] = "",
    conversation_id: Annotated[str, Field(description="Optional existing conversation ID to resume via --conversation.")] = "",
    continue_latest: Annotated[bool, Field(description="Continue the most recent conversation in cwd via --continue (mutually exclusive with conversation_id).")] = False,
    model: Annotated[str, Field(description="Optional model ID for --model (call get_agy_capabilities for structured models list).")] = "",
    effort: Annotated[
        Literal["", "low", "medium", "high", "xhigh", "max"],
        Field(description="Optional reasoning effort tier for --effort (omit if model ID already includes a tier suffix like -high)."),
    ] = "",
    agent: Annotated[str, Field(description="Optional agy agent name for --agent (call get_agy_capabilities to list agents).")] = "",
    add_dirs: Annotated[list[str], Field(description="Optional extra workspace directory paths passed as repeatable --add-dir flags.")] = [],
    timeout_seconds: Annotated[int, Field(description="Optional per-task timeout in seconds (0 uses preset or Worker default).")] = 0,
    use_sandbox: Annotated[bool, Field(description="[Advanced] Enable agy --sandbox terminal isolation (default True).")] = True,
    json_schema: Annotated[str, Field(description="[Advanced] Inline JSON Schema object or file path for --json-schema structured output.")] = "",
    disable_slash_commands: Annotated[bool, Field(description="[Advanced] Pass --disable-slash-commands to prevent slash/skill expansion in print mode.")] = False,
    settings: Annotated[str, Field(description="[Advanced] Ephemeral session-only settings JSON object or file path for --settings.")] = "",
    project: Annotated[str, Field(description="[Advanced] Antigravity project ID or name for --project.")] = "",
    remote_agent: Annotated[bool, Field(description="[Advanced] Pass --remote-agent to run the conversation on remote agents.")] = False,
    skip_permissions: Annotated[bool, Field(description="[Advanced] Pass --dangerously-skip-permissions (requires AGY_ALLOW_SKIP_PERMISSIONS=1 on Worker).")] = False,
) -> dict[str, Any]:
    """将一条编码或执行任务入队，由后台 Worker 异步调用本地 agy CLI 执行。
    Enqueue a task into the local agy-bus SQLite queue for asynchronous execution by the background Worker.
    """
    effective_mode, effective_effort, effective_timeout = _resolve_preset(
        preset=preset,
        mode=mode,
        effort=effort,
        timeout_seconds=timeout_seconds,
        model=model,
    )
    result = db.enqueue_task(
        prompt=prompt,
        cwd=cwd,
        mode=effective_mode,
        use_sandbox=use_sandbox,
        conversation_id=conversation_id or None,
        continue_latest=continue_latest,
        model=model or None,
        effort=effective_effort or None,
        agent=agent or None,
        add_dirs=add_dirs or None,
        json_schema=json_schema or None,
        timeout_seconds=effective_timeout or None,
        disable_slash_commands=disable_slash_commands,
        settings=settings or None,
        project=project or None,
        remote_agent=remote_agent,
        skip_permissions=skip_permissions,
    )
    logger.info(
        "Enqueued task %s (cwd=%s, preset=%s, mode=%s, model=%s)",
        result["task_id"],
        result["cwd"],
        preset or "none",
        effective_mode,
        model or "default",
    )
    return {
        "task_id": result["task_id"],
        "status": result["status"],
        "log_path": result["log_path"],
        "cwd": result["cwd"],
        "preset": preset or None,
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
async def get_task_status(
    task_id: Annotated[str, Field(description="Task ID returned by enqueue_task.")],
    include_log_tail: Annotated[bool, Field(description="Include the last tail_lines of the live or finished task log (keep False unless checking progress or debugging).")] = False,
    tail_lines: Annotated[int, Field(description="Number of log lines to return when include_log_tail=True (max 500).")] = 40,
    wait_seconds: Annotated[int, Field(description="Async non-blocking wait up to N seconds (0..15) for the task to reach a terminal state.")] = 0,
) -> dict[str, Any]:
    """查询指定任务的执行状态、耗时、退出码、精简摘要（<=1500字）、Git 改动摘要、会话 ID 与实时日志。
    Query status, elapsed time, exit code, concise summary, git diff stat, conversation ID, and optional live log tail.
    """
    safe_wait = max(0, min(int(wait_seconds), 15))
    deadline = time.monotonic() + safe_wait
    task = db.get_task(task_id)
    while task is not None and task["status"] in ("pending", "running") and time.monotonic() < deadline:
        await asyncio.sleep(0.5)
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
        "elapsed_seconds": _compute_elapsed_seconds(task),
        "cancel_requested": task.get("cancel_requested", False),
        "summary": task["summary"],
        "git_diff_stat": task.get("git_diff_stat"),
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
        "started_at": task.get("started_at"),
        "created_at": task["created_at"],
        "updated_at": task["updated_at"],
    }

    if task["status"] == "pending":
        worker_alive, _ = _compute_worker_liveness(db.read_capabilities())
        if not worker_alive:
            response["hint"] = "Task is pending and background Worker heartbeat appears stale/offline. Run `agy-bus doctor` or `agy-bus restart`."
        else:
            response["hint"] = "Task is queued (waiting for worker slot or same-cwd mutex). Call get_task_status with wait_seconds=12."
    elif task["status"] == "running":
        if task.get("cancel_requested"):
            response["hint"] = "Cancellation requested; Worker is terminating the running process."
        else:
            response["hint"] = "Task is still running. Call get_task_status with wait_seconds=12, or set include_log_tail=True to inspect live output."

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
    """列出最近的任务概览（含截取后的 prompt 预览与耗时）。
    List recent tasks with truncated prompt previews and elapsed duration.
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
                "elapsed_seconds": _compute_elapsed_seconds(t),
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
    task_id: Annotated[str, Field(description="Task ID to cancel (supports both 'pending' and 'running' tasks).")],
) -> dict[str, Any]:
    """取消处于 pending 或 running 状态的任务（运行中的任务将由后台 Worker 优雅终止进程树）。
    Cancel a 'pending' task immediately or request termination of a 'running' task.
    """
    result = db.cancel_task(task_id)
    logger.info("Cancel request for %s -> %s", task_id, result["status"])
    return result


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def get_agy_capabilities() -> dict[str, Any]:
    """查询后台 Worker 心跳状态以及本机 agy CLI 的版本、结构化模型列表、Agent 与配额缓存。
    Inspect background Worker liveness and structured local agy CLI capabilities (version, models, agents, usage).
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

    enriched = dict(caps)
    if "models" not in enriched:
        enriched["models"] = worker_mod.parse_models_output(enriched.get("models_raw"))
    if "agents" not in enriched:
        enriched["agents"] = worker_mod.parse_agents_output(enriched.get("agents_raw"))
    if "usage" not in enriched:
        enriched["usage"] = worker_mod.parse_usage_output(enriched.get("usage_raw"))

    return {
        "worker_alive": worker_alive,
        "heartbeat_age_seconds": age_sec,
        "bus_dir": str(db.get_bus_dir()),
        **enriched,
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
