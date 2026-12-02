"""Stdio FastMCP server for agy-bus.

Runs inside the Gemini Desktop Local MCP sandbox. Only reads/writes SQLite and
reads log files; never spawns `agy` directly.
"""

from __future__ import annotations

import logging
import sys
from collections import deque
from pathlib import Path
from typing import Any

try:
    # mcp 2.x renamed FastMCP -> MCPServer
    from mcp.server.mcpserver import MCPServer as FastMCP
except ImportError:
    from mcp.server.fastmcp import FastMCP  # type: ignore[no-redef]

from mcp.types import ToolAnnotations

from agy_bus import db

# Strictly log to stderr + log file so stdout stays clean for stdio JSON-RPC frames.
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

mcp = FastMCP("agy-bus")

PROMPT_PREVIEW_CHARS = 120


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


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False),
)
def enqueue_task(
    prompt: str,
    cwd: str,
    mode: str = "accept-edits",
    use_sandbox: bool = True,
    conversation_id: str = "",
    model: str = "",
    effort: str = "",
    agent: str = "",
    add_dirs: list[str] = [],
) -> dict[str, Any]:
    """将一条编码或执行任务入队，由后台 Worker 异步调用本地 agy CLI 执行。
    Enqueue a task into the local agy-bus SQLite queue for asynchronous execution by the background Worker.

    Args:
        prompt: 给 agy 的完整任务指令（建议包含目标、约束与验收标准）。
        cwd: 目标工作目录（如 Git 仓库绝对路径）；同目录任务会自动串行互斥，不同目录并发执行。
        mode: agy 执行权限模式，可选 "accept-edits"（默认）、"auto"、"plan"。
        use_sandbox: 是否开启 agy --sandbox 终端限制（默认 True）。
        conversation_id: 可选，传入既有会话 ID 以通过 --conversation 续接上下文；留空表示新会话。
        model: 可选，指定 agy 使用的模型名称（对应 --model）；留空使用默认模型。
        effort: 可选，指定推理强度：low / medium / high / xhigh / max（对应 --effort）。
        agent: 可选，指定 agy Agent 名称（对应 --agent）。
        add_dirs: 可选，附加到工作区的额外目录路径列表（对应可重复的 --add-dir）。

    Returns:
        包含 task_id、status 与 log_path 的入队回执（毫秒级返回）。
    """
    result = db.enqueue_task(
        prompt=prompt,
        cwd=cwd,
        mode=mode,
        use_sandbox=use_sandbox,
        conversation_id=conversation_id or None,
        model=model or None,
        effort=effort or None,
        agent=agent or None,
        add_dirs=add_dirs or None,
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
        "model": result["model"],
        "effort": result["effort"],
        "agent": result["agent"],
        "add_dirs": result["add_dirs"],
    }


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def get_task_status(
    task_id: str,
    include_log_tail: bool = False,
    tail_lines: int = 40,
    wait_seconds: int = 0,
) -> dict[str, Any]:
    """查询指定任务的执行状态、退出码、精简摘要（<=1500字）、会话 ID 与日志路径。
    Query status, exit code, concise summary, conversation ID, and log file path for a task.

    默认遵循“传引用不传全文”原则；仅在需要排障时将 include_log_tail 设为 True。
    对于短任务，可设置 wait_seconds（1~20）让服务端短暂等待至结束再返回，减少轮询次数。

    Args:
        task_id: enqueue_task 返回的任务 ID。
        include_log_tail: 是否附带完整日志文件的末尾若干行（默认 False）。
        tail_lines: 当 include_log_tail=True 时返回的末尾行数（默认 40，上限 500）。
        wait_seconds: 可选，最多阻塞等待的秒数（0 表示立即返回，上限 20 秒）。
    """
    import time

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
        "created_at": task["created_at"],
        "updated_at": task["updated_at"],
    }
    if include_log_tail:
        response["log_tail"] = _read_log_tail(task["log_path"], tail_lines)
    return response


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def list_tasks(
    limit: int = 10,
    status: str = "",
) -> list[dict[str, Any]]:
    """列出最近的任务概览（含截取后的 prompt 预览）。
    List recent tasks with truncated prompt previews.

    Args:
        limit: 返回的最大任务数（默认 10，上限 200）。
        status: 可选状态过滤：pending / running / done / failed / cancelled；留空表示不过滤。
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
def cancel_task(task_id: str) -> dict[str, Any]:
    """取消尚处于 pending 状态的任务（已在运行或已结束的任务无法取消）。
    Cancel a task that is still in 'pending' status.

    Args:
        task_id: 要取消的任务 ID。
    """
    result = db.cancel_task(task_id)
    logger.info("Cancel request for %s -> %s", task_id, result["status"])
    return result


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
