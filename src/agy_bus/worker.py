"""Background concurrent worker for agy-bus.

Polls the SQLite queue, spawns `agy` CLI subprocesses concurrently across
different working directories (while serializing tasks targeting the same cwd),
persists full logs, and writes concise summaries back to SQLite.

Verified against local CLI:
  - agy version: 1.5.21 (/opt/homebrew/bin/agy)
  - Non-interactive prompt: -p <prompt> (short alias for --print)
  - Output format: --output-format json (supports text | json | stream-json)
  - Execution mode: --mode <accept-edits|auto|plan>
  - Sandbox flag: --sandbox
  - Session resume: --conversation <id> (short -r, alias --resume)
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agy_bus import db

logging.basicConfig(
    level=logging.INFO,
    stream=sys.stderr,
    format="%(asctime)s [agy-bus-worker] %(levelname)s: %(message)s",
)
logger = logging.getLogger("agy_bus.worker")


def _default_agy_bin() -> str:
    found = shutil.which("agy")
    if found:
        return found
    for candidate in ("/opt/homebrew/bin/agy", "/usr/local/bin/agy"):
        if Path(candidate).exists():
            return candidate
    return "agy"


DEFAULT_AGY_BIN = _default_agy_bin()
DEFAULT_POLL_INTERVAL = 1.5
DEFAULT_MAX_WORKERS = 2
DEFAULT_TASK_TIMEOUT = 1800
MAX_SUMMARY_CHARS = 1500


def _env_bool(name: str, default: bool = True) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off", "")


@dataclass
class WorkerConfig:
    bus_dir: Path
    agy_bin: str = DEFAULT_AGY_BIN
    poll_interval: float = DEFAULT_POLL_INTERVAL
    max_workers: int = DEFAULT_MAX_WORKERS
    task_timeout: int = DEFAULT_TASK_TIMEOUT
    notify: bool = True

    @classmethod
    def from_env(cls) -> "WorkerConfig":
        return cls(
            bus_dir=db.get_bus_dir(),
            agy_bin=os.environ.get("AGY_BIN", DEFAULT_AGY_BIN),
            poll_interval=max(0.1, float(os.environ.get("AGY_POLL_INTERVAL", str(DEFAULT_POLL_INTERVAL)))),
            max_workers=max(1, int(os.environ.get("AGY_MAX_WORKERS", str(DEFAULT_MAX_WORKERS)))),
            task_timeout=max(1, int(os.environ.get("AGY_TASK_TIMEOUT", str(DEFAULT_TASK_TIMEOUT)))),
            notify=_env_bool("AGY_NOTIFY", default=True),
        )


def truncate_summary(text: str, max_chars: int = MAX_SUMMARY_CHARS) -> str:
    """Trim whitespace and truncate summary cleanly within max_chars."""
    cleaned = text.strip()
    if len(cleaned) <= max_chars:
        return cleaned
    suffix = "\n...[truncated; see log_path for full output]"
    budget = max(0, max_chars - len(suffix))
    return cleaned[:budget].rstrip() + suffix


def _extract_conversation_id(obj: Any) -> str | None:
    """Recursively look for conversation/session ID fields in a JSON object."""
    if not isinstance(obj, dict):
        return None
    for key in ("conversation_id", "conversationId", "session_id", "sessionId"):
        val = obj.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    for nested_key in ("metadata", "meta", "result", "data", "session"):
        nested = obj.get(nested_key)
        if isinstance(nested, dict):
            found = _extract_conversation_id(nested)
            if found:
                return found
    return None


def _extract_summary_text(obj: Any) -> str | None:
    """Extract human-readable summary text from a parsed JSON response object."""
    if not isinstance(obj, dict):
        return None
    for key in ("result", "response", "output", "text", "summary", "message", "content", "error"):
        val = obj.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
        if isinstance(val, dict):
            nested = _extract_summary_text(val)
            if nested:
                return nested
        if isinstance(val, list):
            parts: list[str] = []
            for item in val:
                if isinstance(item, str) and item.strip():
                    parts.append(item.strip())
                elif isinstance(item, dict):
                    part = _extract_summary_text(item)
                    if part:
                        parts.append(part)
            if parts:
                return "\n".join(parts)
    return None


def parse_agy_output(stdout: str, stderr: str) -> tuple[str | None, str]:
    """Parse agy stdout/stderr supporting single JSON, NDJSON, and plain-text fallback.

    Returns:
        (conversation_id, truncated_summary)
    """
    conv_id: str | None = None
    summary_text: str | None = None
    stripped = stdout.strip()

    if stripped:
        # 1. Try parsing the entire stdout as a single JSON object.
        try:
            parsed = json.loads(stripped)
            if isinstance(parsed, dict):
                conv_id = _extract_conversation_id(parsed)
                summary_text = _extract_summary_text(parsed) or json.dumps(parsed, ensure_ascii=False)
        except json.JSONDecodeError:
            # 2. Try NDJSON: scan lines, keep last valid JSON dict for summary
            #    and capture conversation_id from the latest object that has one.
            last_obj: dict[str, Any] | None = None
            for line in stripped.splitlines():
                line_s = line.strip()
                if not line_s or not line_s.startswith("{"):
                    continue
                try:
                    obj = json.loads(line_s)
                except json.JSONDecodeError:
                    continue
                if isinstance(obj, dict):
                    last_obj = obj
                    found_id = _extract_conversation_id(obj)
                    if found_id:
                        conv_id = found_id
            if last_obj is not None:
                summary_text = _extract_summary_text(last_obj) or json.dumps(last_obj, ensure_ascii=False)

    # 3. Plain-text fallback
    if not summary_text:
        if stripped:
            summary_text = stripped
        elif stderr.strip():
            summary_text = stderr.strip()
        else:
            summary_text = "(no output)"

    return conv_id, truncate_summary(summary_text, MAX_SUMMARY_CHARS)


def build_agy_command(task: dict[str, Any], agy_bin: str) -> list[str]:
    """Build the agy CLI command line based on verified agy 1.5.21 flags."""
    cmd = [
        agy_bin,
        "-p",
        task["prompt"],
        "--output-format",
        "json",
        "--mode",
        task["mode"],
    ]
    if task.get("use_sandbox", True):
        cmd.append("--sandbox")
    conv_id = task.get("conversation_id")
    if conv_id:
        cmd.extend(["--conversation", str(conv_id)])
    model = task.get("model")
    if model:
        cmd.extend(["--model", str(model)])
    effort = task.get("effort")
    if effort:
        cmd.extend(["--effort", str(effort)])
    agent = task.get("agent")
    if agent:
        cmd.extend(["--agent", str(agent)])
    for extra_dir in task.get("add_dirs") or ():
        if extra_dir:
            cmd.extend(["--add-dir", str(extra_dir)])
    return cmd


def send_macos_notification(title: str, message: str) -> None:
    """Send a macOS native notification via osascript; never raises."""
    if sys.platform != "darwin":
        return
    try:
        safe_title = title.replace("\\", "\\\\").replace('"', '\\"')
        safe_msg = message.replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")[:180]
        script = f'display notification "{safe_msg}" with title "{safe_title}"'
        subprocess.run(
            ["/usr/bin/osascript", "-e", script],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except Exception as exc:
        logger.debug("macOS notification skipped/failed: %s", exc)


class AgyBusWorker:
    """Concurrent background worker with per-cwd mutual exclusion."""

    def __init__(self, config: WorkerConfig | None = None) -> None:
        self.config = config or WorkerConfig.from_env()
        self._lock = threading.Lock()
        self._busy_cwds: set[str] = set()
        self._active_futures: set[Future[None]] = set()
        self._shutdown = threading.Event()

    def stop(self) -> None:
        """Signal the polling loop to stop claiming new tasks."""
        self._shutdown.set()

    def _write_log(
        self,
        log_path: str,
        task: dict[str, Any],
        cmd: list[str],
        stdout: str,
        stderr: str,
        exit_code: int | None,
        note: str | None = None,
    ) -> None:
        path = Path(log_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        lines = [
            f"=== agy-bus task: {task['id']} ===",
            f"timestamp: {db.utc_now_iso()}",
            f"cwd: {task['cwd']}",
            f"mode: {task['mode']} | use_sandbox: {task['use_sandbox']} | conversation_id: {task.get('conversation_id')}",
            f"command: {cmd!r}",
            f"exit_code: {exit_code}",
        ]
        if note:
            lines.append(f"note: {note}")
        lines.extend(
            [
                "",
                "--- STDOUT ---",
                stdout or "",
                "",
                "--- STDERR ---",
                stderr or "",
                "",
            ]
        )
        path.write_text("\n".join(lines), encoding="utf-8")

    def execute_task(self, task: dict[str, Any]) -> None:
        """Execute a single claimed task and update SQLite on completion."""
        task_id = task["id"]
        cwd = task["cwd"]
        canonical_cwd = db.canonicalize_cwd(cwd)
        log_path = task["log_path"]
        cmd = build_agy_command(task, self.config.agy_bin)

        logger.info("Starting task %s in %s", task_id, cwd)

        status = "failed"
        exit_code: int | None = None
        summary = ""
        conv_id: str | None = None
        stdout = ""
        stderr = ""
        note: str | None = None

        try:
            if not Path(cwd).is_dir():
                note = f"Working directory does not exist: {cwd}"
                summary = truncate_summary(note)
                exit_code = -2
            else:
                proc = subprocess.run(
                    cmd,
                    cwd=cwd,
                    capture_output=True,
                    text=True,
                    timeout=self.config.task_timeout,
                    check=False,
                )
                stdout = proc.stdout or ""
                stderr = proc.stderr or ""
                exit_code = proc.returncode
                conv_id, parsed_summary = parse_agy_output(stdout, stderr)
                if exit_code == 0:
                    status = "done"
                    summary = parsed_summary
                else:
                    status = "failed"
                    prefix = f"agy exited with code {exit_code}."
                    summary = truncate_summary(f"{prefix}\n{parsed_summary}" if parsed_summary else prefix)
        except subprocess.TimeoutExpired as exc:
            stdout = exc.stdout if isinstance(exc.stdout, str) else (exc.stdout.decode("utf-8", "replace") if exc.stdout else "")
            stderr = exc.stderr if isinstance(exc.stderr, str) else (exc.stderr.decode("utf-8", "replace") if exc.stderr else "")
            exit_code = 124
            note = f"Task timed out after {self.config.task_timeout}s."
            _, partial = parse_agy_output(stdout, stderr)
            summary = truncate_summary(f"{note}\n{partial}" if partial and partial != "(no output)" else note)
        except Exception as exc:
            exit_code = -1
            note = f"Failed to launch agy: {exc}"
            summary = truncate_summary(note)
        finally:
            try:
                self._write_log(log_path, task, cmd, stdout, stderr, exit_code, note)
            except OSError as log_exc:
                logger.error("Failed writing log for %s: %s", task_id, log_exc)

            db.complete_task(
                task_id=task_id,
                status=status,
                exit_code=exit_code,
                summary=summary,
                conversation_id=conv_id,
                bus_dir=self.config.bus_dir,
            )

            with self._lock:
                self._busy_cwds.discard(canonical_cwd)

            logger.info("Finished task %s -> status=%s exit_code=%s", task_id, status, exit_code)

            if self.config.notify:
                send_macos_notification(
                    title=f"agy-bus: {status}",
                    message=f"{task_id} ({Path(cwd).name}) exit={exit_code}",
                )

    def _poll_and_dispatch(self, executor: ThreadPoolExecutor) -> int:
        """Claim and dispatch up to available worker capacity. Returns count dispatched."""
        dispatched = 0
        while not self._shutdown.is_set():
            with self._lock:
                if len(self._active_futures) >= self.config.max_workers:
                    break
                busy_snapshot = set(self._busy_cwds)

            task = db.claim_next_task(busy_cwds=busy_snapshot, bus_dir=self.config.bus_dir)
            if task is None:
                break

            canonical_cwd = db.canonicalize_cwd(task["cwd"])
            with self._lock:
                self._busy_cwds.add(canonical_cwd)

            fut = executor.submit(self.execute_task, task)
            with self._lock:
                self._active_futures.add(fut)

            def _on_done(done_fut: Future[None]) -> None:
                with self._lock:
                    self._active_futures.discard(done_fut)
                exc = done_fut.exception()
                if exc is not None:
                    logger.error("Unhandled exception in worker thread: %s", exc)

            fut.add_done_callback(_on_done)
            dispatched += 1

        return dispatched

    def run_forever(self) -> None:
        """Recover stale tasks and poll until stop() or SIGINT/SIGTERM."""
        db.init_db(self.config.bus_dir)
        recovered = db.recover_stale_tasks(bus_dir=self.config.bus_dir)
        if recovered:
            logger.warning("Recovered %d stale 'running' task(s) as 'failed'.", recovered)

        logger.info(
            "Worker started (bus_dir=%s, agy_bin=%s, max_workers=%d, poll=%.2fs, timeout=%ds, notify=%s)",
            self.config.bus_dir,
            self.config.agy_bin,
            self.config.max_workers,
            self.config.poll_interval,
            self.config.task_timeout,
            self.config.notify,
        )

        with ThreadPoolExecutor(max_workers=self.config.max_workers, thread_name_prefix="agy-worker") as executor:
            while not self._shutdown.is_set():
                try:
                    dispatched = self._poll_and_dispatch(executor)
                except Exception as exc:
                    logger.exception("Error in worker poll loop: %s", exc)
                    dispatched = 0

                if dispatched == 0:
                    self._shutdown.wait(timeout=self.config.poll_interval)
                else:
                    # Short pause before checking for more work if capacity remains
                    self._shutdown.wait(timeout=0.05)

            logger.info("Shutdown requested; waiting for in-flight tasks to finish...")
        logger.info("Worker stopped cleanly.")


def main() -> None:
    """CLI entry point for the background worker."""
    worker = AgyBusWorker()

    def _handle_signal(signum: int, _frame: Any) -> None:
        sig_name = signal.Signals(signum).name
        logger.info("Received %s; stopping new task claims...", sig_name)
        worker.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    worker.run_forever()


if __name__ == "__main__":
    main()
