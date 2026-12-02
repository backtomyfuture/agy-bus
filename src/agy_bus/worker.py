"""Background concurrent worker for agy-bus.

Polls the SQLite queue, spawns `agy` CLI subprocesses concurrently across
different working directories (while serializing tasks targeting the same cwd),
persists full logs, writes concise summaries back to SQLite, and maintains a
cached `capabilities.json` (agy version, models, agents, usage, heartbeat).

Cross-platform: supports macOS, Linux, and Windows.
"""

from __future__ import annotations

import json
import logging
import os
import platform
import shutil
import signal
import subprocess
import sys
import threading
import time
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
    for name in ("agy", "agy.exe", "agy.cmd"):
        found = shutil.which(name)
        if found:
            return found
    home = Path.home()
    if sys.platform == "win32":
        local_app = Path(os.environ.get("LOCALAPPDATA", home / "AppData" / "Local"))
        candidates = (
            home / ".local" / "bin" / "agy.exe",
            local_app / "Programs" / "antigravity" / "agy.exe",
            local_app / "agy" / "agy.exe",
        )
    else:
        candidates = (
            Path("/opt/homebrew/bin/agy"),
            Path("/usr/local/bin/agy"),
            home / ".local" / "bin" / "agy",
        )
    for candidate in candidates:
        if candidate.exists():
            return str(candidate)
    return "agy"


DEFAULT_AGY_BIN = _default_agy_bin()
DEFAULT_POLL_INTERVAL = 1.5
DEFAULT_MAX_WORKERS = 2
DEFAULT_TASK_TIMEOUT = 1800
DEFAULT_CAPABILITIES_INTERVAL = 600.0
DEFAULT_HEARTBEAT_INTERVAL = 20.0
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
    allow_skip_permissions: bool = False
    capabilities_interval: float = DEFAULT_CAPABILITIES_INTERVAL
    heartbeat_interval: float = DEFAULT_HEARTBEAT_INTERVAL

    @classmethod
    def from_env(cls) -> "WorkerConfig":
        return cls(
            bus_dir=db.get_bus_dir(),
            agy_bin=os.environ.get("AGY_BIN", DEFAULT_AGY_BIN),
            poll_interval=max(0.1, float(os.environ.get("AGY_POLL_INTERVAL", str(DEFAULT_POLL_INTERVAL)))),
            max_workers=max(1, int(os.environ.get("AGY_MAX_WORKERS", str(DEFAULT_MAX_WORKERS)))),
            task_timeout=max(1, int(os.environ.get("AGY_TASK_TIMEOUT", str(DEFAULT_TASK_TIMEOUT)))),
            notify=_env_bool("AGY_NOTIFY", default=True),
            allow_skip_permissions=_env_bool("AGY_ALLOW_SKIP_PERMISSIONS", default=False),
            capabilities_interval=max(
                30.0,
                float(os.environ.get("AGY_CAPABILITIES_INTERVAL", str(DEFAULT_CAPABILITIES_INTERVAL))),
            ),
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


def build_agy_command(
    task: dict[str, Any],
    agy_bin: str,
    allow_skip_permissions: bool = False,
) -> list[str]:
    """Build the agy CLI command line for non-interactive execution."""
    if task.get("skip_permissions") and not allow_skip_permissions:
        raise PermissionError(
            "Task requested skip_permissions (--dangerously-skip-permissions), "
            "which is disabled by default. Set AGY_ALLOW_SKIP_PERMISSIONS=1 on the Worker to allow it."
        )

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
    elif task.get("continue_latest"):
        cmd.append("--continue")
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
    json_schema = task.get("json_schema")
    if json_schema:
        cmd.extend(["--json-schema", str(json_schema)])
    timeout_seconds = task.get("timeout_seconds")
    if timeout_seconds and int(timeout_seconds) > 0:
        cmd.extend(["--print-timeout", f"{int(timeout_seconds)}s"])
    if task.get("disable_slash_commands"):
        cmd.append("--disable-slash-commands")
    settings = task.get("settings")
    if settings:
        cmd.extend(["--settings", str(settings)])
    project = task.get("project")
    if project:
        cmd.extend(["--project", str(project)])
    if task.get("remote_agent"):
        cmd.append("--remote-agent")
    if task.get("skip_permissions") and allow_skip_permissions:
        cmd.append("--dangerously-skip-permissions")
    return cmd


def _probe_agy_subcommand(agy_bin: str, args: list[str], timeout: float = 8.0) -> str | None:
    """Run a read-only agy subcommand and return trimmed output, or None on failure."""
    try:
        proc = subprocess.run(
            [agy_bin, *args],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        out = (proc.stdout or "").strip()
        if proc.returncode == 0 and out:
            return out
        return None
    except Exception:
        return None


def collect_agy_capabilities(config: WorkerConfig, started_at: str) -> dict[str, Any]:
    """Probe local agy CLI metadata so MCP clients can inspect models/agents without breaking sandbox."""
    now = db.utc_now_iso()
    version_out = _probe_agy_subcommand(config.agy_bin, ["--version"])
    models_out = _probe_agy_subcommand(config.agy_bin, ["models"])
    agents_out = _probe_agy_subcommand(config.agy_bin, ["agents"])
    usage_out = _probe_agy_subcommand(config.agy_bin, ["usage"])

    return {
        "worker_pid": os.getpid(),
        "worker_started_at": started_at,
        "heartbeat_at": now,
        "capabilities_refreshed_at": now,
        "platform": platform.system(),
        "agy_bin": config.agy_bin,
        "agy_version": version_out,
        "max_workers": config.max_workers,
        "default_task_timeout": config.task_timeout,
        "allow_skip_permissions": config.allow_skip_permissions,
        "models_raw": truncate_summary(models_out, 2000) if models_out else None,
        "agents_raw": truncate_summary(agents_out, 2000) if agents_out else None,
        "usage_raw": truncate_summary(usage_out, 1000) if usage_out else None,
    }


def send_notification(title: str, message: str) -> None:
    """Send a cross-platform desktop notification; never raises."""
    try:
        if sys.platform == "darwin":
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
        elif sys.platform.startswith("linux"):
            notify_bin = shutil.which("notify-send")
            if notify_bin:
                subprocess.run(
                    [notify_bin, title, message[:180]],
                    capture_output=True,
                    text=True,
                    timeout=5,
                    check=False,
                )
    except Exception as exc:
        logger.debug("Desktop notification skipped/failed: %s", exc)


# Backward-compatible alias
send_macos_notification = send_notification


class AgyBusWorker:
    """Concurrent background worker with per-cwd mutual exclusion."""

    def __init__(self, config: WorkerConfig | None = None) -> None:
        self.config = config or WorkerConfig.from_env()
        self._lock = threading.Lock()
        self._busy_cwds: set[str] = set()
        self._active_futures: set[Future[None]] = set()
        self._shutdown = threading.Event()
        self._started_at = db.utc_now_iso()
        self._cached_capabilities: dict[str, Any] = {}
        self._last_capabilities_ts = 0.0
        self._last_heartbeat_ts = 0.0

    def stop(self) -> None:
        """Signal the polling loop to stop claiming new tasks."""
        self._shutdown.set()

    def _refresh_capabilities_if_needed(self, force: bool = False) -> None:
        now_mono = time.monotonic()
        if force or (now_mono - self._last_capabilities_ts >= self.config.capabilities_interval):
            try:
                self._cached_capabilities = collect_agy_capabilities(self.config, self._started_at)
                db.write_capabilities(self._cached_capabilities, bus_dir=self.config.bus_dir)
                self._last_capabilities_ts = now_mono
                self._last_heartbeat_ts = now_mono
            except Exception as exc:
                logger.debug("Failed to refresh capabilities: %s", exc)
        elif now_mono - self._last_heartbeat_ts >= self.config.heartbeat_interval:
            try:
                if self._cached_capabilities:
                    self._cached_capabilities["heartbeat_at"] = db.utc_now_iso()
                    db.write_capabilities(self._cached_capabilities, bus_dir=self.config.bus_dir)
                    self._last_heartbeat_ts = now_mono
            except Exception as exc:
                logger.debug("Failed to update worker heartbeat: %s", exc)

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
        effective_timeout = int(task["timeout_seconds"]) if task.get("timeout_seconds") else self.config.task_timeout

        logger.info("Starting task %s in %s (timeout=%ds)", task_id, cwd, effective_timeout)

        status = "failed"
        exit_code: int | None = None
        summary = ""
        conv_id: str | None = None
        stdout = ""
        stderr = ""
        note: str | None = None
        cmd: list[str] = []

        try:
            cmd = build_agy_command(
                task,
                self.config.agy_bin,
                allow_skip_permissions=self.config.allow_skip_permissions,
            )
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
                    timeout=effective_timeout,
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
        except PermissionError as exc:
            exit_code = -3
            note = str(exc)
            summary = truncate_summary(note)
        except subprocess.TimeoutExpired as exc:
            stdout = exc.stdout if isinstance(exc.stdout, str) else (exc.stdout.decode("utf-8", "replace") if exc.stdout else "")
            stderr = exc.stderr if isinstance(exc.stderr, str) else (exc.stderr.decode("utf-8", "replace") if exc.stderr else "")
            exit_code = 124
            note = f"Task timed out after {effective_timeout}s."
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
                send_notification(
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
        """Recover stale tasks, publish capabilities, and poll until stop() or SIGINT/SIGTERM."""
        db.init_db(self.config.bus_dir)
        recovered = db.recover_stale_tasks(bus_dir=self.config.bus_dir)
        if recovered:
            logger.warning("Recovered %d stale 'running' task(s) as 'failed'.", recovered)

        self._refresh_capabilities_if_needed(force=True)

        logger.info(
            "Worker started (bus_dir=%s, agy_bin=%s, max_workers=%d, poll=%.2fs, timeout=%ds, notify=%s, allow_skip_permissions=%s)",
            self.config.bus_dir,
            self.config.agy_bin,
            self.config.max_workers,
            self.config.poll_interval,
            self.config.task_timeout,
            self.config.notify,
            self.config.allow_skip_permissions,
        )

        with ThreadPoolExecutor(max_workers=self.config.max_workers, thread_name_prefix="agy-worker") as executor:
            while not self._shutdown.is_set():
                self._refresh_capabilities_if_needed(force=False)
                try:
                    dispatched = self._poll_and_dispatch(executor)
                except Exception as exc:
                    logger.exception("Error in worker poll loop: %s", exc)
                    dispatched = 0

                if dispatched == 0:
                    self._shutdown.wait(timeout=self.config.poll_interval)
                else:
                    self._shutdown.wait(timeout=0.05)

            logger.info("Shutdown requested; waiting for in-flight tasks to finish...")
        logger.info("Worker stopped cleanly.")


def main() -> None:
    """CLI entry point for the background worker."""
    worker = AgyBusWorker()

    def _handle_signal(signum: int, _frame: Any) -> None:
        try:
            sig_name = signal.Signals(signum).name
        except ValueError:
            sig_name = str(signum)
        logger.info("Received %s; stopping new task claims...", sig_name)
        worker.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)
    worker.run_forever()


if __name__ == "__main__":
    main()
