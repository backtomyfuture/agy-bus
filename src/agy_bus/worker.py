"""Single-instance background host command worker for agy-bus.

Polls the SQLite WAL queue, serializes tasks per Git worktree root while
running distinct workspaces concurrently, enforces a deterministic three-tier
environment via `/bin/bash -c`, streams bounded logs to disk, supports clean
process-group cancellation and timeouts, and publishes `host_state.json`.
"""

from __future__ import annotations

import errno
import fcntl
import logging
import os
import platform
import select
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import IO, Any

from agy_bus import __version__, db, env, output

def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        stream=sys.stderr,
        format="%(asctime)s [agy-bus-worker] %(levelname)s: %(message)s",
        force=True,
    )


logger = logging.getLogger("agy_bus.worker")

DEFAULT_POLL_INTERVAL = 0.5
DEFAULT_MAX_WORKERS = 2
DEFAULT_TASK_TIMEOUT = 120
DEFAULT_QUEUE_TTL = 300
DEFAULT_NOTIFY_MIN_SECONDS = 25.0
DEFAULT_HEARTBEAT_INTERVAL = 20.0
DEFAULT_PRUNE_INTERVAL = 86400.0
DEFAULT_RETENTION_DAYS = 14
DEFAULT_RETENTION_MIN = 50


def _env_bool(name: str, default: bool = True) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off", "")


@dataclass
class WorkerConfig:
    bus_dir: Path
    poll_interval: float = DEFAULT_POLL_INTERVAL
    max_workers: int = DEFAULT_MAX_WORKERS
    task_timeout: int = DEFAULT_TASK_TIMEOUT
    queue_ttl: int = DEFAULT_QUEUE_TTL
    max_log_bytes: int = output.DEFAULT_MAX_LOG_BYTES
    notify: bool = True
    notify_min_seconds: float = DEFAULT_NOTIFY_MIN_SECONDS
    allow_host_commands: bool = True
    allowed_roots: list[str] = field(default_factory=list)
    skip_shell_probe: bool = False
    heartbeat_interval: float = DEFAULT_HEARTBEAT_INTERVAL
    prune_interval: float = DEFAULT_PRUNE_INTERVAL
    retention_days: int = DEFAULT_RETENTION_DAYS
    retention_min: int = DEFAULT_RETENTION_MIN

    @classmethod
    def from_env(cls) -> "WorkerConfig":
        return cls(
            bus_dir=db.get_bus_dir(),
            poll_interval=max(0.05, float(os.environ.get("AGY_POLL_INTERVAL", str(DEFAULT_POLL_INTERVAL)))),
            max_workers=max(1, int(os.environ.get("AGY_MAX_WORKERS", str(DEFAULT_MAX_WORKERS)))),
            task_timeout=max(1, int(os.environ.get("AGY_TASK_TIMEOUT", str(DEFAULT_TASK_TIMEOUT)))),
            queue_ttl=max(1, int(os.environ.get("AGY_QUEUE_TTL", str(DEFAULT_QUEUE_TTL)))),
            max_log_bytes=max(
                1024,
                int(os.environ.get("AGY_MAX_LOG_BYTES", str(output.DEFAULT_MAX_LOG_BYTES))),
            ),
            notify=_env_bool("AGY_NOTIFY", default=True),
            notify_min_seconds=max(
                0.0,
                float(os.environ.get("AGY_NOTIFY_MIN_SECONDS", str(DEFAULT_NOTIFY_MIN_SECONDS))),
            ),
            allow_host_commands=_env_bool("AGY_ALLOW_HOST_COMMANDS", default=True),
            allowed_roots=env.parse_allowed_roots(os.environ.get("AGY_ALLOWED_ROOTS")),
            skip_shell_probe=_env_bool("AGY_SKIP_SHELL_PROBE", default=False),
            heartbeat_interval=max(
                1.0,
                float(os.environ.get("AGY_HEARTBEAT_INTERVAL", str(DEFAULT_HEARTBEAT_INTERVAL))),
            ),
            retention_days=max(0, int(os.environ.get("AGY_RETENTION_DAYS", str(DEFAULT_RETENTION_DAYS)))),
            retention_min=max(0, int(os.environ.get("AGY_RETENTION_MIN", str(DEFAULT_RETENTION_MIN)))),
        )


def acquire_worker_lock(bus_dir: str | Path | None = None) -> IO[str]:
    """Acquire an exclusive non-blocking flock on worker.lock or raise RuntimeError."""
    lock_path = db.get_worker_lock_path(bus_dir)
    db._ensure_private_dir(lock_path.parent)
    fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    fh = os.fdopen(fd, "r+", encoding="utf-8")
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        fh.close()
        raise RuntimeError(f"Another agy-bus worker already holds lock {lock_path}") from exc
    try:
        os.chmod(lock_path, 0o600)
    except OSError:
        pass
    fh.seek(0)
    fh.truncate()
    fh.write(f"{os.getpid()}\n")
    fh.flush()
    return fh


def release_worker_lock(fh: IO[str] | None) -> None:
    """Release and close the single-instance worker lock file handle."""
    if fh is None:
        return
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    except OSError:
        pass
    try:
        fh.close()
    except OSError:
        pass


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


def _leader_exited_no_reap(proc: subprocess.Popen[bytes]) -> bool:
    """Check whether proc exited; uses non-reaping waitid where available (Linux).

    Note: macOS Python lacks os.waitid and falls back to proc.poll(), which reaps the
    leader; the group itself stays valid while any member lives, though a negligible
    PID-reuse race exists if the entire group already exited before the final killpg.
    """
    if hasattr(os, "waitid"):
        try:
            res = os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG)
            return res is not None
        except ChildProcessError:
            return True
        except OSError:
            pass
    return proc.poll() is not None


def _terminate_process_tree(proc: subprocess.Popen[bytes], grace_seconds: float = 3.0) -> None:
    """Gracefully terminate a process group, escalating unconditionally to SIGKILL before reaping."""
    pgid = proc.pid
    if proc.returncode is not None:
        return
    try:
        try:
            os.killpg(pgid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        except OSError:
            try:
                proc.terminate()
            except OSError:
                pass

        deadline = time.monotonic() + grace_seconds
        while not _leader_exited_no_reap(proc) and time.monotonic() < deadline:
            time.sleep(0.05)

        # Unconditionally SIGKILL the process group while the leader PID is still unreaped
        # (prevents PID/pgid reuse and kills any TERM-ignoring grandchildren).
        try:
            os.killpg(pgid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        except OSError:
            try:
                proc.kill()
            except OSError:
                pass
    except Exception as exc:
        logger.debug("Process termination error for pid=%s: %s", pgid, exc)


def _cleanup_lingering_process_group(pgid: int, grace_seconds: float = 0.5) -> bool:
    """Terminate any lingering child processes left in pgid after leader exits; 0ms no-op when empty."""
    if pgid <= 0:
        return False
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    except OSError:
        return False

    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        return False
    except OSError:
        pass

    deadline = time.monotonic() + max(0.05, grace_seconds)
    while time.monotonic() < deadline:
        try:
            os.killpg(pgid, 0)
        except ProcessLookupError:
            return True
        except OSError:
            break
        time.sleep(0.025)

    try:
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except OSError:
        pass
    return True


def send_notification(title: str, message: str) -> None:
    """Send a macOS desktop notification via osascript; never raises."""
    if sys.platform != "darwin":
        return
    try:
        safe_title = title.replace("\\", "\\\\").replace('"', '\\"')
        safe_msg = message.replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")[:180]
        script = f'display notification "{safe_msg}" with title "{safe_title}"'
        subprocess.run(
            ["/usr/bin/osascript", "-e", script],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except Exception as exc:
        logger.debug("Desktop notification skipped/failed: %s", exc)


class HostCommandWorker:
    """Single-instance host command worker with per-workspace mutual exclusion."""

    def __init__(self, config: WorkerConfig | None = None) -> None:
        self.config = config or WorkerConfig.from_env()
        self._lock = threading.Lock()
        self._busy_workspaces: set[str] = set()
        self._active_futures: set[Future[None]] = set()
        self._shutdown = threading.Event()
        self._wake = threading.Event()
        self._last_activity = float("-inf")
        self._started_at = db.utc_now_iso()
        self._last_heartbeat_ts = 0.0
        self._last_prune_ts = 0.0
        self._exec_env: dict[str, str] = env.build_execution_env()
        self._env_meta: dict[str, Any] = {
            "shell": env.get_login_shell(),
            "env_source": "base",
            "env_degraded": False,
            "env_degraded_reason": None,
            "env_refreshed_at": self._started_at,
        }
        self._worker_lock_fh: IO[str] | None = None

    def stop(self) -> None:
        """Signal the polling loop to stop claiming new tasks."""
        self._shutdown.set()
        self._wake.set()

    def _poll_delay(self) -> float:
        with self._lock:
            if len(self._active_futures) >= self.config.max_workers:
                return min(0.5, self.config.poll_interval)
            idle = time.monotonic() - self._last_activity
        for threshold, delay in ((5.0, 0.05), (30.0, 0.1), (300.0, 0.25)):
            if idle <= threshold:
                return min(delay, self.config.poll_interval)
        return min(0.5, self.config.poll_interval)

    def _refresh_env(self) -> None:
        shell = env.get_login_shell()
        if self.config.skip_shell_probe:
            probed: dict[str, str] = {}
            degraded = False
            reason: str | None = None
            env_source = "base"
        else:
            probed, degraded, reason = env.probe_login_shell_env(shell=shell)
            env_source = "base_fallback" if degraded else "login_shell"

        self._exec_env = env.build_execution_env(probed_env=probed)
        self._env_meta = {
            "shell": shell,
            "env_source": env_source,
            "env_degraded": degraded,
            "env_degraded_reason": reason,
            "env_refreshed_at": db.utc_now_iso(),
        }
        if degraded:
            logger.warning("Login shell env probe degraded to base PATH (%s).", reason)
        self._write_host_state(force=True)

    def _write_host_state(self, force: bool = False) -> None:
        now_mono = time.monotonic()
        if not force and (now_mono - self._last_heartbeat_ts < self.config.heartbeat_interval):
            return
        with self._lock:
            active_tasks = len(self._busy_workspaces)
            meta = dict(self._env_meta)
            exec_path = self._exec_env.get("PATH", "")

        try:
            quarantined = db.list_quarantined_workspaces(bus_dir=self.config.bus_dir)
        except Exception:
            quarantined = []

        payload: dict[str, Any] = {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "worker_started_at": self._started_at,
            "heartbeat_at": db.utc_now_iso(),
            "platform": platform.system(),
            "max_workers": self.config.max_workers,
            "default_task_timeout": self.config.task_timeout,
            "queue_ttl": self.config.queue_ttl,
            "max_log_bytes": self.config.max_log_bytes,
            "allow_host_commands": self.config.allow_host_commands,
            "allowed_roots": list(self.config.allowed_roots),
            "active_tasks": active_tasks,
            "quarantined_workspaces": quarantined,
            "path": exec_path,
            **meta,
        }
        try:
            db.write_host_state(payload, bus_dir=self.config.bus_dir)
            self._last_heartbeat_ts = now_mono
        except Exception as exc:
            logger.debug("Failed to write host_state.json: %s", exc)

    def _check_env_refresh_marker(self) -> None:
        marker = db.get_env_refresh_marker_path(self.config.bus_dir)
        if not marker.is_file():
            return
        try:
            marker.unlink(missing_ok=True)
        except OSError:
            pass
        logger.info("Refreshing host shell environment (refresh_env.request detected).")
        self._refresh_env()

    def _prune_if_needed(self) -> None:
        now_mono = time.monotonic()
        if now_mono - self._last_prune_ts < self.config.prune_interval:
            return
        self._last_prune_ts = now_mono
        try:
            res = db.prune_tasks(
                keep_days=self.config.retention_days,
                keep_min=self.config.retention_min,
                bus_dir=self.config.bus_dir,
            )
            if res["deleted_tasks"] > 0:
                logger.info(
                    "Auto-pruned %d old task(s) and %d log file(s) (%d bytes).",
                    res["deleted_tasks"],
                    res["deleted_logs"],
                    res["freed_bytes"],
                )
        except Exception as exc:
            logger.debug("Auto-prune skipped/failed: %s", exc)

    def _sync_pending_workspace_keys(self) -> None:
        pending = db.list_pending_shell_cwds(self.config.bus_dir, only_unresolved=True)
        if not pending:
            return
        resolved_cache: dict[str, str] = {}
        updates: dict[str, str] = {}
        env_path = self._exec_env.get("PATH")
        for task_id, cwd, _existing_key in pending:
            if cwd not in resolved_cache:
                resolved_cache[cwd] = env.resolve_workspace_key(cwd, env_path=env_path)
            updates[task_id] = resolved_cache[cwd]
        if updates:
            db.update_task_workspace_keys(updates, bus_dir=self.config.bus_dir)

    def _drain_stream(
        self,
        proc: subprocess.Popen[bytes],
        writer: output.BoundedLogWriter,
        stop_reading: threading.Event,
    ) -> None:
        stdout = proc.stdout
        if stdout is None:
            return
        try:
            fd = stdout.fileno()
            drain_deadline: float | None = None
            while True:
                finishing = stop_reading.is_set()
                if finishing:
                    if drain_deadline is None:
                        drain_deadline = time.monotonic() + 0.5
                    remaining = drain_deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    wait_timeout = min(0.02, remaining)
                else:
                    wait_timeout = 0.05
                try:
                    ready, _, _ = select.select([fd], [], [], wait_timeout)
                except (ValueError, OSError):
                    break
                if not ready:
                    if finishing:
                        break
                    continue
                try:
                    chunk = os.read(fd, 65536)
                except InterruptedError:
                    continue
                except OSError as exc:
                    if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                        if finishing:
                            break
                        continue
                    break
                if not chunk:
                    break
                writer.write_bytes(chunk)
        finally:
            try:
                stdout.close()
            except OSError:
                pass

    def execute_task(self, task: dict[str, Any]) -> None:
        """Execute a single claimed shell task with bounded logging and safe termination."""
        task_id = task["id"]
        cwd = task["cwd"]
        ws_key = db.canonicalize_cwd(task.get("workspace_key") or cwd)
        command = task.get("prompt", "")
        effective_timeout = (
            int(task["timeout_seconds"]) if task.get("timeout_seconds") else self.config.task_timeout
        )

        status = "failed"
        exit_code: int | None = None
        note: str | None = None
        summary = ""
        truncated = False
        evidence: dict[str, Any] | None = None
        writer: output.BoundedLogWriter | None = None
        exec_elapsed = 0.0
        spawned = False
        proc: subprocess.Popen[bytes] | None = None
        stop_reading: threading.Event | None = None
        reader: threading.Thread | None = None
        terminated_tree = False

        try:
            if not db.validate_task_id(task_id):
                note = f"Refusing task with invalid task_id: {task_id!r}"
                exit_code = -4
                summary = note
                return

            log_path = db.derive_log_path(task_id, self.config.bus_dir)
            writer = output.BoundedLogWriter(
                task_id=task_id,
                log_path=log_path,
                cwd=cwd,
                workspace_key=ws_key,
                command=command,
                max_log_bytes=self.config.max_log_bytes,
            )

            kind = task.get("kind") or ""
            expires_dt, expiry_err = db.effective_queue_expiry(
                task.get("created_at"),
                task.get("queue_expires_at"),
                self.config.queue_ttl,
            )
            if kind != "shell":
                exit_code = -4
                note = "Rejected legacy non-shell task: agy-bus v2.0 removed non-shell execution."
            elif not self.config.allow_host_commands:
                exit_code = -3
                note = (
                    "Host shell commands are disabled on the Worker (AGY_ALLOW_HOST_COMMANDS=0). "
                    "Unset it or set AGY_ALLOW_HOST_COMMANDS=1 to allow execution."
                )
            elif not Path(cwd).is_dir():
                exit_code = -2
                note = f"Working directory does not exist: {cwd}"
            elif not env.is_cwd_allowed(cwd, self.config.allowed_roots):
                exit_code = -3
                note = f"Working directory is outside AGY_ALLOWED_ROOTS: {cwd}"
            elif db.is_cancel_requested(task_id, bus_dir=self.config.bus_dir):
                status = "cancelled"
                exit_code = -15
                note = "Command cancelled by user before process launch."
            elif expiry_err is not None or (expires_dt is not None and datetime.now(timezone.utc) > expires_dt):
                status = "cancelled"
                exit_code = -15
                note = expiry_err or "Queued command expired before execution."
            else:
                shell_cmd = env.build_shell_command(command)
                logger.info("Starting task %s in %s (timeout=%ds)", task_id, cwd, effective_timeout)
                proc = subprocess.Popen(
                    shell_cmd,
                    cwd=cwd,
                    env=self._exec_env,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    bufsize=0,
                    start_new_session=True,
                )
                spawned = True
                start_mono = time.monotonic()
                db.set_task_pid(task_id, proc.pid, bus_dir=self.config.bus_dir)

                stop_reading = threading.Event()
                reader = threading.Thread(
                    target=self._drain_stream,
                    args=(proc, writer, stop_reading),
                    daemon=True,
                )
                reader.start()

                cancelled_by_user = False
                timed_out = False
                while proc.poll() is None:
                    if db.is_cancel_requested(task_id, bus_dir=self.config.bus_dir):
                        cancelled_by_user = True
                        _terminate_process_tree(proc)
                        terminated_tree = True
                        break
                    if time.monotonic() - start_mono >= effective_timeout:
                        timed_out = True
                        _terminate_process_tree(proc)
                        terminated_tree = True
                        break
                    time.sleep(0.1)

                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    _terminate_process_tree(proc, grace_seconds=0.5)
                    terminated_tree = True
                    try:
                        proc.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        pass

                exec_elapsed = time.monotonic() - start_mono

                if cancelled_by_user:
                    status = "cancelled"
                    exit_code = proc.returncode if proc.returncode is not None else -15
                    note = "Command cancelled by user while running."
                elif timed_out:
                    status = "timed_out"
                    exit_code = 124
                    note = f"Command timed out after {effective_timeout}s."
                else:
                    exit_code = proc.returncode
                    status = "done" if exit_code == 0 else "failed"
        except Exception as exc:
            exit_code = -1
            note = f"Failed to execute command: {exc}"
        finally:
            if proc is not None:
                # Unified lifecycle guard: guarantee no unmanaged leader or lingering background
                # child survives in this task's process group across normal exit, cancel, timeout,
                # or internal post-Popen exceptions (e.g., DB failure during set_task_pid).
                if proc.poll() is None:
                    _terminate_process_tree(proc, grace_seconds=0.5)
                    terminated_tree = True
                    try:
                        proc.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        pass
                elif not terminated_tree:
                    cleaned = _cleanup_lingering_process_group(proc.pid, grace_seconds=0.5)
                    if cleaned:
                        logger.warning(
                            "Cleaned up lingering background child process(es) in pgid=%s after task %s exited.",
                            proc.pid,
                            task_id,
                        )
                        lingering_note = "Cleaned up lingering background child process(es) in task process group."
                        note = f"{note} {lingering_note}".strip() if note else lingering_note

                if stop_reading is not None:
                    stop_reading.set()
                if reader is not None and reader.is_alive():
                    reader.join(timeout=0.5)
                if proc.stdout is not None:
                    try:
                        proc.stdout.close()
                    except OSError:
                        pass

            if writer is not None:
                writer.finalize(status=status, exit_code=exit_code, note=note)
                reason = note or (f"Command exited with code {exit_code}." if exit_code else "")
                summary, truncated, evidence = writer.build_summary(
                    status=status,
                    exit_code=exit_code,
                    reason=reason,
                )
                output_lines = writer.output_lines
                log_bytes = writer.log_bytes
                log_capped = writer.log_capped
                readable_lines = writer.persisted_lines()
            else:
                output_lines = None
                log_bytes = None
                log_capped = False
                readable_lines = None
                summary = summary or note or "Task failed before log initialization."

            try:
                db.complete_task(
                    task_id=task_id,
                    status=status,
                    exit_code=exit_code,
                    summary=summary,
                    output_lines=output_lines,
                    log_bytes=log_bytes,
                    log_capped=log_capped,
                    readable_lines=readable_lines,
                    truncated=truncated,
                    evidence=evidence,
                    bus_dir=self.config.bus_dir,
                )
            except Exception as exc:
                logger.exception("Failed persisting completion for %s: %s", task_id, exc)
            finally:
                with self._lock:
                    self._busy_workspaces.discard(ws_key)
                self._write_host_state(force=True)

            logger.info("Finished task %s -> status=%s exit_code=%s", task_id, status, exit_code)

            if (
                spawned
                and self.config.notify
                and self.config.notify_min_seconds > 0
                and exec_elapsed >= self.config.notify_min_seconds
            ):
                send_notification(
                    title=f"agy-bus: {status}",
                    message=f"{task_id} ({Path(cwd).name}) exit={exit_code}",
                )

    def _poll_and_dispatch(self, executor: ThreadPoolExecutor) -> int:
        dispatched = 0
        while not self._shutdown.is_set():
            with self._lock:
                if len(self._active_futures) >= self.config.max_workers:
                    break
                busy_snapshot = set(self._busy_workspaces)

            task = db.claim_next_task(
                busy_workspaces=busy_snapshot,
                default_ttl_seconds=self.config.queue_ttl,
                bus_dir=self.config.bus_dir,
            )
            if task is None:
                break

            ws_key = db.canonicalize_cwd(task.get("workspace_key") or task["cwd"])
            with self._lock:
                self._busy_workspaces.add(ws_key)

            fut = executor.submit(self.execute_task, task)
            with self._lock:
                self._active_futures.add(fut)
                self._last_activity = time.monotonic()

            def _on_done(done_fut: Future[None]) -> None:
                with self._lock:
                    self._active_futures.discard(done_fut)
                    self._last_activity = time.monotonic()
                self._wake.set()
                exc = done_fut.exception()
                if exc is not None:
                    logger.error("Unhandled exception in worker thread: %s", exc)

            fut.add_done_callback(_on_done)
            dispatched += 1

        if dispatched:
            self._write_host_state(force=True)
        return dispatched

    def run_forever(self) -> None:
        """Acquire worker.lock, recover stale tasks, probe env, and poll until shutdown."""
        self._worker_lock_fh = acquire_worker_lock(self.config.bus_dir)
        try:
            db.init_db(self.config.bus_dir)
            try:
                recovered = db.recover_stale_tasks(bus_dir=self.config.bus_dir)
                for item in recovered:
                    logger.warning(
                        "Recovered stale running task %s as 'interrupted' (pgid_alive=%s, pid=%s, quarantined=%s).",
                        item["task_id"],
                        item["pgid_alive"],
                        item["pid"],
                        item.get("quarantined", False),
                    )
            except Exception as exc:
                logger.exception("Failed recovering stale tasks during startup: %s", exc)

            try:
                released = db.refresh_quarantined_workspaces(bus_dir=self.config.bus_dir)
                for item in released:
                    logger.info(
                        "Released quarantined workspace %s (former task=%s, pgid=%s exited).",
                        item["workspace_key"],
                        item["task_id"],
                        item["pgid"],
                    )
            except Exception as exc:
                logger.exception("Failed refreshing workspace quarantine during startup: %s", exc)

            rejected = db.reject_legacy_tasks(bus_dir=self.config.bus_dir)
            if rejected:
                logger.warning("Rejected %d legacy pending non-shell task(s).", rejected)

            expired = db.expire_queued_tasks(
                default_ttl_seconds=self.config.queue_ttl,
                bus_dir=self.config.bus_dir,
            )
            if expired:
                logger.info("Expired %d stale queued command(s).", expired)

            self._refresh_env()
            self._prune_if_needed()

            logger.info(
                "Worker started (version=%s, bus_dir=%s, max_workers=%d, poll=%.2fs, timeout=%ds, queue_ttl=%ds, env_source=%s, env_degraded=%s, notify=%s, notify_min=%.1fs)",
                __version__,
                self.config.bus_dir,
                self.config.max_workers,
                self.config.poll_interval,
                self.config.task_timeout,
                self.config.queue_ttl,
                self._env_meta["env_source"],
                self._env_meta["env_degraded"],
                self.config.notify,
                self.config.notify_min_seconds,
            )

            with ThreadPoolExecutor(
                max_workers=self.config.max_workers,
                thread_name_prefix="agy-bus-worker",
            ) as executor:
                while not self._shutdown.is_set():
                    self._check_env_refresh_marker()
                    self._write_host_state(force=False)
                    self._prune_if_needed()
                    self._wake.clear()
                    try:
                        released = db.refresh_quarantined_workspaces(bus_dir=self.config.bus_dir)
                        if released:
                            for item in released:
                                logger.info(
                                    "Released quarantined workspace %s (former task=%s, pgid=%s exited).",
                                    item["workspace_key"],
                                    item["task_id"],
                                    item["pgid"],
                                )
                            self._write_host_state(force=True)
                        db.expire_queued_tasks(
                            default_ttl_seconds=self.config.queue_ttl,
                            bus_dir=self.config.bus_dir,
                        )
                        db.reject_legacy_tasks(bus_dir=self.config.bus_dir)
                        self._sync_pending_workspace_keys()
                        dispatched = self._poll_and_dispatch(executor)
                        delay = min(0.05, self.config.poll_interval) if dispatched else self._poll_delay()
                    except Exception as exc:
                        logger.exception("Error in worker poll loop: %s", exc)
                        delay = min(0.5, self.config.poll_interval)
                    if not self._shutdown.is_set():
                        self._wake.wait(timeout=delay)

                logger.info("Shutdown requested; waiting for in-flight tasks to finish...")
            logger.info("Worker stopped cleanly.")
        finally:
            release_worker_lock(self._worker_lock_fh)
            self._worker_lock_fh = None


def main() -> None:
    """CLI entry point for the single-instance background worker."""
    _configure_logging()
    worker = HostCommandWorker()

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
    try:
        worker.run_forever()
    except RuntimeError as exc:
        logger.error("%s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
