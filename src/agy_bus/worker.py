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
import sqlite3
import stat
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
DEFAULT_MAX_WORKSPACE_PROBES_PER_TICK = 16
DEFAULT_TASK_TIMEOUT = 120
DEFAULT_QUEUE_TTL = 300
DEFAULT_NOTIFY_MIN_SECONDS = 25.0
DEFAULT_HEARTBEAT_INTERVAL = 20.0
DEFAULT_PRUNE_INTERVAL = 86400.0
DEFAULT_RETENTION_DAYS = 14
DEFAULT_RETENTION_MIN = 50
COMPLETE_RETRY_BUSY_TIMEOUT_MS = 1500
COMPLETE_RETRY_DELAYS: tuple[float, ...] = (0.1, 0.25)
FLUSH_RETRY_BUSY_TIMEOUT_MS = 500
FLUSH_BACKOFF_INITIAL_SECONDS = 0.25
FLUSH_BACKOFF_MAX_SECONDS = 10.0
HOST_STATE_ERROR_LOG_INTERVAL = 30.0
DEFAULT_SHUTDOWN_FLUSH_TIMEOUT = 5.0
SHUTDOWN_FLUSH_INTERVAL = 0.15
POLL_LOOP_BUSY_TIMEOUT_MS = 1000
_RECOVERABLE_PERSISTENCE_ERRORS = (sqlite3.OperationalError, OSError)


def _env_bool(name: str, default: bool = True) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off", "")


def _env_positive_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None:
        return default
    cleaned = raw.strip()
    if not cleaned:
        logger.warning("Invalid %s=%r (empty); falling back to default %d.", name, raw, default)
        return default
    try:
        return max(1, int(cleaned))
    except ValueError:
        logger.warning("Invalid %s=%r (expected integer); falling back to default %d.", name, raw, default)
        return default


@dataclass
class WorkerConfig:
    bus_dir: Path
    poll_interval: float = DEFAULT_POLL_INTERVAL
    max_workers: int = DEFAULT_MAX_WORKERS
    max_workspace_probes_per_tick: int = DEFAULT_MAX_WORKSPACE_PROBES_PER_TICK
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
    shutdown_flush_timeout: float = DEFAULT_SHUTDOWN_FLUSH_TIMEOUT

    @classmethod
    def from_env(cls) -> "WorkerConfig":
        return cls(
            bus_dir=db.get_bus_dir(),
            poll_interval=max(0.05, float(os.environ.get("AGY_POLL_INTERVAL", str(DEFAULT_POLL_INTERVAL)))),
            max_workers=max(1, int(os.environ.get("AGY_MAX_WORKERS", str(DEFAULT_MAX_WORKERS)))),
            max_workspace_probes_per_tick=_env_positive_int(
                "AGY_MAX_WORKSPACE_PROBES_PER_TICK",
                DEFAULT_MAX_WORKSPACE_PROBES_PER_TICK,
            ),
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
        self._host_state_lock = threading.Lock()
        self._busy_workspaces: set[str] = set()
        self._conservative_pending_tasks: set[str] = set()
        self._conservative_running_workspaces: dict[str, set[str]] = {}
        self._quarantine_probe_cache: dict[str, env.WorkspaceProbeResult] = {}
        self._quarantine_conservative_workspaces: set[str] = set()
        self._quarantine_extra_busy_workspaces: set[str] = set()
        self._running_task_ids: set[str] = set()
        self._active_futures: set[Future[None]] = set()
        self._pending_completions: dict[str, dict[str, Any]] = {}
        self._host_state_write_failures = 0
        self._last_host_state_error_log_ts: float | None = None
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

    def _has_pending_completions(self) -> bool:
        with self._lock:
            return bool(self._pending_completions)

    def _poll_delay(self) -> float:
        with self._lock:
            if self._pending_completions:
                return min(0.25, self.config.poll_interval)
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
        with self._lock:
            self._quarantine_probe_cache.clear()
        self._write_host_state(force=True)

    def _write_host_state(self, force: bool = False) -> None:
        # Serialize snapshot capture + atomic write + failure counter updates so an
        # older degraded=True snapshot can never land after a newer degraded=False write.
        # Lock order is strictly _host_state_lock -> _lock (never hold _lock during I/O).
        with self._host_state_lock:
            now_mono = time.monotonic()
            if not force and (now_mono - self._last_heartbeat_ts < self.config.heartbeat_interval):
                return
            with self._lock:
                active_tasks = len(self._running_task_ids)
                pending_count = len(self._pending_completions)
                last_persistence_error: str | None = None
                if pending_count > 0:
                    last_persistence_error = next(
                        (
                            str(entry.get("last_error"))
                            for entry in reversed(list(self._pending_completions.values()))
                            if entry.get("last_error")
                        ),
                        "persistence_error",
                    )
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
                "degraded": pending_count > 0,
                "pending_completions": pending_count,
                "quarantined_workspaces": quarantined,
                "path": exec_path,
                **meta,
            }
            if pending_count > 0 and last_persistence_error is not None:
                payload["last_persistence_error"] = last_persistence_error
            try:
                db.write_host_state(payload, bus_dir=self.config.bus_dir)
                self._last_heartbeat_ts = now_mono
                with self._lock:
                    prev_failures = self._host_state_write_failures
                    self._host_state_write_failures = 0
                    self._last_host_state_error_log_ts = None
                if prev_failures > 0:
                    logger.info(
                        "Recovered host_state.json writes after %d consecutive failure(s).",
                        prev_failures,
                    )
            except Exception as exc:
                with self._lock:
                    self._host_state_write_failures += 1
                    failures = self._host_state_write_failures
                    should_log_error = (
                        self._last_host_state_error_log_ts is None
                        or (now_mono - self._last_host_state_error_log_ts) >= HOST_STATE_ERROR_LOG_INTERVAL
                    )
                    if should_log_error:
                        self._last_host_state_error_log_ts = now_mono
                if should_log_error:
                    logger.error(
                        "Failed to write host_state.json (consecutive_failures=%d): %s",
                        failures,
                        exc,
                    )
                else:
                    logger.debug(
                        "Failed to write host_state.json (suppressed, consecutive_failures=%d): %s",
                        failures,
                        exc,
                    )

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

    def _release_workspace_locked(self, ws_key: str, task_id: str) -> None:
        """Release workspace mutex and conservative running mark (caller must hold self._lock)."""
        self._busy_workspaces.discard(ws_key)
        cons_tids = self._conservative_running_workspaces.get(ws_key)
        if cons_tids is not None:
            cons_tids.discard(task_id)
            if not cons_tids:
                self._conservative_running_workspaces.pop(ws_key, None)

    def _sync_quarantine_workspace_probes(self) -> bool:
        """Probe active quarantined workspaces (cached by key) to preserve conservative/root exclusion.

        Returns True when additional unprobed quarantined workspaces remain for the next poll tick.
        """
        quarantined = db.list_quarantined_workspaces(bus_dir=self.config.bus_dir)
        active_keys: set[str] = set()
        for item in quarantined:
            raw_ws = item.get("workspace_key")
            if not isinstance(raw_ws, str) or not raw_ws.strip():
                continue
            try:
                active_keys.add(db.canonicalize_cwd(raw_ws))
            except (OSError, ValueError):
                active_keys.add(raw_ws.strip())

        if not active_keys:
            with self._lock:
                self._quarantine_probe_cache.clear()
                self._quarantine_conservative_workspaces.clear()
                self._quarantine_extra_busy_workspaces.clear()
            return False

        with self._lock:
            cached: dict[str, env.WorkspaceProbeResult] = {
                k: v for k, v in self._quarantine_probe_cache.items() if k in active_keys
            }
            cache_keys_match = set(self._quarantine_probe_cache.keys()) == active_keys

        to_probe = [k for k in sorted(active_keys) if k not in cached]
        if not to_probe and cache_keys_match:
            return False

        probe_budget = max(1, int(self.config.max_workspace_probes_per_tick))
        deferred = len(to_probe) > probe_budget
        env_path = self._exec_env.get("PATH")
        for q_ws in to_probe[:probe_budget]:
            probe_res = env.probe_workspace_key(q_ws, env_path=env_path)
            cached[q_ws] = probe_res
            if probe_res.status == "probe_failed":
                logger.warning(
                    "Git workspace probe failed for quarantined workspace=%s (%s); "
                    "holding conservative ancestor/descendant exclusion.",
                    q_ws,
                    probe_res.reason or "unknown",
                )

        cons_ws: set[str] = set()
        extra_busy: set[str] = set()
        for q_ws in active_keys:
            probe_res = cached.get(q_ws)
            # Fail safe: hold conservative exclusion until an entry finishes probing or if probing fails.
            if probe_res is None or probe_res.status == "probe_failed":
                cons_ws.add(q_ws)
            elif probe_res.status == "not_git":
                try:
                    exists_dir = stat.S_ISDIR(os.stat(q_ws).st_mode)
                except (OSError, ValueError):
                    exists_dir = False
                if not exists_dir:
                    cons_ws.add(q_ws)
            elif probe_res.status == "git_root":
                try:
                    resolved_root = db.canonicalize_cwd(probe_res.workspace_key)
                except (OSError, ValueError):
                    cons_ws.add(q_ws)
                else:
                    if resolved_root != q_ws:
                        extra_busy.add(resolved_root)

        with self._lock:
            self._quarantine_probe_cache = cached
            self._quarantine_conservative_workspaces = cons_ws
            self._quarantine_extra_busy_workspaces = extra_busy
            if deferred:
                self._last_activity = time.monotonic()
        return deferred

    def _sync_pending_workspace_keys(self) -> bool:
        """Resolve unresolved pending shell workspace keys within the per-tick probe budget.

        Returns True when additional unresolved unique cwds remain for the next poll tick.
        """
        all_pending = db.list_pending_shell_cwds(self.config.bus_dir, only_unresolved=False)
        all_pending_ids = {task_id for task_id, _cwd, _key in all_pending}
        with self._lock:
            self._conservative_pending_tasks.intersection_update(all_pending_ids)
        unresolved = [(task_id, cwd) for task_id, cwd, existing_key in all_pending if not existing_key]
        if not unresolved:
            return False

        probe_budget = max(1, int(self.config.max_workspace_probes_per_tick))
        resolved_cache: dict[str, env.WorkspaceProbeResult] = {}
        updates: dict[str, str] = {}
        failed_tids: set[str] = set()
        succeeded_tids: set[str] = set()
        deferred = False
        env_path = self._exec_env.get("PATH")
        for task_id, cwd in unresolved:
            if cwd not in resolved_cache:
                if len(resolved_cache) >= probe_budget:
                    deferred = True
                    continue
                probe_res = env.probe_workspace_key(cwd, env_path=env_path)
                resolved_cache[cwd] = probe_res
                if probe_res.status == "probe_failed":
                    logger.warning(
                        "Git workspace probe failed for cwd=%s (%s); "
                        "falling back to workspace_key=%s with conservative ancestor/descendant serialization.",
                        cwd,
                        probe_res.reason or "unknown",
                        probe_res.workspace_key,
                    )
            probe_res = resolved_cache[cwd]
            updates[task_id] = probe_res.workspace_key
            if probe_res.status == "probe_failed":
                failed_tids.add(task_id)
            else:
                succeeded_tids.add(task_id)

        if updates:
            db.update_task_workspace_keys(updates, bus_dir=self.config.bus_dir)
        with self._lock:
            self._conservative_pending_tasks.intersection_update(all_pending_ids)
            self._conservative_pending_tasks.update(failed_tids)
            self._conservative_pending_tasks.difference_update(succeeded_tids)
            if deferred:
                self._last_activity = time.monotonic()
        return deferred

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

    def _maybe_notify(
        self,
        *,
        task_id: str,
        cwd: str,
        status: str,
        exit_code: int | None,
        spawned: bool,
        exec_elapsed: float,
    ) -> None:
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

    def _handle_unrecoverable_completion_error(
        self,
        *,
        task_id: str,
        ws_key: str,
        exc: BaseException,
        context: str,
        from_pending: bool = False,
    ) -> None:
        """Attempt a minimal fallback failed terminal write on deterministic/unrecoverable errors."""
        fallback_summary = f"Failed persisting task completion ({type(exc).__name__}): {exc}"[:500]
        fallback_outcome: str | None = None
        fallback_exc: BaseException | None = None
        try:
            with db.db_busy_timeout(COMPLETE_RETRY_BUSY_TIMEOUT_MS):
                fallback_outcome = db.complete_task(
                    task_id=task_id,
                    status="failed",
                    exit_code=-1,
                    summary=fallback_summary,
                    output_lines=None,
                    log_bytes=None,
                    log_capped=False,
                    readable_lines=None,
                    truncated=False,
                    evidence=None,
                    bus_dir=self.config.bus_dir,
                )
        except Exception as f_exc:
            fallback_exc = f_exc

        with self._lock:
            if from_pending:
                self._pending_completions.pop(task_id, None)
            self._running_task_ids.discard(task_id)
            self._release_workspace_locked(ws_key, task_id)

        if fallback_exc is None and fallback_outcome in ("committed", "already_committed"):
            logger.error(
                "Unrecoverable error %s completion for task %s (%s: %s); "
                "wrote fallback failed terminal state (%s) and released workspace %s without notification.",
                context,
                task_id,
                type(exc).__name__,
                exc,
                fallback_outcome,
                ws_key,
            )
        elif fallback_exc is None:
            logger.error(
                "Unrecoverable error %s completion for task %s (%s: %s); "
                "fallback failed write returned %s (DB row may not be running); "
                "released in-memory slot for workspace %s without notification.",
                context,
                task_id,
                type(exc).__name__,
                exc,
                fallback_outcome,
                ws_key,
            )
        else:
            logger.error(
                "Unrecoverable error %s completion for task %s (%s: %s); "
                "fallback failed write also failed (%s: %s) — DB row may remain 'running' "
                "until Worker restart recovery; released in-memory slot for workspace %s without notification.",
                context,
                task_id,
                type(exc).__name__,
                exc,
                type(fallback_exc).__name__,
                fallback_exc,
                ws_key,
            )

    def _flush_pending_completions(
        self,
        force: bool = False,
        deadline: float | None = None,
    ) -> int:
        """Retry persisting buffered terminal states with bounded backoff and optional deadline."""
        now_mono = time.monotonic()
        with self._lock:
            if not self._pending_completions:
                return 0
            due = [
                (tid, dict(entry))
                for tid, entry in self._pending_completions.items()
                if force or now_mono >= float(entry["next_retry_at"])
            ]
        if not due:
            return 0

        resolved = 0
        state_changed = False
        notifications: list[dict[str, Any]] = []
        initial_attempts = len(COMPLETE_RETRY_DELAYS) + 1

        for task_id, entry in due:
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                timeout_ms = min(FLUSH_RETRY_BUSY_TIMEOUT_MS, max(50, int(remaining * 1000)))
            else:
                timeout_ms = FLUSH_RETRY_BUSY_TIMEOUT_MS

            ws_key = entry["ws_key"]
            cwd = entry["cwd"]
            complete_kwargs = entry["complete_kwargs"]
            status = complete_kwargs["status"]
            exit_code = complete_kwargs["exit_code"]
            attempts = int(entry["attempts"]) + 1
            try:
                with db.db_busy_timeout(timeout_ms):
                    outcome = db.complete_task(**complete_kwargs)
            except _RECOVERABLE_PERSISTENCE_ERRORS as exc:
                flush_step = max(0, attempts - initial_attempts)
                backoff = min(
                    FLUSH_BACKOFF_MAX_SECONDS,
                    FLUSH_BACKOFF_INITIAL_SECONDS * (2 ** min(flush_step, 6)),
                )
                with self._lock:
                    current = self._pending_completions.get(task_id)
                    if current is not None:
                        current["attempts"] = attempts
                        current["next_retry_at"] = time.monotonic() + backoff
                        current["last_error"] = str(exc)
                state_changed = True
                logger.warning(
                    "Pending completion retry #%d failed for task %s (next retry in %.2fs): %s",
                    attempts,
                    task_id,
                    backoff,
                    exc,
                )
                if isinstance(exc, sqlite3.OperationalError):
                    msg = str(exc).lower()
                    if "locked" in msg or "busy" in msg:
                        # SQLite write locks are database-wide; abort this sweep instead of
                        # serially waiting N * timeout_ms across all buffered completions.
                        break
            except Exception as exc:
                # Deterministic DB errors (ProgrammingError/IntegrityError/InterfaceError),
                # ValueError/TypeError, or unexpected bugs must never stall the queue forever.
                self._handle_unrecoverable_completion_error(
                    task_id=task_id,
                    ws_key=ws_key,
                    exc=exc,
                    context="flushing",
                    from_pending=True,
                )
                resolved += 1
                state_changed = True
            else:
                with self._lock:
                    self._pending_completions.pop(task_id, None)
                    self._release_workspace_locked(ws_key, task_id)
                resolved += 1
                state_changed = True
                if outcome in ("committed", "already_committed"):
                    logger.info(
                        "Recovered pending completion for task %s -> status=%s exit_code=%s "
                        "(persist=%s, attempts=%d)",
                        task_id,
                        status,
                        exit_code,
                        outcome,
                        attempts,
                    )
                    notifications.append(
                        {
                            "task_id": task_id,
                            "cwd": cwd,
                            "status": status,
                            "exit_code": exit_code,
                            "spawned": bool(entry["spawned"]),
                            "exec_elapsed": float(entry["exec_elapsed"]),
                        }
                    )
                else:
                    logger.error(
                        "Pending completion %s for task %s (status=%s exit_code=%s); "
                        "releasing workspace %s without notification.",
                        outcome,
                        task_id,
                        status,
                        exit_code,
                        ws_key,
                    )

        if state_changed:
            self._write_host_state(force=True)
        for item in notifications:
            self._maybe_notify(**item)
        return resolved

    def _persist_completion(
        self,
        *,
        task_id: str,
        ws_key: str,
        cwd: str,
        complete_kwargs: dict[str, Any],
        spawned: bool,
        exec_elapsed: float,
    ) -> None:
        """Persist terminal state with bounded retries; buffer in memory and hold workspace on transient errors."""
        status = complete_kwargs["status"]
        exit_code = complete_kwargs["exit_code"]
        max_attempts = len(COMPLETE_RETRY_DELAYS) + 1
        last_recoverable_exc: BaseException | None = None
        outcome: str | None = None

        for attempt in range(1, max_attempts + 1):
            try:
                with db.db_busy_timeout(COMPLETE_RETRY_BUSY_TIMEOUT_MS):
                    outcome = db.complete_task(**complete_kwargs)
                break
            except _RECOVERABLE_PERSISTENCE_ERRORS as exc:
                last_recoverable_exc = exc
                if attempt < max_attempts:
                    time.sleep(COMPLETE_RETRY_DELAYS[attempt - 1])
            except Exception as exc:
                self._handle_unrecoverable_completion_error(
                    task_id=task_id,
                    ws_key=ws_key,
                    exc=exc,
                    context="persisting",
                    from_pending=False,
                )
                self._write_host_state(force=True)
                return

        if last_recoverable_exc is not None and outcome is None:
            # Keep ws_key reserved in _busy_workspaces and pause new claims until flushed,
            # while removing task_id from _running_task_ids so active_tasks drops immediately.
            with self._lock:
                self._running_task_ids.discard(task_id)
                self._pending_completions[task_id] = {
                    "ws_key": ws_key,
                    "cwd": cwd,
                    "complete_kwargs": complete_kwargs,
                    "spawned": spawned,
                    "exec_elapsed": exec_elapsed,
                    "attempts": max_attempts,
                    "next_retry_at": time.monotonic() + FLUSH_BACKOFF_INITIAL_SECONDS,
                    "last_error": str(last_recoverable_exc),
                }
            logger.error(
                "Failed persisting completion for %s after %d attempts; entering degraded mode "
                "and holding workspace %s: %s",
                task_id,
                max_attempts,
                ws_key,
                last_recoverable_exc,
            )
            self._write_host_state(force=True)
            self._wake.set()
            return

        with self._lock:
            self._running_task_ids.discard(task_id)
            self._release_workspace_locked(ws_key, task_id)
        self._write_host_state(force=True)

        if outcome in ("committed", "already_committed"):
            logger.info(
                "Finished task %s -> status=%s exit_code=%s (persist=%s)",
                task_id,
                status,
                exit_code,
                outcome,
            )
            self._maybe_notify(
                task_id=task_id,
                cwd=cwd,
                status=status,
                exit_code=exit_code,
                spawned=spawned,
                exec_elapsed=exec_elapsed,
            )
        else:
            logger.error(
                "Completion persistence %s for task %s (status=%s exit_code=%s); "
                "workspace %s released without notification.",
                outcome,
                task_id,
                status,
                exit_code,
                ws_key,
            )

    def execute_task(self, task: dict[str, Any]) -> None:
        """Execute a single claimed shell task with bounded logging and safe termination."""
        raw_task_id = task.get("id")
        task_id = raw_task_id if isinstance(raw_task_id, str) else repr(raw_task_id)
        raw_cwd = task.get("cwd")
        cwd = raw_cwd if isinstance(raw_cwd, str) else ""
        raw_ws = task.get("workspace_key") or cwd
        try:
            ws_key = db.canonicalize_cwd(raw_ws) if isinstance(raw_ws, str) and raw_ws else cwd
        except (OSError, ValueError):
            ws_key = raw_ws if isinstance(raw_ws, str) else cwd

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
            command = task.get("prompt", "")
            effective_timeout = (
                int(task["timeout_seconds"]) if task.get("timeout_seconds") else self.config.task_timeout
            )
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

            try:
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

                self._persist_completion(
                    task_id=task_id,
                    ws_key=ws_key,
                    cwd=cwd,
                    complete_kwargs={
                        "task_id": task_id,
                        "status": status,
                        "exit_code": exit_code,
                        "summary": summary,
                        "output_lines": output_lines,
                        "log_bytes": log_bytes,
                        "log_capped": log_capped,
                        "readable_lines": readable_lines,
                        "truncated": truncated,
                        "evidence": evidence,
                        "bus_dir": self.config.bus_dir,
                    },
                    spawned=spawned,
                    exec_elapsed=exec_elapsed,
                )
            except Exception as exc:
                self._handle_unrecoverable_completion_error(
                    task_id=task_id,
                    ws_key=ws_key,
                    exc=exc,
                    context="finalizing",
                    from_pending=False,
                )
                self._write_host_state(force=True)

    def _poll_and_dispatch(self, executor: ThreadPoolExecutor) -> int:
        with self._lock:
            if self._pending_completions:
                return 0
        dispatched = 0
        while not self._shutdown.is_set():
            with self._lock:
                if self._pending_completions or len(self._active_futures) >= self.config.max_workers:
                    break
                busy_snapshot = self._busy_workspaces | self._quarantine_extra_busy_workspaces
                conservative_busy_snapshot = (
                    set(self._conservative_running_workspaces.keys())
                    | self._quarantine_conservative_workspaces
                )
                conservative_tids_snapshot = set(self._conservative_pending_tasks)

            task = db.claim_next_task(
                busy_workspaces=busy_snapshot,
                default_ttl_seconds=self.config.queue_ttl,
                bus_dir=self.config.bus_dir,
                conservative_busy_workspaces=conservative_busy_snapshot,
                conservative_task_ids=conservative_tids_snapshot,
            )
            if task is None:
                break

            ws_key = db.canonicalize_cwd(task.get("workspace_key") or task["cwd"])
            task_id = task["id"]
            with self._lock:
                self._busy_workspaces.add(ws_key)
                self._running_task_ids.add(task_id)
                if task_id in self._conservative_pending_tasks:
                    self._conservative_pending_tasks.discard(task_id)
                    self._conservative_running_workspaces.setdefault(ws_key, set()).add(task_id)

            fut = executor.submit(self.execute_task, task)
            with self._lock:
                self._active_futures.add(fut)
                self._last_activity = time.monotonic()

            def _on_done(done_fut: Future[None], tid: str = task_id) -> None:
                with self._lock:
                    self._active_futures.discard(done_fut)
                    self._running_task_ids.discard(tid)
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

    def _drain_during_shutdown(self) -> None:
        """Keep flushing due buffered completions while waiting for in-flight task futures to finish."""
        while True:
            self._wake.clear()
            self._flush_pending_completions(force=False)
            self._write_host_state(force=False)
            with self._lock:
                if not self._active_futures:
                    break
            self._wake.wait(timeout=SHUTDOWN_FLUSH_INTERVAL)

    def _final_flush_on_shutdown(self) -> None:
        """Retry flushing buffered completions within shutdown_flush_timeout after all tasks exit."""
        timeout = max(0.0, float(self.config.shutdown_flush_timeout))
        deadline = time.monotonic() + timeout
        while True:
            self._flush_pending_completions(force=True, deadline=deadline)
            with self._lock:
                if not self._pending_completions:
                    return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(SHUTDOWN_FLUSH_INTERVAL, remaining))

        with self._lock:
            unresolved = list(self._pending_completions)
        if unresolved:
            logger.error(
                "Worker stopping with %d unpersisted completion(s) after %.2fs shutdown grace period: %s",
                len(unresolved),
                timeout,
                ", ".join(unresolved),
            )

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

            reset_count = db.reset_pending_workspace_keys(bus_dir=self.config.bus_dir)
            if reset_count:
                logger.info(
                    "Reset workspace_key for %d pending shell task(s) to re-probe on startup.",
                    reset_count,
                )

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
            try:
                self._sync_quarantine_workspace_probes()
            except Exception as exc:
                logger.exception("Failed probing quarantined workspaces during startup: %s", exc)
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
                    self._wake.clear()
                    self._flush_pending_completions()
                    self._check_env_refresh_marker()
                    self._write_host_state(force=False)
                    if not self._has_pending_completions():
                        self._prune_if_needed()
                    try:
                        if self._has_pending_completions():
                            # Pause queue maintenance and new claims while DB persistence is degraded.
                            delay = self._poll_delay()
                        else:
                            with db.db_busy_timeout(POLL_LOOP_BUSY_TIMEOUT_MS):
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
                                has_more_quarantine_probes = self._sync_quarantine_workspace_probes()
                                has_more_probes = self._sync_pending_workspace_keys()
                                dispatched = self._poll_and_dispatch(executor)
                            delay = (
                                min(0.05, self.config.poll_interval)
                                if (dispatched or has_more_probes or has_more_quarantine_probes)
                                else self._poll_delay()
                            )
                    except Exception as exc:
                        logger.exception("Error in worker poll loop: %s", exc)
                        delay = min(0.5, self.config.poll_interval)
                    if not self._shutdown.is_set():
                        self._wake.wait(timeout=delay)

                logger.info("Shutdown requested; waiting for in-flight tasks to finish...")
                self._drain_during_shutdown()
            self._final_flush_on_shutdown()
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
