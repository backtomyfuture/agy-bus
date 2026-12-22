"""SQLite WAL state layer, private permissions, idempotent queueing, and workspace mutex for agy-bus."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sqlite3
import stat
import threading
import tempfile
import time
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Literal
from urllib.parse import quote as url_quote

from agy_bus.env import paths_overlap

CURRENT_SCHEMA_VERSION = 2
_V2_REQUIRED_COLUMNS: tuple[str, ...] = (
    "queue_expires_at",
    "evidence_json",
    "request_fingerprint",
    "workspace_key",
    "log_capped",
    "readable_lines",
)
_REQUIRED_TABLES: tuple[str, ...] = ("tasks", "workspace_quarantine")
_REQUIRED_INDEXES: tuple[str, ...] = (
    "idx_tasks_status_created",
    "idx_tasks_request_id",
    "idx_tasks_cwd_created",
)
CompleteTaskResult = Literal["committed", "already_committed", "conflict", "not_found"]

VALID_STATUSES = ("pending", "running", "done", "failed", "cancelled", "timed_out", "interrupted")
TERMINAL_STATUSES = ("done", "failed", "cancelled", "timed_out", "interrupted")
TASK_ID_RE = re.compile(r"^task_\d+_[0-9a-f]{8}$")
REQUEST_ID_MAX_LEN = 128
MAX_COMMAND_BYTES = 128 * 1024
MAX_TIMEOUT_SECONDS = 3600
MAX_VALID_PID = 2_147_483_647


class RequestIdConflictError(ValueError):
    """Raised when a request_id is reused with different command/cwd/timeout."""

    def __init__(self, existing_task_id: str, message: str) -> None:
        super().__init__(message)
        self.existing_task_id = existing_task_id

_INIT_LOCK = threading.Lock()
_INITIALIZED_DB_PATHS: set[Path] = set()
_DB_BUSY_TIMEOUT_MS: ContextVar[int | None] = ContextVar("agy_bus_db_busy_timeout_ms", default=None)

SOURCE_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_BUS_DIR = SOURCE_ROOT / ".agy_bus"


def _default_bus_dir() -> Path:
    """Keep existing queues in place; refuse to choose between distinct existing stores."""
    source_tree = (SOURCE_ROOT / "pyproject.toml").is_file() and (SOURCE_ROOT / "src" / "agy_bus").is_dir()
    source_legacy = DEFAULT_BUS_DIR if source_tree else None
    installed_legacy = Path.home() / ".agy-bus" / ".agy_bus"
    new_dir = Path.home() / ".local" / "state" / "agy-bus"
    candidates = [p for p in (source_legacy, installed_legacy, new_dir) if p is not None and (p / "bus.db").exists()]
    unique = {p.resolve() for p in candidates}
    if len(unique) > 1:
        raise OSError("Multiple agy-bus databases found; set AGY_BUS_DIR explicitly")
    if candidates:
        return candidates[0]
    return new_dir


@contextmanager
def db_busy_timeout(timeout_ms: int) -> Iterator[None]:
    """Temporarily override SQLite busy_timeout for DB calls in this context."""
    token = _DB_BUSY_TIMEOUT_MS.set(max(50, int(timeout_ms)))
    try:
        yield
    finally:
        _DB_BUSY_TIMEOUT_MS.reset(token)


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format with millisecond precision."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def canonicalize_cwd(cwd: str) -> str:
    """Normalize a working directory path so equivalent paths match reliably across OSes."""
    expanded = os.path.expanduser(cwd.strip())
    return os.path.realpath(expanded)


def validate_task_id(task_id: Any) -> bool:
    """Validate that task_id strictly matches task_<unix>_<8 hex chars>."""
    return isinstance(task_id, str) and bool(TASK_ID_RE.fullmatch(task_id))


def _ensure_private_dir(path: Path) -> None:
    if path.is_symlink():
        raise OSError(f"Refusing symlinked directory: {path}")
    path.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise OSError(f"Refusing symlinked directory: {path}")
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass


def _ensure_private_file(path: Path) -> None:
    try:
        if path.exists() and not path.is_symlink():
            os.chmod(path, 0o600)
    except OSError:
        pass


def get_bus_dir(bus_dir: str | Path | None = None) -> Path:
    """Resolve the agy-bus data directory from argument or AGY_BUS_DIR env var."""
    if bus_dir is not None:
        return Path(os.path.realpath(os.path.expanduser(str(bus_dir))))
    env_dir = os.environ.get("AGY_BUS_DIR")
    if env_dir and env_dir.strip():
        return Path(os.path.realpath(os.path.expanduser(env_dir.strip())))
    return _default_bus_dir()


def get_db_path(bus_dir: str | Path | None = None) -> Path:
    """Return the path to bus.db."""
    return get_bus_dir(bus_dir) / "bus.db"


def get_logs_dir(bus_dir: str | Path | None = None) -> Path:
    """Return the path to the logs directory."""
    return get_bus_dir(bus_dir) / "logs"


def get_host_state_path(bus_dir: str | Path | None = None) -> Path:
    """Return the path to the Worker-maintained host_state.json file."""
    return get_bus_dir(bus_dir) / "host_state.json"


def get_worker_lock_path(bus_dir: str | Path | None = None) -> Path:
    """Return the path to the single-instance worker.lock file."""
    return get_bus_dir(bus_dir) / "worker.lock"


def get_env_refresh_marker_path(bus_dir: str | Path | None = None) -> Path:
    """Return the path to the refresh_env.request marker file."""
    return get_bus_dir(bus_dir) / "refresh_env.request"


def derive_log_path(task_id: str, bus_dir: str | Path | None = None) -> Path:
    """Derive a task log path strictly from get_logs_dir() and a validated task_id."""
    if not validate_task_id(task_id):
        raise ValueError(f"Invalid task_id: {task_id!r}")
    return get_logs_dir(bus_dir) / f"{task_id}.log"


def _write_private_atomic(path: Path, data: bytes) -> Path:
    _ensure_private_dir(path.parent)
    tmp_path = path.parent / f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
    fd = os.open(
        str(tmp_path),
        os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW,
        0o600,
    )
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
        _ensure_private_file(tmp_path)
        os.replace(tmp_path, path)
        _ensure_private_file(path)
    except Exception:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return path


def write_host_state(payload: dict[str, Any], bus_dir: str | Path | None = None) -> Path:
    """Atomically write Worker runtime metadata to host_state.json with 0600 permissions."""
    raw = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    return _write_private_atomic(get_host_state_path(bus_dir), raw)


def read_host_state(bus_dir: str | Path | None = None) -> dict[str, Any] | None:
    """Read cached Worker host_state.json, or return None if unavailable."""
    path = get_host_state_path(bus_dir)
    if not path.is_file() or path.is_symlink():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError, RecursionError):
        return None


def request_env_refresh(bus_dir: str | Path | None = None) -> Path:
    """Create the refresh_env.request marker file so the running Worker reloads L2 env."""
    return _write_private_atomic(get_env_refresh_marker_path(bus_dir), utc_now_iso().encode("utf-8"))


def connect_db(bus_dir: str | Path | None = None) -> sqlite3.Connection:
    """Open a lightweight SQLite connection with per-connection pragmas."""
    base = get_bus_dir(bus_dir)
    db_path = base / "bus.db"
    if db_path not in _INITIALIZED_DB_PATHS:
        _ensure_private_dir(base)
        _ensure_private_dir(base / "logs")

    busy_ms = _DB_BUSY_TIMEOUT_MS.get()
    if busy_ms is None:
        busy_ms = 10000
    timeout_sec = max(0.05, busy_ms / 1000.0)

    conn = sqlite3.connect(
        str(db_path),
        timeout=timeout_sec,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout={int(busy_ms)};")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


class _SnapshotConnection(sqlite3.Connection):
    source_journal_mode: str


def connect_db_readonly(bus_dir: str | Path | None = None) -> sqlite3.Connection:
    """Open an existing bus.db strictly read-only without creating dirs, migrating schema, or chmodding."""
    base = get_bus_dir(bus_dir)
    try:
        base_st = os.stat(base)
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"Bus directory does not exist: {base}") from exc
    if not stat.S_ISDIR(base_st.st_mode):
        raise OSError(f"Bus path is not a directory: {base}")

    logs_dir = base / "logs"
    try:
        logs_st = os.lstat(logs_dir)
    except FileNotFoundError:
        pass
    else:
        if stat.S_ISLNK(logs_st.st_mode):
            raise OSError(f"Refusing symlinked logs directory: {logs_dir}")

    db_path = base / "bus.db"
    try:
        db_st = os.lstat(db_path)
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"SQLite DB does not exist: {db_path}") from exc
    if stat.S_ISLNK(db_st.st_mode):
        raise OSError(f"Refusing symlinked SQLite DB: {db_path}")
    if not stat.S_ISREG(db_st.st_mode):
        raise OSError(f"SQLite DB is not a regular file: {db_path}")

    # SQLite may create or modify WAL shared-memory files even in mode=ro.
    # Inspect a stable copy instead, and fail rather than use a changing snapshot.
    wal_path = Path(str(db_path) + "-wal")
    journal_path = Path(str(db_path) + "-journal")
    def signature(path: Path) -> tuple[int, int, int, int, int] | None:
        try:
            info = os.lstat(path)
        except FileNotFoundError:
            return None
        if not stat.S_ISREG(info.st_mode):
            raise OSError(f"Refusing non-regular SQLite file: {path}")
        return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)

    with tempfile.TemporaryDirectory(prefix="agy-bus-readonly-") as temp_dir:
        snapshot = Path(temp_dir) / "bus.db"
        for attempt in range(8):
            if attempt:
                time.sleep(min(attempt * 0.01, 0.05))
            before = (signature(db_path), signature(wal_path), signature(journal_path))
            if before[2] is not None and before[2][2] > 0:
                raise sqlite3.OperationalError("Cannot inspect database with an active rollback journal")
            if before[0] is None:
                raise FileNotFoundError(f"SQLite DB does not exist: {db_path}")
            try:
                shutil.copyfile(db_path, snapshot)
                snapshot_wal = Path(str(snapshot) + "-wal")
                if before[1] is not None:
                    shutil.copyfile(wal_path, snapshot_wal)
                else:
                    snapshot_wal.unlink(missing_ok=True)
            except FileNotFoundError:
                # A checkpoint can remove the WAL between stat and copy. Retry;
                # never interpret that race as an absent bus database.
                continue
            if before == (signature(db_path), signature(wal_path), signature(journal_path)):
                break
        else:
            raise OSError("SQLite files changed while taking a read-only snapshot; retry")
        uri = f"file:{url_quote(str(snapshot), safe='/')}?mode=ro"
        disk_conn = sqlite3.connect(uri, uri=True, isolation_level=None)
        memory_conn = sqlite3.connect(":memory:", isolation_level=None, factory=_SnapshotConnection)
        try:
            memory_conn.source_journal_mode = str(disk_conn.execute("PRAGMA journal_mode").fetchone()[0])
            disk_conn.backup(memory_conn)
        except Exception:
            memory_conn.close()
            raise
        finally:
            disk_conn.close()
    memory_conn.row_factory = sqlite3.Row
    memory_conn.execute("PRAGMA query_only = ON;")
    return memory_conn


def inspect_db_readonly(bus_dir: str | Path | None = None) -> dict[str, Any]:
    """Inspect bus.db schema readiness, legacy task counts, and quarantined workspaces read-only."""
    db_path = get_db_path(bus_dir)
    conn = connect_db_readonly(bus_dir)
    try:
        tables, _indexes = _inspect_schema_objects(conn)
        if "tasks" not in tables:
            raise sqlite3.OperationalError("SQLite DB schema is not initialized (missing 'tasks' table)")

        schema_version = int(conn.execute("PRAGMA user_version;").fetchone()[0])
        schema_ready = _is_schema_ready_readonly(conn)
        task_cols = {row["name"] for row in conn.execute("PRAGMA table_info(tasks);").fetchall()}

        if "kind" in task_cols:
            total_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM tasks WHERE COALESCE(kind, '') != 'shell';"
            ).fetchone()
            pending_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM tasks WHERE status = 'pending' AND COALESCE(kind, '') != 'shell';"
            ).fetchone()
        else:
            total_row = conn.execute("SELECT COUNT(*) AS cnt FROM tasks;").fetchone()
            pending_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM tasks WHERE status = 'pending';"
            ).fetchone()
        legacy = {
            "total": int(total_row["cnt"]) if total_row else 0,
            "pending": int(pending_row["cnt"]) if pending_row else 0,
        }

        quarantined: list[dict[str, Any]] = []
        if "workspace_quarantine" in tables:
            rows = conn.execute(
                """
                SELECT workspace_key, task_id, pgid, quarantined_at, reason
                FROM workspace_quarantine
                ORDER BY quarantined_at ASC;
                """
            ).fetchall()
            quarantined = [dict(r) for r in rows]

        return {
            "db_path": db_path,
            "schema_version": schema_version,
            "schema_ready": schema_ready,
            "legacy": legacy,
            "quarantined": quarantined,
        }
    finally:
        conn.close()


def _safe_rollback(conn: sqlite3.Connection) -> None:
    """Rollback only if a transaction is active so BEGIN IMMEDIATE lock errors are never masked."""
    if conn.in_transaction:
        try:
            conn.execute("ROLLBACK;")
        except sqlite3.OperationalError:
            pass


@contextmanager
def _db_conn(bus_dir: str | Path | None = None) -> Iterator[sqlite3.Connection]:
    init_db(bus_dir)
    conn = connect_db(bus_dir)
    try:
        yield conn
    finally:
        conn.close()


def _current_busy_timeout_ms() -> int:
    busy_ms = _DB_BUSY_TIMEOUT_MS.get()
    return 10000 if busy_ms is None else max(50, int(busy_ms))


def _ensure_wal_mode(conn: sqlite3.Connection, busy_ms: int | None = None) -> None:
    """Ensure WAL journal mode outside any transaction, respecting the active busy_timeout budget."""
    budget_ms = _current_busy_timeout_ms() if busy_ms is None else max(50, int(busy_ms))
    deadline = time.monotonic() + (budget_ms / 1000.0)
    delay = 0.01
    while True:
        try:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            if row is not None and str(row[0]).lower() == "wal":
                return
            conn.execute("PRAGMA journal_mode=WAL;").fetchone()
            return
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            remaining = deadline - time.monotonic()
            if ("locked" in msg or "busy" in msg) and remaining > 0:
                time.sleep(min(delay, remaining))
                delay = min(0.05, delay * 1.5)
                continue
            raise


def _inspect_schema_objects(conn: sqlite3.Connection) -> tuple[set[str], set[str]]:
    """Return (table_names, index_names) from sqlite_master using a pure read query."""
    rows = conn.execute(
        "SELECT type, name FROM sqlite_master WHERE type IN ('table', 'index');"
    ).fetchall()
    tables = {r[1] for r in rows if r[0] == "table"}
    indexes = {r[1] for r in rows if r[0] == "index"}
    return tables, indexes


def _is_schema_ready_readonly(conn: sqlite3.Connection) -> bool:
    """Verify WAL mode, user_version, tables, indexes, and v2.0 columns without taking a write lock."""
    journal_row = conn.execute("PRAGMA journal_mode;").fetchone()
    mode = getattr(conn, "source_journal_mode", journal_row[0] if journal_row else "")
    if str(mode).lower() != "wal":
        return False
    uv_row = conn.execute("PRAGMA user_version;").fetchone()
    if uv_row is None or int(uv_row[0]) < CURRENT_SCHEMA_VERSION:
        return False
    tables, indexes = _inspect_schema_objects(conn)
    if not all(t in tables for t in _REQUIRED_TABLES):
        return False
    if not all(idx in indexes for idx in _REQUIRED_INDEXES):
        return False
    cols = {row["name"] for row in conn.execute("PRAGMA table_info(tasks);").fetchall()}
    return all(col in cols for col in _V2_REQUIRED_COLUMNS)


def _migrate_schema(
    conn: sqlite3.Connection,
    *,
    existing_cols: set[str] | None = None,
    cancel_legacy_pending_shell: bool | None = None,
) -> None:
    """Incrementally add missing legacy v0.3 and new v2.0 columns to existing bus.db files."""
    existing = (
        set(existing_cols)
        if existing_cols is not None
        else {row["name"] for row in conn.execute("PRAGMA table_info(tasks);").fetchall()}
    )
    should_cancel_legacy = (
        cancel_legacy_pending_shell
        if cancel_legacy_pending_shell is not None
        else any(col not in existing for col in _V2_REQUIRED_COLUMNS)
    )
    migrations = (
        # Preserved legacy v0.3 columns so historical rows remain readable
        ("model", "TEXT"),
        ("effort", "TEXT"),
        ("agent", "TEXT"),
        ("add_dirs", "TEXT"),
        ("json_schema", "TEXT"),
        ("continue_latest", "INTEGER NOT NULL DEFAULT 0"),
        ("timeout_seconds", "INTEGER"),
        ("disable_slash_commands", "INTEGER NOT NULL DEFAULT 0"),
        ("settings", "TEXT"),
        ("project", "TEXT"),
        ("remote_agent", "INTEGER NOT NULL DEFAULT 0"),
        ("skip_permissions", "INTEGER NOT NULL DEFAULT 0"),
        ("started_at", "TEXT"),
        ("pid", "INTEGER"),
        ("cancel_requested", "INTEGER NOT NULL DEFAULT 0"),
        ("git_diff_stat", "TEXT"),
        ("token_usage", "TEXT"),
        ("denied_actions", "TEXT"),
        ("kind", "TEXT NOT NULL DEFAULT 'agy'"),
        # v2.0 columns
        ("workspace_key", "TEXT"),
        ("request_id", "TEXT"),
        ("request_fingerprint", "TEXT"),
        ("queue_expires_at", "TEXT"),
        ("output_lines", "INTEGER"),
        ("log_bytes", "INTEGER"),
        ("log_capped", "INTEGER NOT NULL DEFAULT 0"),
        ("readable_lines", "INTEGER"),
        ("truncated", "INTEGER NOT NULL DEFAULT 0"),
        ("evidence_json", "TEXT"),
    )
    for col, col_type in migrations:
        if col not in existing:
            conn.execute(f"ALTER TABLE tasks ADD COLUMN {col} {col_type};")

    if should_cancel_legacy:
        # Cancel leftover v0.3 pending shell tasks (which had no queue_expires_at)
        # so stale pre-upgrade commands never silently execute after upgrading to v2.0.
        now = utc_now_iso()
        conn.execute(
            """
            UPDATE tasks
            SET status = 'cancelled',
                exit_code = -15,
                pid = NULL,
                summary = ?,
                updated_at = ?
            WHERE status = 'pending'
              AND kind = 'shell'
              AND queue_expires_at IS NULL;
            """,
            (
                "Cancelled legacy v0.3 pending shell task during v2.0 upgrade; "
                "re-submit manually if still needed.",
                now,
            ),
        )


def init_db(bus_dir: str | Path | None = None) -> Path:
    """Ensure private bus directories, WAL mode, atomic schema migrations, and indexes exist."""
    db_path = get_db_path(bus_dir)
    if db_path in _INITIALIZED_DB_PATHS and db_path.is_file():
        return db_path

    with _INIT_LOCK:
        if db_path in _INITIALIZED_DB_PATHS and db_path.is_file():
            return db_path
        _INITIALIZED_DB_PATHS.discard(db_path)

        base = db_path.parent
        _ensure_private_dir(base)
        _ensure_private_dir(base / "logs")

        conn = connect_db(bus_dir)
        try:
            # Pure read-only fast path: never acquire a WAL write lock when the DB is
            # already initialized, so concurrent readers stay non-blocking under writers.
            if _is_schema_ready_readonly(conn):
                pass
            else:
                _ensure_wal_mode(conn)
                try:
                    # SQLite supports transactional DDL under isolation_level=None, so
                    # schema checks, ALTER TABLE, legacy cancellation, indexes, and
                    # PRAGMA user_version commit or roll back atomically together.
                    conn.execute("BEGIN IMMEDIATE;")
                    user_version = int(conn.execute("PRAGMA user_version;").fetchone()[0])
                    tables, indexes = _inspect_schema_objects(conn)
                    preexisting_tasks = "tasks" in tables
                    preexisting_quarantine = "workspace_quarantine" in tables
                    all_indexes_present = all(idx in indexes for idx in _REQUIRED_INDEXES)
                    existing_cols: set[str] = set()
                    if preexisting_tasks:
                        existing_cols = {
                            row["name"]
                            for row in conn.execute("PRAGMA table_info(tasks);").fetchall()
                        }
                    all_cols_present = preexisting_tasks and all(
                        col in existing_cols for col in _V2_REQUIRED_COLUMNS
                    )
                    if (
                        user_version >= CURRENT_SCHEMA_VERSION
                        and preexisting_tasks
                        and preexisting_quarantine
                        and all_indexes_present
                        and all_cols_present
                    ):
                        conn.execute("COMMIT;")
                    else:
                        cancel_legacy_pending_shell = (
                            preexisting_tasks
                            and user_version < CURRENT_SCHEMA_VERSION
                            and (not preexisting_quarantine or not all_cols_present)
                        )
                        conn.execute(
                            """
                            CREATE TABLE IF NOT EXISTS tasks (
                                id TEXT PRIMARY KEY,
                                kind TEXT NOT NULL DEFAULT 'shell',
                                prompt TEXT NOT NULL,
                                cwd TEXT NOT NULL,
                                mode TEXT NOT NULL DEFAULT 'shell',
                                use_sandbox INTEGER NOT NULL DEFAULT 0,
                                conversation_id TEXT,
                                model TEXT,
                                effort TEXT,
                                agent TEXT,
                                add_dirs TEXT,
                                json_schema TEXT,
                                continue_latest INTEGER NOT NULL DEFAULT 0,
                                timeout_seconds INTEGER,
                                disable_slash_commands INTEGER NOT NULL DEFAULT 0,
                                settings TEXT,
                                project TEXT,
                                remote_agent INTEGER NOT NULL DEFAULT 0,
                                skip_permissions INTEGER NOT NULL DEFAULT 0,
                                status TEXT NOT NULL DEFAULT 'pending',
                                exit_code INTEGER,
                                summary TEXT,
                                log_path TEXT NOT NULL,
                                started_at TEXT,
                                pid INTEGER,
                                cancel_requested INTEGER NOT NULL DEFAULT 0,
                                git_diff_stat TEXT,
                                token_usage TEXT,
                                denied_actions TEXT,
                                workspace_key TEXT,
                                request_id TEXT,
                                request_fingerprint TEXT,
                                queue_expires_at TEXT,
                                output_lines INTEGER,
                                log_bytes INTEGER,
                                log_capped INTEGER NOT NULL DEFAULT 0,
                                readable_lines INTEGER,
                                truncated INTEGER NOT NULL DEFAULT 0,
                                evidence_json TEXT,
                                created_at TEXT NOT NULL,
                                updated_at TEXT NOT NULL
                            );
                            """
                        )
                        if preexisting_tasks:
                            _migrate_schema(
                                conn,
                                existing_cols=existing_cols,
                                cancel_legacy_pending_shell=cancel_legacy_pending_shell,
                            )
                        conn.execute(
                            """
                            CREATE INDEX IF NOT EXISTS idx_tasks_status_created
                            ON tasks (status, created_at);
                            """
                        )
                        conn.execute(
                            """
                            CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_request_id
                            ON tasks (request_id)
                            WHERE request_id IS NOT NULL;
                            """
                        )
                        conn.execute(
                            """
                            CREATE TABLE IF NOT EXISTS workspace_quarantine (
                                workspace_key TEXT PRIMARY KEY,
                                task_id TEXT NOT NULL,
                                pgid INTEGER NOT NULL,
                                quarantined_at TEXT NOT NULL,
                                reason TEXT NOT NULL
                            );
                            """
                        )
                        conn.execute(
                            """
                            CREATE INDEX IF NOT EXISTS idx_tasks_cwd_created
                            ON tasks (cwd, created_at DESC);
                            """
                        )
                        if user_version < CURRENT_SCHEMA_VERSION:
                            conn.execute(f"PRAGMA user_version = {CURRENT_SCHEMA_VERSION};")
                        conn.execute("COMMIT;")
                except Exception:
                    _safe_rollback(conn)
                    raise
        finally:
            conn.close()

        for suffix in ("", "-wal", "-shm"):
            _ensure_private_file(Path(f"{db_path}{suffix}"))
        _INITIALIZED_DB_PATHS.add(db_path)
    return db_path


def _parse_json_column(raw: Any, default: Any) -> Any:
    if raw is None or raw == "":
        return default
    if not isinstance(raw, str):
        return raw
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return default


def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["kind"] = data.get("kind") or "agy"
    data["use_sandbox"] = bool(data.get("use_sandbox", 0))
    data["cancel_requested"] = bool(data.get("cancel_requested", 0))
    data["truncated"] = bool(data.get("truncated", 0))
    data["log_capped"] = bool(data.get("log_capped", 0))
    parsed_evidence = _parse_json_column(data.get("evidence_json"), default=None)
    data["evidence"] = parsed_evidence if isinstance(parsed_evidence, dict) else None
    return data


def _validate_request_id(request_id: str | None) -> str | None:
    if request_id is None:
        return None
    if not isinstance(request_id, str):
        raise ValueError("request_id must be a string")
    cleaned = request_id.strip()
    if not cleaned:
        return None
    if len(cleaned) > REQUEST_ID_MAX_LEN:
        raise ValueError(f"request_id must be <= {REQUEST_ID_MAX_LEN} characters")
    if any(ord(ch) <= 32 or ord(ch) == 127 for ch in cleaned):
        raise ValueError("request_id must not contain whitespace or control characters")
    return cleaned


def _format_enqueued(row_dict: dict[str, Any]) -> dict[str, Any]:
    return {
        **row_dict,
        "task_id": row_dict["id"],
    }


def _request_fingerprint(command: str, canonical_cwd: str, timeout_seconds: int) -> str:
    payload = json.dumps(
        [command, canonical_cwd, timeout_seconds],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw.strip())
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def _check_request_id_match(
    existing: sqlite3.Row,
    clean_request_id: str,
    expected_fp: str,
) -> dict[str, Any]:
    existing_dict = _row_to_dict(existing)
    existing_fp = existing_dict.get("request_fingerprint")
    if isinstance(existing_fp, str) and existing_fp and existing_fp != expected_fp:
        raise RequestIdConflictError(
            existing_dict["id"],
            f"request_id {clean_request_id!r} already used with different command/cwd/timeout "
            f"(existing task_id={existing_dict['id']})",
        )
    return _format_enqueued(existing_dict)


def enqueue_command(
    command: str,
    cwd: str,
    timeout_seconds: int = 120,
    queue_ttl_seconds: int | None = None,
    request_id: str | None = None,
    workspace_key: str | None = None,
    bus_dir: str | Path | None = None,
) -> tuple[dict[str, Any], bool]:
    """Validate and enqueue a host shell command, returning (task_dict, deduplicated)."""
    if not isinstance(command, str) or not command.strip():
        raise ValueError("command must be a non-empty string")
    if len(command.encode("utf-8")) > MAX_COMMAND_BYTES:
        raise ValueError(f"command exceeds maximum size of {MAX_COMMAND_BYTES} bytes")
    if not isinstance(cwd, str) or not cwd.strip():
        raise ValueError("cwd must be a non-empty absolute directory path")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in cwd):
        raise ValueError("cwd must not contain control characters")
    expanded_cwd = os.path.expanduser(cwd.strip())
    if not os.path.isabs(expanded_cwd):
        raise ValueError(f"cwd must be an absolute path, got: {cwd!r}")
    normalized_cwd = os.path.realpath(expanded_cwd)
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in normalized_cwd):
        raise ValueError("cwd must not contain control characters")

    if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, int):
        raise ValueError("timeout_seconds must be an integer")
    if not 0 <= timeout_seconds <= MAX_TIMEOUT_SECONDS:
        raise ValueError(f"timeout_seconds must be between 0 and {MAX_TIMEOUT_SECONDS}, got: {timeout_seconds}")

    if queue_ttl_seconds is not None:
        if isinstance(queue_ttl_seconds, bool) or not isinstance(queue_ttl_seconds, int):
            raise ValueError("queue_ttl_seconds must be an integer")
        if queue_ttl_seconds < 1:
            raise ValueError(f"queue_ttl_seconds must be >= 1, got: {queue_ttl_seconds}")

    clean_request_id = _validate_request_id(request_id)
    req_fp = _request_fingerprint(command, normalized_cwd, timeout_seconds) if clean_request_id else None
    ws_key = canonicalize_cwd(workspace_key) if workspace_key else None

    task_id = f"task_{int(time.time())}_{uuid.uuid4().hex[:8]}"
    log_path = str(derive_log_path(task_id, bus_dir))
    now_dt = datetime.now(timezone.utc)
    now = now_dt.isoformat(timespec="milliseconds")
    queue_expires_at = (
        (now_dt + timedelta(seconds=queue_ttl_seconds)).isoformat(timespec="milliseconds")
        if queue_ttl_seconds is not None
        else None
    )

    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            if clean_request_id is not None and req_fp is not None:
                existing = conn.execute(
                    "SELECT * FROM tasks WHERE request_id = ?;",
                    (clean_request_id,),
                ).fetchone()
                if existing is not None:
                    conn.execute("COMMIT;")
                    return _check_request_id_match(existing, clean_request_id, req_fp), True

            conn.execute(
                """
                INSERT INTO tasks (
                    id, kind, prompt, cwd, mode, use_sandbox,
                    timeout_seconds, status, exit_code, summary, log_path,
                    started_at, pid, cancel_requested,
                    workspace_key, request_id, request_fingerprint, queue_expires_at,
                    output_lines, log_bytes, log_capped, readable_lines, truncated, evidence_json,
                    created_at, updated_at
                ) VALUES (
                    ?, 'shell', ?, ?, 'shell', 0,
                    ?, 'pending', NULL, NULL, ?,
                    NULL, NULL, 0,
                    ?, ?, ?, ?,
                    NULL, NULL, 0, NULL, 0, NULL,
                    ?, ?
                );
                """,
                (
                    task_id,
                    command,
                    normalized_cwd,
                    timeout_seconds,
                    log_path,
                    ws_key,
                    clean_request_id,
                    req_fp,
                    queue_expires_at,
                    now,
                    now,
                ),
            )
            inserted = conn.execute("SELECT * FROM tasks WHERE id = ?;", (task_id,)).fetchone()
            conn.execute("COMMIT;")
            assert inserted is not None
            return _format_enqueued(_row_to_dict(inserted)), False
        except sqlite3.IntegrityError:
            _safe_rollback(conn)
            if clean_request_id is not None and req_fp is not None:
                existing = conn.execute(
                    "SELECT * FROM tasks WHERE request_id = ?;",
                    (clean_request_id,),
                ).fetchone()
                if existing is not None:
                    return _check_request_id_match(existing, clean_request_id, req_fp), True
            raise
        except RequestIdConflictError:
            raise
        except Exception:
            _safe_rollback(conn)
            raise


def list_pending_shell_cwds(
    bus_dir: str | Path | None = None,
    only_unresolved: bool = False,
) -> list[tuple[str, str, str | None]]:
    """Return (task_id, cwd, workspace_key) for pending shell tasks."""
    extra = "AND (workspace_key IS NULL OR workspace_key = '')" if only_unresolved else ""
    with _db_conn(bus_dir) as conn:
        rows = conn.execute(
            f"""
            SELECT id, cwd, workspace_key FROM tasks
            WHERE status = 'pending' AND kind = 'shell' {extra}
            ORDER BY created_at ASC, rowid ASC;
            """
        ).fetchall()
        return [(r["id"], r["cwd"], r["workspace_key"]) for r in rows]


def update_task_workspace_keys(updates: dict[str, str], bus_dir: str | Path | None = None) -> None:
    """Update workspace_key for pending tasks once Git worktree roots are resolved."""
    if not updates:
        return
    now = utc_now_iso()
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.executemany(
                """
                UPDATE tasks
                SET workspace_key = ?, updated_at = ?
                WHERE id = ? AND status = 'pending';
                """,
                [(canonicalize_cwd(wk), now, tid) for tid, wk in updates.items()],
            )
            conn.execute("COMMIT;")
        except Exception:
            _safe_rollback(conn)
            raise


def reset_pending_workspace_keys(bus_dir: str | Path | None = None) -> int:
    """Reset persisted workspace_key to NULL for pending shell tasks so restarts re-probe."""
    now = utc_now_iso()
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                """
                UPDATE tasks
                SET workspace_key = NULL, updated_at = ?
                WHERE status = 'pending'
                  AND kind = 'shell'
                  AND workspace_key IS NOT NULL;
                """,
                (now,),
            )
            count = cur.rowcount
            conn.execute("COMMIT;")
            return count
        except Exception:
            _safe_rollback(conn)
            raise


def reject_legacy_tasks(bus_dir: str | Path | None = None) -> int:
    """Fail any pending non-shell legacy tasks so they are never executed via bash."""
    now = utc_now_iso()
    msg = "Rejected legacy non-shell task: agy-bus v2.0 removed non-shell execution."
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = 'failed',
                    exit_code = -4,
                    pid = NULL,
                    summary = ?,
                    updated_at = ?
                WHERE status = 'pending'
                  AND COALESCE(kind, '') != 'shell';
                """,
                (msg, now),
            )
            count = cur.rowcount
            conn.execute("COMMIT;")
            return count
        except Exception:
            _safe_rollback(conn)
            raise


def effective_queue_expiry(
    created_at: str | None,
    queue_expires_at: str | None,
    default_ttl_seconds: int | None = None,
) -> tuple[datetime | None, str | None]:
    """Compute effective queue expiry timestamp (explicit queue_expires_at or created_at + Worker TTL)."""
    if queue_expires_at is not None:
        exp_dt = _parse_iso_utc(queue_expires_at)
        if exp_dt is None:
            return None, "Queued command had malformed queue_expires_at."
        return exp_dt, None
    if default_ttl_seconds is not None:
        created_dt = _parse_iso_utc(created_at)
        if created_dt is None:
            return None, "Queued command had malformed created_at."
        return created_dt + timedelta(seconds=max(1, int(default_ttl_seconds))), None
    return None, None


def expire_queued_tasks(
    now_iso: str | None = None,
    default_ttl_seconds: int | None = None,
    bus_dir: str | Path | None = None,
) -> int:
    """Cancel pending shell tasks whose effective queue deadline is malformed or has elapsed."""
    cutoff_str = now_iso or utc_now_iso()
    cutoff_dt = _parse_iso_utc(cutoff_str) or datetime.now(timezone.utc)
    now = cutoff_dt.isoformat(timespec="milliseconds")
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            rows = conn.execute(
                """
                SELECT id, created_at, queue_expires_at FROM tasks
                WHERE status = 'pending'
                  AND kind = 'shell';
                """
            ).fetchall()
            expired_updates: list[tuple[str, str, str]] = []
            for row in rows:
                exp_dt, err_msg = effective_queue_expiry(
                    row["created_at"],
                    row["queue_expires_at"],
                    default_ttl_seconds,
                )
                if err_msg is not None:
                    expired_updates.append((err_msg, now, row["id"]))
                elif exp_dt is not None and exp_dt < cutoff_dt:
                    expired_updates.append(("Queued command expired before execution.", now, row["id"]))
            if expired_updates:
                conn.executemany(
                    """
                    UPDATE tasks
                    SET status = 'cancelled',
                        exit_code = -15,
                        pid = NULL,
                        summary = ?,
                        updated_at = ?
                    WHERE id = ? AND status = 'pending';
                    """,
                    expired_updates,
                )
            conn.execute("COMMIT;")
            return len(expired_updates)
        except Exception:
            _safe_rollback(conn)
            raise


def claim_next_task(
    busy_workspaces: Iterable[str] = (),
    default_ttl_seconds: int | None = None,
    bus_dir: str | Path | None = None,
    conservative_busy_workspaces: Iterable[str] = (),
    conservative_task_ids: Iterable[str] = (),
) -> dict[str, Any] | None:
    """Atomically claim the oldest runnable pending shell task whose workspace_key is resolved, free, and unquarantined."""
    busy_set = {canonicalize_cwd(w) for w in busy_workspaces if w}
    conservative_busy_set = {canonicalize_cwd(w) for w in conservative_busy_workspaces if w}
    conservative_tids = set(conservative_task_ids)
    now_dt = datetime.now(timezone.utc)
    now = now_dt.isoformat(timespec="milliseconds")

    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            running_rows = conn.execute(
                "SELECT DISTINCT COALESCE(NULLIF(workspace_key, ''), cwd) AS wk FROM tasks WHERE status = 'running';"
            ).fetchall()
            for r in running_rows:
                if r["wk"]:
                    busy_set.add(canonicalize_cwd(r["wk"]))

            quarantine_rows = conn.execute("SELECT workspace_key FROM workspace_quarantine;").fetchall()
            for q in quarantine_rows:
                if q["workspace_key"]:
                    busy_set.add(canonicalize_cwd(q["workspace_key"]))

            pending_rows = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = 'pending'
                  AND kind = 'shell'
                  AND workspace_key IS NOT NULL
                  AND workspace_key != ''
                ORDER BY created_at ASC, rowid ASC;
                """
            ).fetchall()

            selected: sqlite3.Row | None = None
            for row in pending_rows:
                exp_dt, err_msg = effective_queue_expiry(
                    row["created_at"],
                    row["queue_expires_at"],
                    default_ttl_seconds,
                )
                if err_msg is not None or (exp_dt is not None and exp_dt < now_dt):
                    continue
                ws = row["workspace_key"]
                if not ws:
                    continue
                canon_ws = canonicalize_cwd(ws)
                if canon_ws in busy_set:
                    continue
                if row["id"] in conservative_tids and any(
                    paths_overlap(canon_ws, busy_ws) for busy_ws in busy_set
                ):
                    continue
                if any(paths_overlap(canon_ws, cb_ws) for cb_ws in conservative_busy_set):
                    continue
                selected = row
                break

            if selected is None:
                conn.execute("COMMIT;")
                return None

            cur = conn.execute(
                """
                UPDATE tasks
                SET status = 'running',
                    started_at = ?,
                    updated_at = ?
                WHERE id = ? AND status = 'pending' AND kind = 'shell' AND workspace_key IS NOT NULL AND workspace_key != '';
                """,
                (now, now, selected["id"]),
            )
            if cur.rowcount != 1:
                _safe_rollback(conn)
                return None

            claimed = conn.execute("SELECT * FROM tasks WHERE id = ?;", (selected["id"],)).fetchone()
            conn.execute("COMMIT;")
            return _row_to_dict(claimed) if claimed is not None else None
        except Exception:
            _safe_rollback(conn)
            raise


def set_task_pid(task_id: str, pid: int | None, bus_dir: str | Path | None = None) -> None:
    """Record or clear the active subprocess PID for a running task."""
    now = utc_now_iso()
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "UPDATE tasks SET pid = ?, updated_at = ? WHERE id = ?;",
                (pid, now, task_id),
            )
            conn.execute("COMMIT;")
        except Exception:
            _safe_rollback(conn)
            raise


def is_cancel_requested(task_id: str, bus_dir: str | Path | None = None) -> bool:
    """Return True if cancellation has been requested for the given task."""
    with _db_conn(bus_dir) as conn:
        row = conn.execute(
            "SELECT cancel_requested FROM tasks WHERE id = ?;",
            (task_id,),
        ).fetchone()
        return bool(row["cancel_requested"]) if row is not None else False


def _normalize_evidence_for_compare(raw: Any) -> str | None:
    """Canonicalize evidence JSON so dict key ordering differences do not trigger false conflicts."""
    if raw is None:
        return None
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return raw
        return json.dumps(parsed, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return json.dumps(raw, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def complete_task(
    task_id: str,
    status: str,
    exit_code: int | None,
    summary: str,
    output_lines: int | None = None,
    log_bytes: int | None = None,
    truncated: bool = False,
    evidence: dict[str, Any] | None = None,
    bus_dir: str | Path | None = None,
    log_capped: bool = False,
    readable_lines: int | None = None,
) -> CompleteTaskResult:
    """Transition a running task to a terminal state idempotently without overwriting conflicts."""
    if status not in TERMINAL_STATUSES:
        raise ValueError(f"Terminal status must be one of {TERMINAL_STATUSES}, got: {status!r}")

    evidence_json = json.dumps(evidence, ensure_ascii=False) if evidence is not None else None
    evidence_canonical = _normalize_evidence_for_compare(evidence_json)
    log_capped_int = 1 if log_capped else 0
    truncated_int = 1 if truncated else 0
    now = utc_now_iso()
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = ?,
                    exit_code = ?,
                    summary = ?,
                    output_lines = ?,
                    log_bytes = ?,
                    log_capped = ?,
                    readable_lines = ?,
                    truncated = ?,
                    evidence_json = ?,
                    pid = NULL,
                    updated_at = ?
                WHERE id = ? AND status = 'running';
                """,
                (
                    status,
                    exit_code,
                    summary,
                    output_lines,
                    log_bytes,
                    log_capped_int,
                    readable_lines,
                    truncated_int,
                    evidence_json,
                    now,
                    task_id,
                ),
            )
            result: CompleteTaskResult
            if cur.rowcount == 1:
                result = "committed"
            else:
                existing = conn.execute(
                    """
                    SELECT status, exit_code, summary, output_lines, log_bytes,
                           log_capped, readable_lines, truncated, evidence_json
                    FROM tasks
                    WHERE id = ?;
                    """,
                    (task_id,),
                ).fetchone()
                if existing is None:
                    result = "not_found"
                elif (
                    existing["status"] == status
                    and existing["exit_code"] == exit_code
                    and existing["summary"] == summary
                    and existing["output_lines"] == output_lines
                    and existing["log_bytes"] == log_bytes
                    and int(existing["log_capped"] or 0) == log_capped_int
                    and existing["readable_lines"] == readable_lines
                    and int(existing["truncated"] or 0) == truncated_int
                    and _normalize_evidence_for_compare(existing["evidence_json"]) == evidence_canonical
                ):
                    result = "already_committed"
                else:
                    result = "conflict"
            conn.execute("COMMIT;")
            return result
        except Exception:
            _safe_rollback(conn)
            raise


def get_task(task_id: str, bus_dir: str | Path | None = None) -> dict[str, Any] | None:
    """Fetch a single task record by ID."""
    with _db_conn(bus_dir) as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?;", (task_id,)).fetchone()
        return _row_to_dict(row) if row is not None else None


def list_tasks(
    limit: int = 10,
    status: str | None = None,
    cwd: str | None = None,
    workspace: str | None = None,
    bus_dir: str | Path | None = None,
) -> list[dict[str, Any]]:
    """List recent tasks ordered by creation time descending with optional status, cwd, and workspace filters."""
    if status is not None and status not in VALID_STATUSES:
        raise ValueError(f"status must be one of {VALID_STATUSES}, got: {status!r}")
    safe_limit = max(1, min(int(limit), 200))

    clauses: list[str] = []
    params: list[Any] = []
    if status is not None:
        clauses.append("status = ?")
        params.append(status)
    if cwd is not None and cwd.strip():
        clauses.append("cwd = ?")
        params.append(canonicalize_cwd(cwd))
    if workspace is not None and workspace.strip():
        clauses.append("workspace_key = ?")
        params.append(canonicalize_cwd(workspace))

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(safe_limit)

    with _db_conn(bus_dir) as conn:
        rows = conn.execute(
            f"""
            SELECT * FROM tasks
            {where_sql}
            ORDER BY created_at DESC, rowid DESC
            LIMIT ?;
            """,
            params,
        ).fetchall()
        return [_row_to_dict(r) for r in rows]


def cancel_task(task_id: str, bus_dir: str | Path | None = None) -> dict[str, Any]:
    """Cancel a pending task immediately, or signal the Worker to terminate a running task."""
    now = utc_now_iso()
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            row = conn.execute(
                "SELECT id, status, cancel_requested FROM tasks WHERE id = ?;",
                (task_id,),
            ).fetchone()
            if row is None:
                conn.execute("COMMIT;")
                return {
                    "task_id": task_id,
                    "cancelled": False,
                    "status": None,
                    "message": f"Task not found: {task_id}",
                }

            if row["status"] == "pending":
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'cancelled',
                        cancel_requested = 1,
                        exit_code = -15,
                        summary = 'Cancelled by user before execution.',
                        updated_at = ?
                    WHERE id = ? AND status = 'pending';
                    """,
                    (now, task_id),
                )
                conn.execute("COMMIT;")
                return {
                    "task_id": task_id,
                    "cancelled": True,
                    "status": "cancelled",
                    "message": "Task cancelled before execution.",
                }

            if row["status"] == "running":
                conn.execute(
                    """
                    UPDATE tasks
                    SET cancel_requested = 1,
                        updated_at = ?
                    WHERE id = ? AND status = 'running';
                    """,
                    (now, task_id),
                )
                conn.execute("COMMIT;")
                return {
                    "task_id": task_id,
                    "cancelled": True,
                    "status": "cancelling",
                    "message": "Cancellation requested for running task; Worker will terminate the process group shortly.",
                }

            conn.execute("COMMIT;")
            return {
                "task_id": task_id,
                "cancelled": False,
                "status": row["status"],
                "message": f"Cannot cancel task in '{row['status']}' state (already finished).",
            }
        except Exception:
            _safe_rollback(conn)
            raise


def _is_valid_pgid(pid: Any) -> bool:
    return isinstance(pid, int) and not isinstance(pid, bool) and 1 <= pid <= MAX_VALID_PID


def _is_pgid_alive(pid: Any) -> bool:
    if not _is_valid_pgid(pid):
        return False
    try:
        os.killpg(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except (OverflowError, ValueError, OSError):
        return False


def recover_stale_tasks(bus_dir: str | Path | None = None) -> list[dict[str, Any]]:
    """Mark leftover 'running' tasks as 'interrupted' and quarantine workspaces with still-live process groups."""
    now = utc_now_iso()
    recovered: list[dict[str, Any]] = []
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            rows = conn.execute(
                "SELECT id, cwd, pid, workspace_key FROM tasks WHERE status = 'running';"
            ).fetchall()
            for row in rows:
                try:
                    pid = row["pid"]
                    pgid_alive = _is_pgid_alive(pid)
                    ws_key = canonicalize_cwd(row["workspace_key"] or row["cwd"])
                    summary = (
                        "Worker restarted while task was running; execution outcome is unknown. "
                        "Do NOT blindly retry commands with side effects."
                    )
                    quarantined = False
                    if pgid_alive and _is_valid_pgid(pid):
                        quarantined = True
                        q_reason = (
                            f"Interrupted task {row['id']} process group pid={pid} still responds to signal 0 "
                            "(may be orphaned process or reused PID)."
                        )
                        summary += (
                            f" Process group pid={pid} still responds to signal 0; "
                            "workspace is quarantined until it exits or is unlocked via `agy-bus unlock`."
                        )
                        conn.execute(
                            """
                            INSERT OR REPLACE INTO workspace_quarantine
                                (workspace_key, task_id, pgid, quarantined_at, reason)
                            VALUES (?, ?, ?, ?, ?);
                            """,
                            (ws_key, row["id"], int(pid), now, q_reason),
                        )
                    conn.execute(
                        """
                        UPDATE tasks
                        SET status = 'interrupted',
                            pid = NULL,
                            summary = ?,
                            updated_at = ?
                        WHERE id = ? AND status = 'running';
                        """,
                        (summary, now, row["id"]),
                    )
                    recovered.append(
                        {
                            "task_id": row["id"],
                            "cwd": row["cwd"],
                            "workspace_key": ws_key,
                            "pid": pid if _is_valid_pgid(pid) else None,
                            "pgid_alive": pgid_alive,
                            "quarantined": quarantined,
                            "summary": summary,
                        }
                    )
                except Exception:
                    # Ensure one corrupt row cannot crash-loop Worker startup.
                    fallback_summary = (
                        "Worker restarted while task was running; execution outcome is unknown "
                        "(corrupt pid metadata ignored). Do NOT blindly retry commands with side effects."
                    )
                    conn.execute(
                        """
                        UPDATE tasks
                        SET status = 'interrupted',
                            pid = NULL,
                            summary = ?,
                            updated_at = ?
                        WHERE id = ? AND status = 'running';
                        """,
                        (fallback_summary, now, row["id"]),
                    )
                    recovered.append(
                        {
                            "task_id": row["id"],
                            "cwd": row["cwd"],
                            "workspace_key": row["workspace_key"],
                            "pid": None,
                            "pgid_alive": False,
                            "quarantined": False,
                            "summary": fallback_summary,
                        }
                    )
            conn.execute("COMMIT;")
            return recovered
        except Exception:
            _safe_rollback(conn)
            raise


def list_quarantined_workspaces(bus_dir: str | Path | None = None) -> list[dict[str, Any]]:
    """Return all currently quarantined workspaces persisted in SQLite."""
    with _db_conn(bus_dir) as conn:
        rows = conn.execute(
            """
            SELECT workspace_key, task_id, pgid, quarantined_at, reason
            FROM workspace_quarantine
            ORDER BY quarantined_at ASC;
            """
        ).fetchall()
    return [dict(r) for r in rows]


def refresh_quarantined_workspaces(bus_dir: str | Path | None = None) -> list[dict[str, Any]]:
    """Release quarantined workspaces whose recorded orphan process group has exited."""
    released: list[dict[str, Any]] = []
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            rows = conn.execute(
                "SELECT workspace_key, task_id, pgid, quarantined_at, reason FROM workspace_quarantine;"
            ).fetchall()
            to_delete: list[tuple[str]] = []
            for row in rows:
                if not _is_pgid_alive(row["pgid"]):
                    to_delete.append((row["workspace_key"],))
                    released.append(dict(row))
            if to_delete:
                conn.executemany(
                    "DELETE FROM workspace_quarantine WHERE workspace_key = ?;",
                    to_delete,
                )
            conn.execute("COMMIT;")
            return released
        except Exception:
            _safe_rollback(conn)
            raise


def unlock_workspace(
    workspace_key: str | None = None,
    *,
    unlock_all: bool = False,
    bus_dir: str | Path | None = None,
) -> list[str]:
    """Manually clear one quarantined workspace (or all) after user verification."""
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            if unlock_all:
                rows = conn.execute("SELECT workspace_key FROM workspace_quarantine;").fetchall()
                unlocked = [r["workspace_key"] for r in rows]
                conn.execute("DELETE FROM workspace_quarantine;")
                conn.execute("COMMIT;")
                return unlocked
            if not workspace_key or not workspace_key.strip():
                conn.execute("COMMIT;")
                return []
            target = canonicalize_cwd(workspace_key)
            cur = conn.execute(
                "DELETE FROM workspace_quarantine WHERE workspace_key = ?;",
                (target,),
            )
            conn.execute("COMMIT;")
            return [target] if cur.rowcount > 0 else []
        except Exception:
            _safe_rollback(conn)
            raise


def count_legacy_tasks(bus_dir: str | Path | None = None) -> dict[str, int]:
    """Count total and pending legacy non-shell tasks in bus.db."""
    with _db_conn(bus_dir) as conn:
        total_row = conn.execute(
            "SELECT COUNT(*) AS cnt FROM tasks WHERE COALESCE(kind, '') != 'shell';"
        ).fetchone()
        pending_row = conn.execute(
            "SELECT COUNT(*) AS cnt FROM tasks WHERE status = 'pending' AND COALESCE(kind, '') != 'shell';"
        ).fetchone()
        return {
            "total": int(total_row["cnt"]) if total_row else 0,
            "pending": int(pending_row["cnt"]) if pending_row else 0,
        }


def prune_tasks(
    keep_days: int = 14,
    keep_min: int = 50,
    dry_run: bool = False,
    bus_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Prune old terminal tasks and safely derived log files while keeping keep_min newest tasks."""
    safe_days = max(0, int(keep_days))
    safe_min = max(0, int(keep_min))
    cutoff = (datetime.now(timezone.utc) - timedelta(days=safe_days)).isoformat(timespec="milliseconds")
    logs_dir = get_logs_dir(bus_dir)
    placeholders = ",".join("?" for _ in TERMINAL_STATUSES)

    if dry_run:
        try:
            conn = connect_db_readonly(bus_dir)
        except FileNotFoundError:
            return {"deleted_tasks": 0, "deleted_logs": 0, "freed_bytes": 0,
                    "dry_run": True, "keep_days": safe_days, "keep_min": safe_min}
        connection = conn
    else:
        connection = None

    @contextmanager
    def prune_connection() -> Iterator[sqlite3.Connection]:
        if connection is not None:
            try:
                yield connection
            finally:
                connection.close()
        else:
            with _db_conn(bus_dir) as active:
                yield active

    with prune_connection() as conn:
        try:
            conn.execute("BEGIN;" if dry_run else "BEGIN IMMEDIATE;")
            keep_rows = conn.execute(
                """
                SELECT id FROM tasks
                ORDER BY created_at DESC, rowid DESC
                LIMIT ?;
                """,
                (safe_min,),
            ).fetchall()
            keep_ids = {r["id"] for r in keep_rows}

            candidates = conn.execute(
                f"""
                SELECT id, log_path FROM tasks
                WHERE status IN ({placeholders})
                  AND updated_at < ?;
                """,
                (*TERMINAL_STATUSES, cutoff),
            ).fetchall()

            to_delete = [r for r in candidates if r["id"] not in keep_ids]
            deleted_tasks = len(to_delete)
            deleted_logs = 0
            freed_bytes = 0

            for row in to_delete:
                if logs_dir.is_symlink():
                    continue
                if not validate_task_id(row["id"]):
                    # Strictly derive log paths from validated task_id; never trust raw DB log_path.
                    continue
                log_file = derive_log_path(row["id"], bus_dir)

                if log_file.is_file() and not log_file.is_symlink():
                    try:
                        size = log_file.stat().st_size
                    except OSError:
                        size = 0
                    freed_bytes += size
                    deleted_logs += 1
                    if not dry_run:
                        try:
                            log_file.unlink()
                        except OSError:
                            pass

            if not dry_run and to_delete:
                conn.executemany(
                    "DELETE FROM tasks WHERE id = ?;",
                    [(r["id"],) for r in to_delete],
                )
            conn.execute("COMMIT;")
        except Exception:
            _safe_rollback(conn)
            raise

    return {
        "deleted_tasks": deleted_tasks,
        "deleted_logs": deleted_logs,
        "freed_bytes": freed_bytes,
        "dry_run": bool(dry_run),
        "keep_days": safe_days,
        "keep_min": safe_min,
    }
