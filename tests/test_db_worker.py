"""Tests for agy_bus.db and agy_bus.worker: security perms, flock, idempotency, mutex, recovery."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import stat
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from agy_bus import db, worker as worker_mod
from agy_bus.worker import HostCommandWorker, WorkerConfig, acquire_worker_lock, release_worker_lock


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _start_worker_thread(config: WorkerConfig) -> tuple[HostCommandWorker, threading.Thread]:
    w = HostCommandWorker(config)
    t = threading.Thread(target=w.run_forever, daemon=True)
    t.start()
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if db.read_host_state(config.bus_dir) is not None:
            break
        time.sleep(0.02)
    return w, t


def _wait_terminal(task_id: str, bus_dir: Path, timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        task = db.get_task(task_id, bus_dir=bus_dir)
        if task and task["status"] in db.TERMINAL_STATUSES:
            return task
        time.sleep(0.05)
    raise AssertionError(f"Task {task_id} did not reach terminal state within {timeout}s")


def test_private_permissions_and_task_id_validation(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    db_path = db.init_db(bus_dir)
    assert _mode(bus_dir) == 0o700
    assert _mode(db.get_logs_dir(bus_dir)) == 0o700
    assert _mode(db_path) == 0o600

    state_path = db.write_host_state({"worker_version": "2.0.0"}, bus_dir=bus_dir)
    assert _mode(state_path) == 0o600

    marker = db.request_env_refresh(bus_dir)
    assert _mode(marker) == 0o600

    for bad_id in ("../evil", "task_123_abc", "task_abc_12345678", "task_1_12345678\n"):
        assert db.validate_task_id(bad_id) is False
        with pytest.raises(ValueError):
            db.derive_log_path(bad_id, bus_dir)

    good_id = "task_1700000000_deadbeef"
    assert db.validate_task_id(good_id) is True
    assert db.derive_log_path(good_id, bus_dir) == db.get_logs_dir(bus_dir) / f"{good_id}.log"


def test_single_instance_flock_rejects_second_worker(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    fh = acquire_worker_lock(bus_dir)
    try:
        assert _mode(db.get_worker_lock_path(bus_dir)) == 0o600
        with pytest.raises(RuntimeError, match="already holds lock"):
            acquire_worker_lock(bus_dir)
    finally:
        release_worker_lock(fh)

    fh2 = acquire_worker_lock(bus_dir)
    release_worker_lock(fh2)


def test_request_id_idempotency_sequential_and_concurrent(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()

    t1, d1 = db.enqueue_command("echo first", str(work), request_id="req-abc-123", bus_dir=bus_dir)
    t2, d2 = db.enqueue_command("echo first", str(work), request_id="req-abc-123", bus_dir=bus_dir)
    assert d1 is False
    assert d2 is True
    assert t1["task_id"] == t2["task_id"]
    with pytest.raises(db.RequestIdConflictError):
        db.enqueue_command("echo second", str(work), request_id="req-abc-123", bus_dir=bus_dir)

    with pytest.raises(ValueError):
        db.enqueue_command("echo bad", str(work), request_id="has space", bus_dir=bus_dir)
    with pytest.raises(ValueError):
        db.enqueue_command("echo bad", str(work), request_id="x" * 129, bus_dir=bus_dir)
    with pytest.raises(ValueError):
        db.enqueue_command("echo rel", "relative/dir", bus_dir=bus_dir)

    def _submit(_: int):
        return db.enqueue_command("echo race", str(work), request_id="race-key-1", bus_dir=bus_dir)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_submit, range(8)))
    ids = {r[0]["task_id"] for r in results}
    dedups = [r[1] for r in results]
    assert len(ids) == 1
    assert dedups.count(False) == 1
    assert dedups.count(True) == 7


def test_recover_stale_tasks_marks_interrupted_and_checks_pgid(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()

    t_dead, _ = db.enqueue_command("echo dead", str(work), workspace_key=str(work), bus_dir=bus_dir)
    t_live, _ = db.enqueue_command("sleep 10", str(work), workspace_key=str(work), bus_dir=bus_dir)
    claimed_dead = db.claim_next_task(bus_dir=bus_dir)
    assert claimed_dead is not None
    db.set_task_pid(t_dead["task_id"], 999999, bus_dir=bus_dir)

    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(10)"],
        start_new_session=True,
    )
    try:
        conn = db.connect_db(bus_dir)
        try:
            conn.execute(
                "UPDATE tasks SET status = 'running', pid = ? WHERE id = ?;",
                (proc.pid, t_live["task_id"]),
            )
        finally:
            conn.close()

        recovered = db.recover_stale_tasks(bus_dir=bus_dir)
        by_id = {item["task_id"]: item for item in recovered}
        assert set(by_id) == {t_dead["task_id"], t_live["task_id"]}
        assert by_id[t_dead["task_id"]]["pgid_alive"] is False
        assert by_id[t_live["task_id"]]["pgid_alive"] is True

        dead_row = db.get_task(t_dead["task_id"], bus_dir=bus_dir)
        live_row = db.get_task(t_live["task_id"], bus_dir=bus_dir)
        assert dead_row["status"] == "interrupted"
        assert dead_row["pid"] is None
        assert "Do NOT blindly retry" in dead_row["summary"]
        assert str(proc.pid) in live_row["summary"]
    finally:
        proc.terminate()
        proc.wait(timeout=3)


def test_v03_db_migration_preserves_history_and_rejects_pending_legacy(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    bus_dir.mkdir(parents=True)
    db_path = bus_dir / "bus.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE tasks (
            id TEXT PRIMARY KEY,
            prompt TEXT NOT NULL,
            cwd TEXT NOT NULL,
            mode TEXT NOT NULL DEFAULT 'accept-edits',
            use_sandbox INTEGER NOT NULL DEFAULT 1,
            conversation_id TEXT,
            status TEXT NOT NULL DEFAULT 'pending',
            exit_code INTEGER,
            summary TEXT,
            log_path TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        INSERT INTO tasks (id, prompt, cwd, status, exit_code, summary, log_path, created_at, updated_at)
        VALUES ('task_1700000001_aaaaaaaa', 'old done agy task', '/tmp', 'done', 0, 'ok', '/tmp/old.log', '2026-01-01T00:00:00.000+00:00', '2026-01-01T00:00:01.000+00:00');
        """
    )
    conn.execute(
        """
        INSERT INTO tasks (id, prompt, cwd, status, exit_code, summary, log_path, created_at, updated_at)
        VALUES ('task_1700000002_bbbbbbbb', 'touch /tmp/SHOULD_NOT_RUN', '/tmp', 'pending', NULL, NULL, '/tmp/p.log', '2026-01-01T00:01:00.000+00:00', '2026-01-01T00:01:00.000+00:00');
        """
    )
    conn.commit()
    conn.close()

    # Reset cache isn't needed for a fresh tmp path.
    db.init_db(bus_dir)
    old_done = db.get_task("task_1700000001_aaaaaaaa", bus_dir=bus_dir)
    assert old_done is not None
    assert old_done["status"] == "done"
    assert old_done["kind"] == "agy"
    assert old_done["evidence"] is None

    counts = db.count_legacy_tasks(bus_dir)
    assert counts == {"total": 2, "pending": 1}

    rejected = db.reject_legacy_tasks(bus_dir)
    assert rejected == 1
    old_pending = db.get_task("task_1700000002_bbbbbbbb", bus_dir=bus_dir)
    assert old_pending["status"] == "failed"
    assert old_pending["exit_code"] == -4

    work = tmp_path / "work"
    work.mkdir()
    new_task, dedup = db.enqueue_command("echo v2", str(work), bus_dir=bus_dir)
    assert dedup is False
    assert new_task["kind"] == "shell"
    # P1-1: workspace_key stays NULL until Worker resolves Git worktree root.
    assert new_task["workspace_key"] is None
    assert db.claim_next_task(bus_dir=bus_dir) is None
    db.update_task_workspace_keys({new_task["task_id"]: os.path.realpath(work)}, bus_dir=bus_dir)
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == new_task["task_id"]


def test_v03_pending_shell_task_cancelled_on_upgrade_and_never_executed(tmp_path: Path) -> None:
    """T08: Hours-old v0.3 pending shell task (no queue_expires_at) must not silently run after upgrade."""
    bus_dir = tmp_path / "bus"
    bus_dir.mkdir(parents=True)
    work = tmp_path / "work"
    work.mkdir()
    marker = tmp_path / "SHOULD_NOT_EXIST"
    db_path = bus_dir / "bus.db"

    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE tasks (
            id TEXT PRIMARY KEY,
            kind TEXT NOT NULL DEFAULT 'agy',
            prompt TEXT NOT NULL,
            cwd TEXT NOT NULL,
            mode TEXT NOT NULL DEFAULT 'shell',
            use_sandbox INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'pending',
            exit_code INTEGER,
            summary TEXT,
            log_path TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        INSERT INTO tasks (id, kind, prompt, cwd, status, exit_code, summary, log_path, created_at, updated_at)
        VALUES (
            'task_1700000010_cccccccc',
            'shell',
            ?,
            ?,
            'pending',
            NULL,
            NULL,
            ?,
            '2026-01-01T00:00:00.000+00:00',
            '2026-01-01T00:00:00.000+00:00'
        );
        """,
        (f"touch {marker}", str(work), str(bus_dir / "logs" / "task_1700000010_cccccccc.log")),
    )
    conn.execute(
        """
        INSERT INTO tasks (id, kind, prompt, cwd, status, exit_code, summary, log_path, created_at, updated_at)
        VALUES (
            'task_1700000011_dddddddd',
            'shell',
            'echo history',
            ?,
            'done',
            0,
            'history\n',
            ?,
            '2026-01-01T00:01:00.000+00:00',
            '2026-01-01T00:01:01.000+00:00'
        );
        """,
        (str(work), str(bus_dir / "logs" / "task_1700000011_dddddddd.log")),
    )
    conn.commit()
    conn.close()

    db.init_db(bus_dir)
    migrated_pending = db.get_task("task_1700000010_cccccccc", bus_dir=bus_dir)
    migrated_done = db.get_task("task_1700000011_dddddddd", bus_dir=bus_dir)
    assert migrated_pending is not None
    assert migrated_pending["status"] == "cancelled"
    assert migrated_pending["exit_code"] == -15
    assert "v0.3" in (migrated_pending["summary"] or "")
    assert migrated_done is not None and migrated_done["status"] == "done"

    # Starting a real Worker must not claim or execute the migrated task.
    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=1, skip_shell_probe=True, notify=False)
    w, thread = _start_worker_thread(cfg)
    try:
        time.sleep(0.3)
    finally:
        w.stop()
        thread.join(timeout=5)
    assert not marker.exists()


def test_request_id_conflict_and_command_cwd_validation(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()

    t1, d1 = db.enqueue_command("echo one", str(work), timeout_seconds=30, request_id="k1", bus_dir=bus_dir)
    assert d1 is False
    # Exact replay succeeds idempotently
    t1_replay, d1_replay = db.enqueue_command("echo one", str(work), timeout_seconds=30, request_id="k1", bus_dir=bus_dir)
    assert d1_replay is True and t1_replay["task_id"] == t1["task_id"]

    # Different command/cwd/timeout raises RequestIdConflictError
    with pytest.raises(db.RequestIdConflictError) as exc_info:
        db.enqueue_command("echo two", str(work), timeout_seconds=30, request_id="k1", bus_dir=bus_dir)
    assert exc_info.value.existing_task_id == t1["task_id"]

    # P2-5: control chars in cwd and oversized command rejected
    with pytest.raises(ValueError, match="control"):
        db.enqueue_command("echo ok", f"{work}\nevil", bus_dir=bus_dir)
    with pytest.raises(ValueError, match="maximum size"):
        db.enqueue_command("x" * (db.MAX_COMMAND_BYTES + 1), str(work), bus_dir=bus_dir)


def test_recover_stale_tasks_handles_poison_pids(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    db.init_db(bus_dir)
    conn = db.connect_db(bus_dir)
    try:
        for idx, bad_pid in enumerate((99999999999999999, -1, 0)):
            conn.execute(
                """
                INSERT INTO tasks (id, kind, prompt, cwd, mode, use_sandbox, status, pid, log_path, created_at, updated_at)
                VALUES (?, 'shell', 'x', ?, 'shell', 0, 'running', ?, '/tmp/x.log', '2026-01-01T00:00:00.000+00:00', '2026-01-01T00:00:00.000+00:00');
                """,
                (f"task_170000000{idx}_12345678", str(work), bad_pid),
            )
    finally:
        conn.close()
    recovered = db.recover_stale_tasks(bus_dir=bus_dir)
    assert len(recovered) == 3
    for item in recovered:
        assert item["pgid_alive"] is False
        assert db.get_task(item["task_id"], bus_dir=bus_dir)["status"] == "interrupted"


def test_expire_queued_tasks_handles_malformed_timestamp(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    t, _ = db.enqueue_command("echo bad-ttl", str(work), bus_dir=bus_dir)
    db.update_task_workspace_keys({t["task_id"]: os.path.realpath(work)}, bus_dir=bus_dir)
    conn = db.connect_db(bus_dir)
    try:
        conn.execute("UPDATE tasks SET queue_expires_at = 'not-a-timestamp' WHERE id = ?;", (t["task_id"],))
    finally:
        conn.close()
    # claim_next_task refuses malformed queue_expires_at too
    assert db.claim_next_task(bus_dir=bus_dir) is None
    assert db.expire_queued_tasks(bus_dir=bus_dir) == 1
    row = db.get_task(t["task_id"], bus_dir=bus_dir)
    assert row["status"] == "cancelled"
    assert "malformed" in row["summary"].lower()


def test_worker_term_ignoring_grandchild_and_background_stdout_holder(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
    w, th = _start_worker_thread(cfg)
    grandchild_pid_file = tmp_path / "gc.pid"
    bg_holder_pid_file = tmp_path / "bg.pid"
    try:
        # P1-2: cancel kills TERM-ignoring grandchild cleanly
        cmd_term = (
            f"bash -c 'trap \"\" TERM; sleep 30' & echo $! > {grandchild_pid_file}; "
            "trap '' TERM; wait"
        )
        t_c, _ = db.enqueue_command(cmd_term, str(work), timeout_seconds=20, bus_dir=bus_dir)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not grandchild_pid_file.exists():
            time.sleep(0.05)
        assert grandchild_pid_file.exists()
        gc_pid = int(grandchild_pid_file.read_text().strip())
        db.cancel_task(t_c["task_id"], bus_dir=bus_dir)
        r_c = _wait_terminal(t_c["task_id"], bus_dir, timeout=8.0)
        assert r_c["status"] == "cancelled"
        time.sleep(0.15)
        with pytest.raises(ProcessLookupError):
            os.kill(gc_pid, 0)

        # P2-9: background child holding stdout open finishes well under 1.5s, zero leaked threads
        threads_before = threading.active_count()
        t_bg, _ = db.enqueue_command(
            f"(sleep 25 & echo $! > {bg_holder_pid_file}; echo done)",
            str(work),
            timeout_seconds=10,
            bus_dir=bus_dir,
        )
        t0 = time.monotonic()
        r_bg = _wait_terminal(t_bg["task_id"], bus_dir, timeout=5.0)
        elapsed = time.monotonic() - t0
        assert r_bg["status"] == "done"
        assert "done" in r_bg["summary"]
        assert elapsed < 1.5, f"Background stdout holder delayed completion by {elapsed:.2f}s"
        assert threading.active_count() <= threads_before
    finally:
        w.stop()
        th.join(timeout=5)
        if bg_holder_pid_file.exists():
            try:
                os.kill(int(bg_holder_pid_file.read_text().strip()), 9)
            except (OSError, ValueError):
                pass
        if grandchild_pid_file.exists():
            try:
                os.kill(int(grandchild_pid_file.read_text().strip()), 9)
            except (OSError, ValueError):
                pass


def test_queue_ttl_expiry(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    task, _ = db.enqueue_command("echo late", str(work), queue_ttl_seconds=1, bus_dir=bus_dir)
    future_iso = (datetime.now(timezone.utc) + timedelta(seconds=10)).isoformat(timespec="milliseconds")
    assert db.expire_queued_tasks(now_iso=future_iso, bus_dir=bus_dir) == 1
    row = db.get_task(task["task_id"], bus_dir=bus_dir)
    assert row["status"] == "cancelled"
    assert row["exit_code"] == -15
    assert "expired" in row["summary"].lower()


def test_prune_tasks_never_deletes_outside_logs_dir(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    db.init_db(bus_dir)
    outside = tmp_path / "precious.txt"
    outside.write_text("keep me", encoding="utf-8")

    conn = db.connect_db(bus_dir)
    try:
        conn.execute(
            """
            INSERT INTO tasks (id, kind, prompt, cwd, mode, use_sandbox, status, exit_code, summary, log_path, created_at, updated_at)
            VALUES ('bad-id', 'shell', 'x', '/tmp', 'shell', 0, 'done', 0, 'ok', ?, '2020-01-01T00:00:00.000+00:00', '2020-01-01T00:00:00.000+00:00');
            """,
            (str(outside),),
        )
    finally:
        conn.close()

    res = db.prune_tasks(keep_days=1, keep_min=0, bus_dir=bus_dir)
    assert res["deleted_tasks"] == 1
    assert res["deleted_logs"] == 0
    assert outside.exists()


def test_worker_serializes_subdir_and_parallelizes_worktrees(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
    (repo / "f.txt").write_text("x\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True)

    sub = repo / "sub"
    sub.mkdir()
    wt = tmp_path / "wt2"
    subprocess.run(["git", "-C", str(repo), "worktree", "add", "-q", "-b", "b2", str(wt)], check=True)

    trace = tmp_path / "trace.jsonl"
    py = sys.executable

    def _trace_cmd(tag: str) -> str:
        return (
            f"{py} -c \"import json,time; s=time.time(); time.sleep(0.45); e=time.time(); "
            f"open({str(trace)!r},'a').write(json.dumps({{'tag':{tag!r},'s':s,'e':e}})+'\\n')\""
        )

    t_repo, _ = db.enqueue_command(_trace_cmd("repo"), str(repo), bus_dir=bus_dir)
    t_sub, _ = db.enqueue_command(_trace_cmd("sub"), str(sub), bus_dir=bus_dir)
    t_wt, _ = db.enqueue_command(_trace_cmd("wt"), str(wt), bus_dir=bus_dir)

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.1,
        max_workers=2,
        skip_shell_probe=True,
        notify=False,
    )
    w, th = _start_worker_thread(cfg)
    try:
        for t in (t_repo, t_sub, t_wt):
            row = _wait_terminal(t["task_id"], bus_dir, timeout=10.0)
            assert row["status"] == "done"
            assert _mode(db.derive_log_path(t["task_id"], bus_dir)) == 0o600
    finally:
        w.stop()
        th.join(timeout=5)

    events = {json.loads(line)["tag"]: json.loads(line) for line in trace.read_text().splitlines()}
    # repo and sub must NOT overlap
    assert events["repo"]["e"] <= events["sub"]["s"] + 0.05 or events["sub"]["e"] <= events["repo"]["s"] + 0.05
    # wt must overlap with one of repo/sub (proves concurrency across distinct worktrees)
    overlaps_repo = events["wt"]["s"] < events["repo"]["e"] and events["repo"]["s"] < events["wt"]["e"]
    overlaps_sub = events["wt"]["s"] < events["sub"]["e"] and events["sub"]["s"] < events["wt"]["e"]
    assert overlaps_repo or overlaps_sub


def test_worker_p1_1_race_repo_and_subdir_never_overlap_while_polling(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "race-repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
    (repo / "f.txt").write_text("x\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True)
    sub = repo / "sub"
    sub.mkdir()

    trace = tmp_path / "race_trace.jsonl"
    py = sys.executable

    def _cmd(tag: str) -> str:
        return (
            f"{py} -c \"import json,time; s=time.time(); time.sleep(0.12); e=time.time(); "
            f"open({str(trace)!r},'a').write(json.dumps({{'tag':{tag!r},'s':s,'e':e}})+'\\n')\""
        )

    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.5, max_workers=2, skip_shell_probe=True, notify=False)
    w, th = _start_worker_thread(cfg)
    try:
        tasks = []
        for idx in range(6):
            tasks.append(db.enqueue_command(_cmd(f"repo-{idx}"), str(repo), bus_dir=bus_dir)[0])
            tasks.append(db.enqueue_command(_cmd(f"sub-{idx}"), str(sub), bus_dir=bus_dir)[0])
        for t in tasks:
            row = _wait_terminal(t["task_id"], bus_dir, timeout=15.0)
            assert row["status"] == "done"
    finally:
        w.stop()
        th.join(timeout=5)

    events = [json.loads(line) for line in trace.read_text().splitlines()]
    assert len(events) == 12
    for i, a in enumerate(events):
        for b in events[i + 1 :]:
            assert a["e"] <= b["s"] + 0.02 or b["e"] <= a["s"] + 0.02, f"Overlap detected: {a} vs {b}"


def test_worker_timeout_cancel_guards_and_refresh_env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus"
    allowed = tmp_path / "allowed"
    allowed.mkdir()
    evil = tmp_path / "allowed-evil"
    evil.mkdir()
    pid_file = tmp_path / "child.pid"

    notifications: list[tuple[str, str]] = []
    monkeypatch.setattr(worker_mod, "send_notification", lambda title, message: notifications.append((title, message)))

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.1,
        max_workers=2,
        task_timeout=10,
        allow_host_commands=True,
        allowed_roots=[str(allowed)],
        skip_shell_probe=True,
        notify=True,
        notify_min_seconds=25.0,
    )
    w, th = _start_worker_thread(cfg)
    try:
        # 1. Blocked root
        t_block, _ = db.enqueue_command("echo nope", str(evil), bus_dir=bus_dir)
        r_block = _wait_terminal(t_block["task_id"], bus_dir)
        assert r_block["status"] == "failed"
        assert r_block["exit_code"] == -3

        # 2. Timeout terminates whole process group
        t_to, _ = db.enqueue_command(
            f"sleep 10 & echo $! > {pid_file}; wait",
            str(allowed),
            timeout_seconds=1,
            bus_dir=bus_dir,
        )
        r_to = _wait_terminal(t_to["task_id"], bus_dir, timeout=8.0)
        assert r_to["status"] == "timed_out"
        assert r_to["exit_code"] == 124
        if pid_file.exists():
            child_pid = int(pid_file.read_text().strip())
            time.sleep(0.1)
            with pytest.raises(ProcessLookupError):
                os.kill(child_pid, 0)

        # 3. Cancel running task
        t_cancel, _ = db.enqueue_command("sleep 10", str(allowed), timeout_seconds=15, bus_dir=bus_dir)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            cur = db.get_task(t_cancel["task_id"], bus_dir=bus_dir)
            if cur and cur["status"] == "running":
                break
            time.sleep(0.05)
        db.cancel_task(t_cancel["task_id"], bus_dir=bus_dir)
        r_cancel = _wait_terminal(t_cancel["task_id"], bus_dir, timeout=8.0)
        assert r_cancel["status"] == "cancelled"

        # 4. stdin is closed (DEVNULL)
        t_stdin, _ = db.enqueue_command("cat && echo EOF_OK", str(allowed), bus_dir=bus_dir)
        r_stdin = _wait_terminal(t_stdin["task_id"], bus_dir)
        assert r_stdin["status"] == "done"
        assert "EOF_OK" in r_stdin["summary"]

        # 5. Short tasks must NOT notify (< 25s)
        assert notifications == []

        # 6. refresh_env.request updates host_state.json
        before = db.read_host_state(bus_dir)["env_refreshed_at"]
        time.sleep(0.02)
        db.request_env_refresh(bus_dir)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            after = db.read_host_state(bus_dir)["env_refreshed_at"]
            if after != before and not db.get_env_refresh_marker_path(bus_dir).exists():
                break
            time.sleep(0.05)
        assert after != before
    finally:
        w.stop()
        th.join(timeout=5)


def test_worker_allow_host_commands_disabled(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.1,
        allow_host_commands=False,
        skip_shell_probe=True,
        notify=False,
    )
    w, th = _start_worker_thread(cfg)
    try:
        t, _ = db.enqueue_command("echo forbidden", str(work), bus_dir=bus_dir)
        r = _wait_terminal(t["task_id"], bus_dir)
        assert r["status"] == "failed"
        assert r["exit_code"] == -3
        assert "AGY_ALLOW_HOST_COMMANDS=0" in r["summary"]
    finally:
        w.stop()
        th.join(timeout=5)


def test_worker_notification_threshold_fires_when_exceeded(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    notifications: list[tuple[str, str]] = []
    monkeypatch.setattr(worker_mod, "send_notification", lambda title, message: notifications.append((title, message)))

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.1,
        skip_shell_probe=True,
        notify=True,
        notify_min_seconds=0.1,
    )
    w, th = _start_worker_thread(cfg)
    try:
        t, _ = db.enqueue_command("sleep 0.2 && echo done", str(work), bus_dir=bus_dir)
        r = _wait_terminal(t["task_id"], bus_dir)
        assert r["status"] == "done"
    finally:
        w.stop()
        th.join(timeout=5)
    # Assert after Worker thread finishes execute_task() (send_notification runs post-complete_task).
    assert len(notifications) == 1
    assert "done" in notifications[0][0]


def test_t04_live_orphan_quarantines_workspace_across_restarts_and_auto_releases(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T04: Surviving orphan pgid persists workspace quarantine across restarts until exit or unlock."""
    from agy_bus import cli, mcp_server

    bus_dir = tmp_path / "bus"
    work_a = tmp_path / "work_a"
    work_b = tmp_path / "work_b"
    work_a.mkdir()
    work_b.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    orphan = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        start_new_session=True,
    )
    try:
        t_stale, _ = db.enqueue_command(
            "sleep 30",
            str(work_a),
            workspace_key=str(work_a),
            bus_dir=bus_dir,
        )
        conn = db.connect_db(bus_dir)
        try:
            conn.execute(
                "UPDATE tasks SET status='running', pid=?, started_at=? WHERE id=?;",
                (orphan.pid, db.utc_now_iso(), t_stale["task_id"]),
            )
        finally:
            conn.close()

        # Worker #1 recovers stale task -> quarantines work_a while work_b still runs cleanly.
        cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
        w1, th1 = _start_worker_thread(cfg)
        try:
            t_a, _ = db.enqueue_command("echo blocked-in-a", str(work_a), bus_dir=bus_dir)
            t_b, _ = db.enqueue_command("echo runs-in-b", str(work_b), bus_dir=bus_dir)
            r_b = _wait_terminal(t_b["task_id"], bus_dir, timeout=5.0)
            assert r_b["status"] == "done"
            time.sleep(0.25)
            # Task in quarantined work_a MUST stay pending.
            state_a = db.get_task(t_a["task_id"], bus_dir=bus_dir)
            assert state_a is not None and state_a["status"] == "pending"

            host_info = mcp_server.get_host_info(cwd=str(work_a))
            assert host_info.get("cwd_quarantined") is True
            assert len(host_info.get("quarantined_workspaces", [])) == 1

            status_a = asyncio.run(mcp_server.get_task_status(t_a["task_id"], wait_seconds=0))
            assert "quarantined" in (status_a.get("hint") or "").lower()
        finally:
            w1.stop()
            th1.join(timeout=5)

        # Worker #2 restarts while orphan is still alive -> quarantine persists!
        w2, th2 = _start_worker_thread(cfg)
        try:
            time.sleep(0.25)
            state_a2 = db.get_task(t_a["task_id"], bus_dir=bus_dir)
            assert state_a2 is not None and state_a2["status"] == "pending"

            # Once orphan exits, Worker auto-releases quarantine and runs t_a.
            orphan.terminate()
            orphan.wait(timeout=3)
            r_a = _wait_terminal(t_a["task_id"], bus_dir, timeout=5.0)
            assert r_a["status"] == "done"
            assert "blocked-in-a" in r_a["summary"]
            assert db.list_quarantined_workspaces(bus_dir) == []
        finally:
            w2.stop()
            th2.join(timeout=5)

        # Verify manual CLI unlock also works for a quarantined workspace.
        orphan2 = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True,
        )
        try:
            t_stale2, _ = db.enqueue_command("sleep 30", str(work_a), workspace_key=str(work_a), bus_dir=bus_dir)
            conn = db.connect_db(bus_dir)
            try:
                conn.execute(
                    "UPDATE tasks SET status='running', pid=?, started_at=? WHERE id=?;",
                    (orphan2.pid, db.utc_now_iso(), t_stale2["task_id"]),
                )
            finally:
                conn.close()
            db.recover_stale_tasks(bus_dir=bus_dir)
            assert len(db.list_quarantined_workspaces(bus_dir)) == 1
            assert cli._cmd_unlock(str(work_a), unlock_all=False) == 0
            assert db.list_quarantined_workspaces(bus_dir) == []
        finally:
            orphan2.terminate()
            orphan2.wait(timeout=3)
    finally:
        if orphan.poll() is None:
            orphan.terminate()
            orphan.wait(timeout=3)


def test_t05_t06_background_child_cleaned_on_normal_exit_and_cancel_race(tmp_path: Path) -> None:
    """T05 & T06: Background children in task pgid are cleaned on normal exit and cancel/exit races."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
    w, th = _start_worker_thread(cfg)
    try:
        # T05: Shell exits 0 while a TERM-ignoring background child is still alive in the same pgid.
        pid_file = tmp_path / "lingering.pid"
        t_bg, _ = db.enqueue_command(
            f"(bash -c 'trap \"\" TERM; sleep 30' & echo $! > {pid_file}; echo done)",
            str(work),
            timeout_seconds=10,
            bus_dir=bus_dir,
        )
        r_bg = _wait_terminal(t_bg["task_id"], bus_dir, timeout=6.0)
        assert r_bg["status"] == "done"
        assert "done" in r_bg["summary"]
        assert pid_file.exists()
        bg_pid = int(pid_file.read_text().strip())
        time.sleep(0.1)
        with pytest.raises(ProcessLookupError):
            os.kill(bg_pid, 0)

        # T06: Cancel racing against rapid shell exit never leaves running tasks or surviving children.
        race_pid_file = tmp_path / "race.pid"
        t_race, _ = db.enqueue_command(
            f"sleep 30 & echo $! > {race_pid_file}; sleep 0.08; echo raced",
            str(work),
            timeout_seconds=10,
            bus_dir=bus_dir,
        )
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not race_pid_file.exists():
            time.sleep(0.01)
        db.cancel_task(t_race["task_id"], bus_dir=bus_dir)
        r_race = _wait_terminal(t_race["task_id"], bus_dir, timeout=6.0)
        assert r_race["status"] in ("done", "cancelled")
        if race_pid_file.exists():
            race_pid = int(race_pid_file.read_text().strip())
            time.sleep(0.1)
            with pytest.raises(ProcessLookupError):
                os.kill(race_pid, 0)
    finally:
        w.stop()
        th.join(timeout=5)


def test_t07_worker_queue_ttl_governs_mcp_enqueued_tasks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T07: Worker's AGY_QUEUE_TTL enforces expiry even when MCP Bridge has no AGY_QUEUE_TTL set."""
    from agy_bus import mcp_server

    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.delenv("AGY_QUEUE_TTL", raising=False)

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.05,
        max_workers=1,
        queue_ttl=1,
        skip_shell_probe=True,
        notify=False,
    )
    w, th = _start_worker_thread(cfg)
    try:
        # Block workspace for 2.2s, then enqueue second task via MCP Bridge (no bridge AGY_QUEUE_TTL).
        t1 = asyncio.run(mcp_server.run_host_command("sleep 2.2 && echo first", str(work), wait_seconds=0))
        time.sleep(0.25)
        t2 = asyncio.run(mcp_server.run_host_command("echo should-expire", str(work), wait_seconds=0))
        raw_t2 = db.get_task(t2["task_id"], bus_dir=bus_dir)
        assert raw_t2 is not None and raw_t2["queue_expires_at"] is None

        r2 = _wait_terminal(t2["task_id"], bus_dir, timeout=5.0)
        assert r2["status"] == "cancelled"
        assert "expired" in (r2["summary"] or "").lower()

        r1 = _wait_terminal(t1["task_id"], bus_dir, timeout=5.0)
        assert r1["status"] == "done"
    finally:
        w.stop()
        th.join(timeout=5)


def test_t10_post_popen_exception_cleans_up_spawned_process_group(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T10: If persisting PID fails after Popen, Worker must terminate the spawned process group."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    pid_file = tmp_path / "spawned.pid"
    seen_pid: list[int] = []

    def _boom_set_pid(task_id: str, pid: int, bus_dir: str | Path | None = None) -> None:
        seen_pid.append(pid)
        raise RuntimeError("simulated DB failure right after Popen")

    monkeypatch.setattr(db, "set_task_pid", _boom_set_pid)

    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=1, skip_shell_probe=True, notify=False)
    w, th = _start_worker_thread(cfg)
    try:
        t, _ = db.enqueue_command(
            f"echo $$ > {pid_file}; sleep 30",
            str(work),
            timeout_seconds=10,
            bus_dir=bus_dir,
        )
        r = _wait_terminal(t["task_id"], bus_dir, timeout=6.0)
        assert r["status"] == "failed"
        assert r["exit_code"] == -1
        assert "simulated DB failure" in (r["summary"] or "")
        assert len(seen_pid) == 1
        time.sleep(0.15)
        with pytest.raises(ProcessLookupError):
            os.killpg(seen_pid[0], 0)
    finally:
        w.stop()
        th.join(timeout=5)
