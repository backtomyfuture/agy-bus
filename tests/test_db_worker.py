"""Tests for agy_bus.db and agy_bus.worker: security perms, flock, idempotency, mutex, recovery."""

from __future__ import annotations

import asyncio
import json
import logging
import multiprocessing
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

            host_info_call = asyncio.run(mcp_server.get_host_info(cwd=str(work_a)))
            assert host_info_call.isError is False
            host_info = json.loads(host_info_call.content[0].text)
            assert host_info.get("cwd_quarantined") is True
            assert len(host_info.get("quarantined_workspaces", [])) == 1

            status_a_call = asyncio.run(mcp_server.get_task_status(t_a["task_id"], wait_seconds=0))
            assert status_a_call.isError is False
            status_a = json.loads(status_a_call.content[0].text)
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
        t1_call = asyncio.run(mcp_server.run_host_command("sleep 2.2 && echo first", str(work), wait_seconds=0))
        assert t1_call.isError is False
        t1 = json.loads(t1_call.content[0].text)
        time.sleep(0.25)
        t2_call = asyncio.run(mcp_server.run_host_command("echo should-expire", str(work), wait_seconds=0))
        assert t2_call.isError is False
        t2 = json.loads(t2_call.content[0].text)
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


def _create_v03_shell_db(db_path: Path, work: Path, task_id: str = "task_1700000100_11111111") -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE tasks (
            id TEXT PRIMARY KEY,
            kind TEXT NOT NULL DEFAULT 'shell',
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
        VALUES (?, 'shell', 'echo stale', ?, 'pending', NULL, NULL, ?, '2026-01-01T00:00:00.000+00:00', '2026-01-01T00:00:00.000+00:00');
        """,
        (task_id, str(work), str(db_path.parent / "logs" / f"{task_id}.log")),
    )
    conn.commit()
    conn.close()


def _mp_init_db_worker(bus_dir_str: str, barrier: object, errors: object) -> None:
    try:
        barrier.wait(timeout=10)
        db.init_db(bus_dir_str)
    except Exception as exc:  # pragma: no cover - captured via queue
        errors.put(repr(exc))


def test_atomic_migration_rollback_and_recovery_on_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P0-1: Crash after adding queue_expires_at rolls back cleanly so retry cancels stale v0.3 tasks."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    db_path = bus_dir / "bus.db"
    task_id = "task_1700000101_aaaaaaaa"
    _create_v03_shell_db(db_path, work, task_id=task_id)

    real_connect_db = db.connect_db
    injected = {"boom": False}

    class _FaultingConn:
        def __init__(self, inner: sqlite3.Connection) -> None:
            self._inner = inner

        @property
        def in_transaction(self) -> bool:
            return self._inner.in_transaction

        def execute(self, sql: str, *args: object, **kwargs: object) -> sqlite3.Cursor:
            cur = self._inner.execute(sql, *args, **kwargs)
            if "ALTER TABLE tasks ADD COLUMN queue_expires_at" in sql and not injected["boom"]:
                injected["boom"] = True
                raise RuntimeError("simulated crash after adding queue_expires_at")
            return cur

        def close(self) -> None:
            self._inner.close()

    def _faulting_connect_db(b_dir: str | Path | None = None):
        return _FaultingConn(real_connect_db(b_dir))

    monkeypatch.setattr(db, "connect_db", _faulting_connect_db)
    with pytest.raises(RuntimeError, match="simulated crash"):
        db.init_db(bus_dir)
    assert injected["boom"] is True
    assert db_path not in db._INITIALIZED_DB_PATHS

    # Verify full transactional rollback: column absent, user_version still 0, row still pending.
    inspect_conn = sqlite3.connect(str(db_path))
    try:
        cols = {row[1] for row in inspect_conn.execute("PRAGMA table_info(tasks);").fetchall()}
        uv = inspect_conn.execute("PRAGMA user_version;").fetchone()[0]
        status = inspect_conn.execute("SELECT status FROM tasks WHERE id = ?;", (task_id,)).fetchone()[0]
        assert "queue_expires_at" not in cols
        assert uv == 0
        assert status == "pending"
    finally:
        inspect_conn.close()

    # Second init_db() completes atomically, cancels legacy pending shell task, sets user_version=2.
    monkeypatch.setattr(db, "connect_db", real_connect_db)
    db.init_db(bus_dir)
    row = db.get_task(task_id, bus_dir=bus_dir)
    assert row is not None and row["status"] == "cancelled" and row["exit_code"] == -15
    verify_conn = sqlite3.connect(str(db_path))
    try:
        assert verify_conn.execute("PRAGMA user_version;").fetchone()[0] == db.CURRENT_SCHEMA_VERSION
    finally:
        verify_conn.close()


@pytest.mark.parametrize("missing_item", ["evidence_json", "workspace_quarantine"])
def test_partial_legacy_migration_still_cancels_stale_pending_shell_tasks(
    tmp_path: Path,
    missing_item: str,
) -> None:
    """P0-1: Pre-existing queue_expires_at with missing v2.0 column/table and user_version=0 still cancels stale tasks."""
    bus_dir = tmp_path / f"bus-{missing_item}"
    work = tmp_path / "work"
    work.mkdir(exist_ok=True)
    db_path = bus_dir / "bus.db"
    task_id = "task_1700000102_bbbbbbbb"

    bus_dir.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    evidence_col = "" if missing_item == "evidence_json" else "evidence_json TEXT,"
    conn.execute(
        f"""
        CREATE TABLE tasks (
            id TEXT PRIMARY KEY,
            kind TEXT NOT NULL DEFAULT 'shell',
            prompt TEXT NOT NULL,
            cwd TEXT NOT NULL,
            mode TEXT NOT NULL DEFAULT 'shell',
            use_sandbox INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'pending',
            exit_code INTEGER,
            summary TEXT,
            log_path TEXT NOT NULL,
            workspace_key TEXT,
            request_id TEXT,
            request_fingerprint TEXT,
            queue_expires_at TEXT,
            output_lines INTEGER,
            log_bytes INTEGER,
            log_capped INTEGER NOT NULL DEFAULT 0,
            readable_lines INTEGER,
            truncated INTEGER NOT NULL DEFAULT 0,
            {evidence_col}
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
    )
    if missing_item != "workspace_quarantine":
        conn.execute(
            """
            CREATE TABLE workspace_quarantine (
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
        INSERT INTO tasks (id, kind, prompt, cwd, status, queue_expires_at, log_path, created_at, updated_at)
        VALUES (?, 'shell', 'echo stale', ?, 'pending', NULL, ?, '2026-01-01T00:00:00.000+00:00', '2026-01-01T00:00:00.000+00:00');
        """,
        (task_id, str(work), str(bus_dir / "logs" / f"{task_id}.log")),
    )
    conn.commit()
    conn.close()

    db.init_db(bus_dir)
    row = db.get_task(task_id, bus_dir=bus_dir)
    assert row is not None and row["status"] == "cancelled" and row["exit_code"] == -15
    verify_conn = sqlite3.connect(str(db_path))
    try:
        assert verify_conn.execute("PRAGMA user_version;").fetchone()[0] == db.CURRENT_SCHEMA_VERSION
    finally:
        verify_conn.close()


def test_healthy_v201_db_upgrade_preserves_pending_shell_tasks(tmp_path: Path) -> None:
    """P0-1: Healthy v2.0.1 DB (all v2.0 cols + workspace_quarantine, user_version=0) keeps pending shell tasks."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    db_path = db.init_db(bus_dir)

    # Enqueue a legitimate v2.0.1 pending task with queue_expires_at=NULL (Worker-governed TTL).
    task, _ = db.enqueue_command("echo legit-v201", str(work), bus_dir=bus_dir)
    assert task["queue_expires_at"] is None

    # Downgrade header user_version to 0 to simulate pre-versioned healthy v2.0.1 DB.
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute("PRAGMA user_version = 0;")
        conn.commit()
    finally:
        conn.close()
    db._INITIALIZED_DB_PATHS.discard(db_path)

    db.init_db(bus_dir)
    row = db.get_task(task["task_id"], bus_dir=bus_dir)
    assert row is not None and row["status"] == "pending"
    verify_conn = sqlite3.connect(str(db_path))
    try:
        assert verify_conn.execute("PRAGMA user_version;").fetchone()[0] == db.CURRENT_SCHEMA_VERSION
    finally:
        verify_conn.close()


def test_multiprocess_concurrent_init_db_on_v03_db(tmp_path: Path) -> None:
    """P0-1: Concurrent init_db() across multiple processes upgrades a v0.3 DB with zero errors."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    db_path = bus_dir / "bus.db"
    task_id = "task_1700000103_cccccccc"
    _create_v03_shell_db(db_path, work, task_id=task_id)

    ctx = multiprocessing.get_context("spawn")
    proc_count = 4
    barrier = ctx.Barrier(proc_count)
    errors = ctx.Queue()
    procs = [
        ctx.Process(target=_mp_init_db_worker, args=(str(bus_dir), barrier, errors))
        for _ in range(proc_count)
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=15)
        assert p.exitcode == 0, f"Child process failed with exitcode={p.exitcode}"

    collected: list[str] = []
    while not errors.empty():
        collected.append(errors.get())
    assert collected == [], f"Unexpected init_db errors: {collected}"

    row = db.get_task(task_id, bus_dir=bus_dir)
    assert row is not None and row["status"] == "cancelled" and row["exit_code"] == -15
    verify_conn = sqlite3.connect(str(db_path))
    try:
        assert verify_conn.execute("PRAGMA user_version;").fetchone()[0] == db.CURRENT_SCHEMA_VERSION
        tables = {r[0] for r in verify_conn.execute("SELECT name FROM sqlite_master WHERE type='table';").fetchall()}
        assert "workspace_quarantine" in tables
    finally:
        verify_conn.close()


def test_complete_task_state_guard_and_idempotency(tmp_path: Path) -> None:
    """P0-3: complete_task enforces status='running', idempotent replay, conflict protection, and not_found."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    t, _ = db.enqueue_command("echo guard", str(work), workspace_key=str(work), bus_dir=bus_dir)
    tid = t["task_id"]

    # Non-existent ID -> not_found
    assert (
        db.complete_task("task_1700000999_deadbeef", "done", 0, "ok", bus_dir=bus_dir)
        == "not_found"
    )

    # Pending row -> conflict (never overwritten)
    assert db.complete_task(tid, "done", 0, "premature", bus_dir=bus_dir) == "conflict"
    assert db.get_task(tid, bus_dir=bus_dir)["status"] == "pending"

    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == tid

    evidence = {"exit_code": 0, "tail": ["ok"]}
    kwargs = dict(
        task_id=tid,
        status="done",
        exit_code=0,
        summary="ok\n",
        output_lines=1,
        log_bytes=12,
        log_capped=False,
        readable_lines=1,
        truncated=False,
        evidence=evidence,
        bus_dir=bus_dir,
    )
    assert db.complete_task(**kwargs) == "committed"
    # Identical retry -> already_committed
    assert db.complete_task(**kwargs) == "already_committed"

    # Different terminal state or payload -> conflict and original row preserved
    assert (
        db.complete_task(**{**kwargs, "status": "failed", "exit_code": 1, "summary": "bad"})
        == "conflict"
    )
    assert (
        db.complete_task(**{**kwargs, "summary": "different summary"})
        == "conflict"
    )
    final_row = db.get_task(tid, bus_dir=bus_dir)
    assert final_row is not None
    assert final_row["status"] == "done"
    assert final_row["exit_code"] == 0
    assert final_row["summary"] == "ok\n"
    assert final_row["evidence"] == evidence


def test_worker_self_heals_after_complete_task_lock_failures(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P0-3: Transient complete_task failures hold workspace, pause all claims, expose degraded state, and self-heal."""
    bus_dir = tmp_path / "bus"
    work_a = tmp_path / "work_a"
    work_b = tmp_path / "work_b"
    work_a.mkdir()
    work_b.mkdir()

    real_complete = db.complete_task
    lock_entered = threading.Event()
    fail_state = {"enabled": True, "calls": 0}
    notifications: list[tuple[str, str]] = []
    monkeypatch.setattr(
        worker_mod,
        "send_notification",
        lambda title, message: notifications.append((title, message)),
    )

    def _flaky_complete(*args: object, **kwargs: object):
        task_id = kwargs.get("task_id") if "task_id" in kwargs else args[0]
        if task_id == t_a["task_id"] and fail_state["enabled"]:
            fail_state["calls"] += 1
            lock_entered.set()
            raise sqlite3.OperationalError("database is locked")
        return real_complete(*args, **kwargs)

    monkeypatch.setattr(db, "complete_task", _flaky_complete)

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.05,
        max_workers=2,
        skip_shell_probe=True,
        notify=True,
        notify_min_seconds=0.5,
    )
    w, th = _start_worker_thread(cfg)
    try:
        t_a, _ = db.enqueue_command("sleep 0.6 && echo a-done", str(work_a), bus_dir=bus_dir)
        assert lock_entered.wait(timeout=5.0)

        # Wait until execute_task exhausts its 3 initial attempts and enters degraded mode.
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            hs = db.read_host_state(bus_dir)
            if hs and hs.get("degraded") is True:
                break
            time.sleep(0.02)

        hs = db.read_host_state(bus_dir)
        assert hs is not None
        assert hs["degraded"] is True
        assert hs["pending_completions"] == 1
        assert "database is locked" in (hs.get("last_persistence_error") or "")
        assert notifications == []
        assert db.canonicalize_cwd(str(work_a)) in w._busy_workspaces
        assert db.get_task(t_a["task_id"], bus_dir=bus_dir)["status"] == "running"

        # Enqueue tasks in both the same workspace and a different workspace while degraded.
        t_b, _ = db.enqueue_command("echo b-waits", str(work_b), bus_dir=bus_dir)
        t_a2, _ = db.enqueue_command("echo a2-waits", str(work_a), bus_dir=bus_dir)
        time.sleep(0.3)
        assert db.get_task(t_b["task_id"], bus_dir=bus_dir)["status"] == "pending"
        assert db.get_task(t_a2["task_id"], bus_dir=bus_dir)["status"] == "pending"
        assert notifications == []
        assert fail_state["calls"] >= 3

        # Clear fault -> worker flushes buffered completion, clears degraded mode, notifies, and resumes queue.
        fail_state["enabled"] = False
        r_a = _wait_terminal(t_a["task_id"], bus_dir, timeout=6.0)
        r_b = _wait_terminal(t_b["task_id"], bus_dir, timeout=6.0)
        r_a2 = _wait_terminal(t_a2["task_id"], bus_dir, timeout=6.0)
        assert r_a["status"] == "done" and "a-done" in r_a["summary"]
        assert r_b["status"] == "done" and "b-waits" in r_b["summary"]
        assert r_a2["status"] == "done" and "a2-waits" in r_a2["summary"]

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            hs_after = db.read_host_state(bus_dir)
            if (
                hs_after
                and hs_after.get("degraded") is False
                and hs_after.get("pending_completions") == 0
                and any(t_a["task_id"] in msg for _title, msg in notifications)
            ):
                break
            time.sleep(0.02)
        hs_after = db.read_host_state(bus_dir)
        assert hs_after is not None
        assert hs_after["degraded"] is False
        assert hs_after["pending_completions"] == 0
        assert "last_persistence_error" not in hs_after
        a_notifications = [n for n in notifications if t_a["task_id"] in n[1]]
        assert len(a_notifications) == 1
    finally:
        w.stop()
        th.join(timeout=5)


def test_worker_conflict_on_complete_task_releases_queue_without_notification(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P0-3: When complete_task returns 'conflict', Worker logs ERROR, skips notification, and keeps draining."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()

    real_complete = db.complete_task
    conflict_seen = threading.Event()
    notifications: list[tuple[str, str]] = []
    monkeypatch.setattr(
        worker_mod,
        "send_notification",
        lambda title, message: notifications.append((title, message)),
    )

    def _conflict_once(*args: object, **kwargs: object):
        task_id = kwargs.get("task_id") if "task_id" in kwargs else args[0]
        if task_id == t1["task_id"]:
            conflict_seen.set()
            return "conflict"
        return real_complete(*args, **kwargs)

    monkeypatch.setattr(db, "complete_task", _conflict_once)

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.05,
        max_workers=1,
        skip_shell_probe=True,
        notify=True,
        notify_min_seconds=0.05,
    )
    w, th = _start_worker_thread(cfg)
    try:
        t1, _ = db.enqueue_command("sleep 0.1 && echo conflicted", str(work), bus_dir=bus_dir)
        assert conflict_seen.wait(timeout=5.0)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and db.canonicalize_cwd(str(work)) in w._busy_workspaces:
            time.sleep(0.02)
        assert db.canonicalize_cwd(str(work)) not in w._busy_workspaces
        assert notifications == []

        # Manually fix the mocked running row so the DB mutex allows t2 to be claimed.
        conn = db.connect_db(bus_dir)
        try:
            conn.execute("UPDATE tasks SET status = 'interrupted' WHERE id = ?;", (t1["task_id"],))
        finally:
            conn.close()

        t2, _ = db.enqueue_command("echo next-ok", str(work), bus_dir=bus_dir)
        r2 = _wait_terminal(t2["task_id"], bus_dir, timeout=5.0)
        assert r2["status"] == "done" and "next-ok" in r2["summary"]
        hs = db.read_host_state(bus_dir)
        assert hs is not None and hs["degraded"] is False and hs["pending_completions"] == 0
    finally:
        w.stop()
        th.join(timeout=5)


def test_worker_host_state_write_failures_emit_rate_limited_error_logs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """P0-3: Persistent host_state.json write failures emit rate-limited ERROR logs instead of silent DEBUG."""
    bus_dir = tmp_path / "bus"
    cfg = WorkerConfig(bus_dir=bus_dir, skip_shell_probe=True, notify=False)
    w = HostCommandWorker(cfg)

    fake_now = {"t": 100.0}
    monkeypatch.setattr(worker_mod.time, "monotonic", lambda: fake_now["t"])

    def _boom_write(_payload: dict, bus_dir: str | Path | None = None) -> Path:
        raise OSError("disk full")

    monkeypatch.setattr(db, "write_host_state", _boom_write)

    with caplog.at_level(logging.DEBUG, logger="agy_bus.worker"):
        w._write_host_state(force=True)
        fake_now["t"] = 105.0
        w._write_host_state(force=True)
        fake_now["t"] = 129.0
        w._write_host_state(force=True)
        fake_now["t"] = 131.0
        w._write_host_state(force=True)

    error_recs = [r for r in caplog.records if r.levelno == logging.ERROR]
    debug_recs = [r for r in caplog.records if r.levelno == logging.DEBUG and "suppressed" in r.message]
    assert len(error_recs) == 2
    assert len(debug_recs) == 2
    assert "consecutive_failures=1" in error_recs[0].message
    assert "consecutive_failures=4" in error_recs[1].message


def test_init_db_and_reads_do_not_block_on_wal_writer_and_rebuild_missing_index(tmp_path: Path) -> None:
    """H1 + L4: Initialized WAL DB stays non-blocking for readers under a writer; missing index is rebuilt."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    db_path = db.init_db(bus_dir)
    task, _ = db.enqueue_command("echo wal-read", str(work), bus_dir=bus_dir)

    writer = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
    try:
        writer.execute("BEGIN IMMEDIATE;")
        # Simulate a brand-new process with an empty initialization cache.
        db._INITIALIZED_DB_PATHS.discard(db_path)

        t0 = time.monotonic()
        with db.db_busy_timeout(200):
            db.init_db(bus_dir)
            tasks = db.list_tasks(bus_dir=bus_dir)
            fetched = db.get_task(task["task_id"], bus_dir=bus_dir)
        elapsed = time.monotonic() - t0
        assert elapsed < 0.5, f"Read path blocked behind WAL writer for {elapsed:.3f}s"
        assert db_path in db._INITIALIZED_DB_PATHS
        assert len(tasks) == 1 and tasks[0]["id"] == task["task_id"]
        assert fetched is not None and fetched["id"] == task["task_id"]
        writer.execute("COMMIT;")
    finally:
        writer.close()

    # L4: Dropping an index causes the read-only fast path to fall through and rebuild it.
    idx_conn = sqlite3.connect(str(db_path), isolation_level=None)
    try:
        idx_conn.execute("DROP INDEX idx_tasks_request_id;")
    finally:
        idx_conn.close()
    db._INITIALIZED_DB_PATHS.discard(db_path)
    db.init_db(bus_dir)
    verify_conn = sqlite3.connect(str(db_path))
    try:
        indexes = {
            r[0]
            for r in verify_conn.execute("SELECT name FROM sqlite_master WHERE type='index';").fetchall()
        }
        assert "idx_tasks_request_id" in indexes
    finally:
        verify_conn.close()


def test_init_db_non_wal_respects_busy_timeout_budget(tmp_path: Path) -> None:
    """L5: Switching a locked non-WAL DB respects db_busy_timeout instead of hanging 5s."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    db_path = bus_dir / "bus.db"
    _create_v03_shell_db(db_path, work)

    writer = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
    try:
        assert writer.execute("PRAGMA journal_mode;").fetchone()[0].lower() != "wal"
        writer.execute("BEGIN IMMEDIATE;")
        t0 = time.monotonic()
        with db.db_busy_timeout(150):
            with pytest.raises(sqlite3.OperationalError):
                db.init_db(bus_dir)
        elapsed = time.monotonic() - t0
        assert elapsed < 1.0, f"init_db exceeded busy_timeout budget ({elapsed:.3f}s)"
        assert db_path not in db._INITIALIZED_DB_PATHS
        writer.execute("ROLLBACK;")
    finally:
        writer.close()


def test_shutdown_flushes_pending_completion_while_other_task_still_runs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """M1a: After stop(), buffered completion A is flushed while task B is still executing."""
    bus_dir = tmp_path / "bus"
    work_a = tmp_path / "work_a"
    work_b = tmp_path / "work_b"
    work_a.mkdir()
    work_b.mkdir()
    release_b = tmp_path / "release_b"

    real_complete = db.complete_task
    fail_state = {"enabled": True, "t_a_id": None}
    lock_entered = threading.Event()

    def _flaky_complete(*args: object, **kwargs: object):
        task_id = kwargs.get("task_id") if "task_id" in kwargs else args[0]
        if fail_state["t_a_id"] and task_id == fail_state["t_a_id"] and fail_state["enabled"]:
            lock_entered.set()
            raise sqlite3.OperationalError("database is locked")
        return real_complete(*args, **kwargs)

    monkeypatch.setattr(db, "complete_task", _flaky_complete)

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.05,
        max_workers=2,
        skip_shell_probe=True,
        notify=False,
        shutdown_flush_timeout=2.0,
    )
    w, th = _start_worker_thread(cfg)
    try:
        t_a, _ = db.enqueue_command("echo a-done", str(work_a), bus_dir=bus_dir)
        fail_state["t_a_id"] = t_a["task_id"]
        t_b, _ = db.enqueue_command(
            f"while [ ! -f {release_b} ]; do sleep 0.05; done; echo b-done",
            str(work_b),
            timeout_seconds=10,
            bus_dir=bus_dir,
        )
        assert lock_entered.wait(timeout=5.0)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            with w._lock:
                has_a = t_a["task_id"] in w._pending_completions
            b_row = db.get_task(t_b["task_id"], bus_dir=bus_dir)
            if has_a and b_row and b_row["status"] == "running":
                break
            time.sleep(0.02)
        with w._lock:
            assert t_a["task_id"] in w._pending_completions
        assert db.get_task(t_b["task_id"], bus_dir=bus_dir)["status"] == "running"

        # Request shutdown while A is pending flush and B is still blocked on release_b.
        w.stop()
        time.sleep(0.15)
        fail_state["enabled"] = False

        # A must be committed during shutdown drain BEFORE B is allowed to exit.
        r_a = _wait_terminal(t_a["task_id"], bus_dir, timeout=2.0)
        assert r_a["status"] == "done" and "a-done" in r_a["summary"]
        assert db.get_task(t_b["task_id"], bus_dir=bus_dir)["status"] == "running"

        release_b.write_text("go", encoding="utf-8")
        th.join(timeout=5.0)
        assert not th.is_alive()
        r_b = db.get_task(t_b["task_id"], bus_dir=bus_dir)
        assert r_b is not None and r_b["status"] == "done" and "b-done" in r_b["summary"]
    finally:
        release_b.write_text("go", encoding="utf-8")
        w.stop()
        th.join(timeout=5.0)


def test_shutdown_grace_period_flushes_pending_completion_without_active_tasks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """M1b: With no in-flight tasks, stop() retries flushing within shutdown_flush_timeout until DB unlocks."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()

    real_complete = db.complete_task
    fail_state = {"enabled": True, "t_a_id": None}

    def _flaky_complete(*args: object, **kwargs: object):
        task_id = kwargs.get("task_id") if "task_id" in kwargs else args[0]
        if fail_state["t_a_id"] and task_id == fail_state["t_a_id"] and fail_state["enabled"]:
            raise sqlite3.OperationalError("database is locked")
        return real_complete(*args, **kwargs)

    monkeypatch.setattr(db, "complete_task", _flaky_complete)

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.05,
        max_workers=1,
        skip_shell_probe=True,
        notify=False,
        shutdown_flush_timeout=2.0,
    )
    w, th = _start_worker_thread(cfg)
    try:
        t_a, _ = db.enqueue_command("echo grace-ok", str(work), bus_dir=bus_dir)
        fail_state["t_a_id"] = t_a["task_id"]
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            with w._lock:
                ready = t_a["task_id"] in w._pending_completions and not w._active_futures
            if ready:
                break
            time.sleep(0.02)
        with w._lock:
            assert t_a["task_id"] in w._pending_completions
            assert not w._active_futures

        w.stop()
        timer = threading.Timer(0.3, lambda: fail_state.__setitem__("enabled", False))
        timer.start()
        try:
            th.join(timeout=4.0)
        finally:
            timer.cancel()

        assert not th.is_alive()
        with w._lock:
            assert w._pending_completions == {}
        r_a = db.get_task(t_a["task_id"], bus_dir=bus_dir)
        assert r_a is not None and r_a["status"] == "done" and "grace-ok" in r_a["summary"]
    finally:
        fail_state["enabled"] = False
        w.stop()
        th.join(timeout=5.0)


def test_worker_programming_error_writes_fallback_failed_and_does_not_degrade(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """L2 + L1: Deterministic ProgrammingError never stalls queue and attempts fallback failed terminal write."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    real_complete = db.complete_task
    notifications: list[tuple[str, str]] = []
    monkeypatch.setattr(
        worker_mod,
        "send_notification",
        lambda title, message: notifications.append((title, message)),
    )

    targets: dict[str, str | None] = {"t1": None, "t2": None}

    def _prog_err_on_normal(*args: object, **kwargs: object):
        task_id = kwargs.get("task_id") if "task_id" in kwargs else args[0]
        if targets["t1"] and task_id == targets["t1"] and kwargs.get("status") == "done":
            raise sqlite3.ProgrammingError("bad binding")
        if targets["t2"] and task_id == targets["t2"]:
            raise sqlite3.ProgrammingError("always broken")
        return real_complete(*args, **kwargs)

    monkeypatch.setattr(db, "complete_task", _prog_err_on_normal)

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.05,
        max_workers=1,
        skip_shell_probe=True,
        notify=True,
        notify_min_seconds=0.01,
    )
    with caplog.at_level(logging.ERROR, logger="agy_bus.worker"):
        w, th = _start_worker_thread(cfg)
        try:
            # Case 1: Original write fails with ProgrammingError, fallback failed write succeeds.
            t1, _ = db.enqueue_command("echo will-fallback", str(work), bus_dir=bus_dir)
            targets["t1"] = t1["task_id"]
            r1 = _wait_terminal(t1["task_id"], bus_dir, timeout=5.0)
            assert r1["status"] == "failed"
            assert r1["exit_code"] == -1
            assert "ProgrammingError" in (r1["summary"] or "")
            assert not w._pending_completions
            hs1 = db.read_host_state(bus_dir)
            assert hs1 is not None and hs1["degraded"] is False and hs1["pending_completions"] == 0
            assert notifications == []

            # Case 2: Both normal and fallback fail with ProgrammingError -> no permanent degrade, explicit ERROR.
            t2, _ = db.enqueue_command("echo double-fail", str(work), bus_dir=bus_dir)
            targets["t2"] = t2["task_id"]
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if any(t2["task_id"] in r.message and "may remain 'running'" in r.message for r in caplog.records):
                    break
                time.sleep(0.02)
            assert any(
                t2["task_id"] in r.message and "may remain 'running'" in r.message
                for r in caplog.records
            )
            assert not w._pending_completions
            assert db.canonicalize_cwd(str(work)) not in w._busy_workspaces
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                hs2 = db.read_host_state(bus_dir)
                if hs2 is not None and hs2["degraded"] is False and hs2["pending_completions"] == 0:
                    break
                time.sleep(0.02)
            hs2 = db.read_host_state(bus_dir)
            assert hs2 is not None and hs2["degraded"] is False and hs2["pending_completions"] == 0
            assert notifications == []
        finally:
            w.stop()
            th.join(timeout=5.0)


def test_write_host_state_serializes_concurrent_writes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """L3: Concurrent _write_host_state calls serialize so an older degraded=True write never overwrites degraded=False."""
    bus_dir = tmp_path / "bus"
    db.init_db(bus_dir)
    cfg = WorkerConfig(bus_dir=bus_dir, skip_shell_probe=True, notify=False)
    w = HostCommandWorker(cfg)
    w._pending_completions["task_1700000200_12345678"] = {
        "ws_key": str(tmp_path),
        "cwd": str(tmp_path),
        "complete_kwargs": {"status": "done", "exit_code": 0},
        "spawned": True,
        "exec_elapsed": 0.1,
        "attempts": 3,
        "next_retry_at": time.monotonic() + 10.0,
        "last_error": "old lock error",
    }

    real_write = db.write_host_state
    first_in_write = threading.Event()
    release_first = threading.Event()
    written_order: list[bool] = []

    def _ordered_write(payload: dict, bus_dir: str | Path | None = None) -> Path:
        degraded = bool(payload.get("degraded"))
        written_order.append(degraded)
        if degraded:
            first_in_write.set()
            assert release_first.wait(timeout=5.0)
        return real_write(payload, bus_dir=bus_dir)

    monkeypatch.setattr(db, "write_host_state", _ordered_write)

    t1 = threading.Thread(target=lambda: w._write_host_state(force=True))
    t2 = threading.Thread(target=lambda: w._write_host_state(force=True))
    t1.start()
    assert first_in_write.wait(timeout=5.0)

    # Clear degraded state while t1 is paused inside write_host_state, then start t2.
    with w._lock:
        w._pending_completions.clear()
    t2.start()
    time.sleep(0.1)
    assert written_order == [True], "t2 bypassed _host_state_lock while t1 was still writing"

    release_first.set()
    t1.join(timeout=5.0)
    t2.join(timeout=5.0)
    assert written_order == [True, False]
    final_state = db.read_host_state(bus_dir)
    assert final_state is not None
    assert final_state["degraded"] is False
    assert final_state["pending_completions"] == 0
    assert final_state["active_tasks"] == 0


def test_complete_task_evidence_key_order_idempotency(tmp_path: Path) -> None:
    """Polish: Identical evidence dicts with different key ordering return already_committed."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    task, _ = db.enqueue_command("echo ev", str(work), workspace_key=str(work), bus_dir=bus_dir)
    tid = task["task_id"]
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == tid

    base = dict(
        task_id=tid,
        status="done",
        exit_code=0,
        summary="ev\n",
        output_lines=1,
        log_bytes=10,
        log_capped=False,
        readable_lines=1,
        truncated=False,
        bus_dir=bus_dir,
    )
    assert (
        db.complete_task(**base, evidence={"b": 2, "a": {"y": 10, "x": 20}})
        == "committed"
    )
    assert (
        db.complete_task(**base, evidence={"a": {"x": 20, "y": 10}, "b": 2})
        == "already_committed"
    )
    assert (
        db.complete_task(**base, evidence={"a": {"x": 20, "y": 99}, "b": 2})
        == "conflict"
    )
    assert (
        db.complete_task(**base, evidence={"a": {"x": True, "y": 10}, "b": 2})
        == "conflict"
    )


def test_shutdown_budget_bounded_with_many_pending_and_sustained_write_lock(tmp_path: Path) -> None:
    """M-1: Multiple pending completions and main-loop DB lock stay strictly within shutdown budget."""
    bus_dir = tmp_path / "bus"
    db_path = db.init_db(bus_dir)
    work = tmp_path / "work"
    work.mkdir()

    # Part 1: _final_flush_on_shutdown() with 4 pending entries under sustained SQLite write lock.
    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.05,
        skip_shell_probe=True,
        notify=False,
        shutdown_flush_timeout=1.0,
    )
    w = HostCommandWorker(cfg)
    for idx in range(4):
        tid = f"task_170000030{idx}_deadbeef"
        w._pending_completions[tid] = {
            "ws_key": f"{work}-{idx}",
            "cwd": str(work),
            "complete_kwargs": {
                "task_id": tid,
                "status": "done",
                "exit_code": 0,
                "summary": "ok\n",
                "output_lines": 1,
                "log_bytes": 3,
                "log_capped": False,
                "readable_lines": 1,
                "truncated": False,
                "evidence": None,
                "bus_dir": bus_dir,
            },
            "spawned": False,
            "exec_elapsed": 0.0,
            "attempts": 3,
            "next_retry_at": time.monotonic() - 1.0,
            "last_error": "database is locked",
        }

    holder = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
    try:
        holder.execute("BEGIN IMMEDIATE;")
        t0 = time.monotonic()
        w._final_flush_on_shutdown()
        flush_elapsed = time.monotonic() - t0
        # Without deadline clamping + lock early-break, 4 items would take >= 4 * 0.5s * retries.
        assert flush_elapsed < 1.8, f"_final_flush_on_shutdown exceeded budget: {flush_elapsed:.3f}s"
        assert len(w._pending_completions) == 4
    finally:
        holder.execute("ROLLBACK;")
        holder.close()

    # Part 2: Running worker main loop holding a sustained write lock responds to stop() quickly (~1s, not 10s).
    bus_dir2 = tmp_path / "bus2"
    db_path2 = db.init_db(bus_dir2)
    cfg2 = WorkerConfig(
        bus_dir=bus_dir2,
        poll_interval=0.05,
        skip_shell_probe=True,
        notify=False,
        shutdown_flush_timeout=0.6,
    )
    w2, th2 = _start_worker_thread(cfg2)
    holder2 = sqlite3.connect(str(db_path2), timeout=5.0, isolation_level=None)
    try:
        holder2.execute("BEGIN IMMEDIATE;")
        time.sleep(0.15)
        t1 = time.monotonic()
        w2.stop()
        th2.join(timeout=5.0)
        stop_elapsed = time.monotonic() - t1
        assert not th2.is_alive()
        assert stop_elapsed < 2.5, f"Worker stop() blocked behind sustained write lock for {stop_elapsed:.3f}s"
    finally:
        if holder2.in_transaction:
            holder2.execute("ROLLBACK;")
        holder2.close()
        w2.stop()
        th2.join(timeout=5.0)


def test_host_state_active_tasks_drops_to_zero_immediately_on_completion(tmp_path: Path) -> None:
    """L-1: host_state.json reports active_tasks=0 immediately after task completion (not stale 1 for 20s)."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.05,
        max_workers=2,
        skip_shell_probe=True,
        notify=False,
        heartbeat_interval=20.0,
    )
    w, th = _start_worker_thread(cfg)
    try:
        t, _ = db.enqueue_command("echo quick", str(work), bus_dir=bus_dir)
        r = _wait_terminal(t["task_id"], bus_dir, timeout=5.0)
        assert r["status"] == "done"

        # Immediately read host_state.json without waiting for the 20s heartbeat.
        deadline = time.monotonic() + 0.5
        hs = db.read_host_state(bus_dir)
        while time.monotonic() < deadline and (hs is None or hs.get("active_tasks") != 0):
            time.sleep(0.01)
            hs = db.read_host_state(bus_dir)
        assert hs is not None
        assert hs["active_tasks"] == 0
        assert hs["degraded"] is False
        assert hs["pending_completions"] == 0
    finally:
        w.stop()
        th.join(timeout=5.0)

    hs_after_stop = db.read_host_state(bus_dir)
    assert hs_after_stop is not None
    assert hs_after_stop["active_tasks"] == 0


def _trace_overlap_cmd(trace_path: Path, tag: str, sleep_seconds: float = 0.35) -> str:
    py = sys.executable
    return (
        f"{py} -c \"import json,time; s=time.time(); time.sleep({sleep_seconds}); e=time.time(); "
        f"open({str(trace_path)!r},'a').write(json.dumps({{'tag':{tag!r},'s':s,'e':e}})+'\\n')\""
    )


def _intervals_overlap(a: dict[str, float], b: dict[str, float], slack: float = 0.04) -> bool:
    return a["s"] < b["e"] - slack and b["s"] < a["e"] - slack


def test_worker_conservative_mutex_when_git_probe_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """P1-6: Probe failures serialize overlapping ancestor/descendant dirs while unrelated dirs run in parallel."""
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "repo"
    sub = repo / "sub"
    repo_a = tmp_path / "repo-a"
    repo_b = tmp_path / "repo-b"
    sub.mkdir(parents=True)
    repo_a.mkdir()
    repo_b.mkdir()

    def _always_fail(cwd: str, env_path: str | None = None):
        return worker_mod.env.WorkspaceProbeResult(
            workspace_key=db.canonicalize_cwd(cwd),
            status="probe_failed",
            reason="git rev-parse timed out",
        )

    monkeypatch.setattr(worker_mod.env, "probe_workspace_key", _always_fail)

    trace = tmp_path / "conservative_trace.jsonl"
    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
    with caplog.at_level(logging.WARNING, logger="agy_bus.worker"):
        w, th = _start_worker_thread(cfg)
        try:
            # 1. /repo and /repo/sub must run strictly serially
            t_root, _ = db.enqueue_command(_trace_overlap_cmd(trace, "root", 0.35), str(repo), bus_dir=bus_dir)
            t_sub, _ = db.enqueue_command(_trace_overlap_cmd(trace, "sub", 0.35), str(sub), bus_dir=bus_dir)
            assert _wait_terminal(t_root["task_id"], bus_dir)["status"] == "done"
            assert _wait_terminal(t_sub["task_id"], bus_dir)["status"] == "done"

            # 2. Unrelated /repo-a and /repo-b still run concurrently
            t_a, _ = db.enqueue_command(_trace_overlap_cmd(trace, "a", 0.4), str(repo_a), bus_dir=bus_dir)
            t_b, _ = db.enqueue_command(_trace_overlap_cmd(trace, "b", 0.4), str(repo_b), bus_dir=bus_dir)
            assert _wait_terminal(t_a["task_id"], bus_dir)["status"] == "done"
            assert _wait_terminal(t_b["task_id"], bus_dir)["status"] == "done"
        finally:
            w.stop()
            th.join(timeout=5)

    events = {json.loads(line)["tag"]: json.loads(line) for line in trace.read_text().splitlines()}
    assert not _intervals_overlap(events["root"], events["sub"])
    assert _intervals_overlap(events["a"], events["b"])
    assert any("probe failed" in r.message.lower() and "timed out" in r.message for r in caplog.records)
    assert w._conservative_pending_tasks == set()
    assert w._conservative_running_workspaces == {}


def test_worker_conservative_mutex_single_side_failures_and_quarantine(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-6: Single-side probe failure (either running or candidate) serializes ancestor/descendant; quarantine blocks."""
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "one-side"
    sub = repo / "sub"
    sub.mkdir(parents=True)
    real_repo = db.canonicalize_cwd(str(repo))
    real_sub = db.canonicalize_cwd(str(sub))

    # Subdir fails probe, root succeeds as git_root
    def _fail_sub_only(cwd: str, env_path: str | None = None):
        canon = db.canonicalize_cwd(cwd)
        if canon == real_sub:
            return worker_mod.env.WorkspaceProbeResult(
                workspace_key=canon,
                status="probe_failed",
                reason="dubious ownership",
            )
        return worker_mod.env.WorkspaceProbeResult(workspace_key=real_repo, status="git_root")

    monkeypatch.setattr(worker_mod.env, "probe_workspace_key", _fail_sub_only)
    trace = tmp_path / "one_side_trace.jsonl"
    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
    w, th = _start_worker_thread(cfg)
    try:
        # Case A: root (ok) runs first, sub (probe_failed) queued -> must serialize
        t1_root, _ = db.enqueue_command(_trace_overlap_cmd(trace, "a-root", 0.35), str(repo), bus_dir=bus_dir)
        t1_sub, _ = db.enqueue_command(_trace_overlap_cmd(trace, "a-sub", 0.35), str(sub), bus_dir=bus_dir)
        assert _wait_terminal(t1_root["task_id"], bus_dir)["status"] == "done"
        assert _wait_terminal(t1_sub["task_id"], bus_dir)["status"] == "done"

        # Case B: sub (probe_failed) runs first, root (ok) queued -> must serialize
        t2_sub, _ = db.enqueue_command(_trace_overlap_cmd(trace, "b-sub", 0.35), str(sub), bus_dir=bus_dir)
        t2_root, _ = db.enqueue_command(_trace_overlap_cmd(trace, "b-root", 0.35), str(repo), bus_dir=bus_dir)
        assert _wait_terminal(t2_sub["task_id"], bus_dir)["status"] == "done"
        assert _wait_terminal(t2_root["task_id"], bus_dir)["status"] == "done"
    finally:
        w.stop()
        th.join(timeout=5)

    events = {json.loads(line)["tag"]: json.loads(line) for line in trace.read_text().splitlines()}
    assert not _intervals_overlap(events["a-root"], events["a-sub"])
    assert not _intervals_overlap(events["b-sub"], events["b-root"])

    # Direct DB check: quarantined /repo blocks conservative pending task at /repo/sub
    bus_q = tmp_path / "bus_q"
    db.init_db(bus_q)
    t_q, _ = db.enqueue_command("echo blocked", str(sub), workspace_key=real_sub, bus_dir=bus_q)
    conn = db.connect_db(bus_q)
    try:
        conn.execute(
            """
            INSERT INTO workspace_quarantine (workspace_key, task_id, pgid, quarantined_at, reason)
            VALUES (?, 'task_1700000000_aaaaaaaa', 12345, ?, 'test quarantine');
            """,
            (real_repo, db.utc_now_iso()),
        )
    finally:
        conn.close()
    assert db.claim_next_task(bus_dir=bus_q, conservative_task_ids={t_q["task_id"]}) is None


def test_worker_conservative_lock_retained_during_degraded_pending_completions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-6: Conservative running mark stays held throughout _pending_completions degraded mode."""
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "deg-repo"
    sub = repo / "sub"
    child = sub / "child"
    other = tmp_path / "deg-other"
    child.mkdir(parents=True)
    other.mkdir()
    real_repo = db.canonicalize_cwd(str(repo))
    real_sub = db.canonicalize_cwd(str(sub))
    real_child = db.canonicalize_cwd(str(child))
    real_other = db.canonicalize_cwd(str(other))

    monkeypatch.setattr(
        worker_mod.env,
        "probe_workspace_key",
        lambda cwd, env_path=None: worker_mod.env.WorkspaceProbeResult(
            workspace_key=db.canonicalize_cwd(cwd),
            status="probe_failed",
            reason="git binary not found",
        ),
    )

    real_complete = db.complete_task
    fail_state = {"enabled": True, "target": None}
    entered = threading.Event()

    def _flaky_complete(*args: object, **kwargs: object):
        tid = kwargs.get("task_id") if "task_id" in kwargs else args[0]
        if fail_state["target"] and tid == fail_state["target"] and fail_state["enabled"]:
            entered.set()
            raise sqlite3.OperationalError("database is locked")
        return real_complete(*args, **kwargs)

    monkeypatch.setattr(db, "complete_task", _flaky_complete)

    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
    w, th = _start_worker_thread(cfg)
    try:
        t_sub, _ = db.enqueue_command("echo sub-deg", str(sub), bus_dir=bus_dir)
        fail_state["target"] = t_sub["task_id"]
        assert entered.wait(timeout=5.0)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            hs = db.read_host_state(bus_dir)
            if hs and hs.get("degraded") is True:
                break
            time.sleep(0.02)

        with w._lock:
            assert t_sub["task_id"] in w._pending_completions
            cons_busy = set(w._conservative_running_workspaces.keys())
            assert real_sub in cons_busy
            assert t_sub["task_id"] in w._conservative_running_workspaces[real_sub]

        # Even if claimed directly with conservative_busy_workspaces snapshot, ancestor/descendant are blocked
        t_anc, _ = db.enqueue_command("echo anc", str(repo), workspace_key=real_repo, bus_dir=bus_dir)
        t_desc, _ = db.enqueue_command("echo desc", str(child), workspace_key=real_child, bus_dir=bus_dir)
        assert db.claim_next_task(bus_dir=bus_dir, conservative_busy_workspaces=cons_busy) is None
        t_other, _ = db.enqueue_command("echo other", str(other), workspace_key=real_other, bus_dir=bus_dir)
        claimed_other = db.claim_next_task(bus_dir=bus_dir, conservative_busy_workspaces=cons_busy)
        assert claimed_other is not None and claimed_other["id"] == t_other["task_id"]
        assert db.complete_task(t_other["task_id"], "done", 0, "ok", bus_dir=bus_dir) == "committed"

        # Release fault -> degraded task flushes, clears conservative running mark, and waiting tasks complete
        fail_state["enabled"] = False
        assert _wait_terminal(t_sub["task_id"], bus_dir)["status"] == "done"
        assert _wait_terminal(t_anc["task_id"], bus_dir)["status"] == "done"
        assert _wait_terminal(t_desc["task_id"], bus_dir)["status"] == "done"
        with w._lock:
            assert w._conservative_running_workspaces == {}
    finally:
        fail_state["enabled"] = False
        w.stop()
        th.join(timeout=5)


def test_worker_nested_worktree_still_runs_in_parallel_when_probe_succeeds(tmp_path: Path) -> None:
    """P1-6 non-regression: Successful git probes allow /repo and /repo/.worktrees/wt-b to run concurrently."""
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "nested-repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
    (repo / "README.md").write_text("hi\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True)

    nested_wt = repo / ".worktrees" / "wt-b"
    nested_wt.parent.mkdir()
    subprocess.run(["git", "-C", str(repo), "worktree", "add", "-q", "-b", "nested-b", str(nested_wt)], check=True)

    trace = tmp_path / "nested_trace.jsonl"
    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
    w, th = _start_worker_thread(cfg)
    try:
        t_repo, _ = db.enqueue_command(_trace_overlap_cmd(trace, "repo", 0.45), str(repo), bus_dir=bus_dir)
        t_wt, _ = db.enqueue_command(_trace_overlap_cmd(trace, "wt", 0.45), str(nested_wt), bus_dir=bus_dir)
        assert _wait_terminal(t_repo["task_id"], bus_dir)["status"] == "done"
        assert _wait_terminal(t_wt["task_id"], bus_dir)["status"] == "done"
    finally:
        w.stop()
        th.join(timeout=5)

    events = {json.loads(line)["tag"]: json.loads(line) for line in trace.read_text().splitlines()}
    assert _intervals_overlap(events["repo"], events["wt"])


def test_worker_max_workspace_probes_per_tick_and_stale_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-6: Per-tick probe cap limits unique cwd probes, reuses cache, drains all tasks, and prunes cancelled IDs."""
    monkeypatch.setenv("AGY_MAX_WORKSPACE_PROBES_PER_TICK", "0")
    assert WorkerConfig.from_env().max_workspace_probes_per_tick == 1
    monkeypatch.setenv("AGY_MAX_WORKSPACE_PROBES_PER_TICK", "3")
    assert WorkerConfig.from_env().max_workspace_probes_per_tick == 3

    bus_dir = tmp_path / "bus"
    dirs = [tmp_path / f"dir-{i}" for i in range(5)]
    for d in dirs:
        d.mkdir()

    probed_calls: list[str] = []

    def _counting_probe(cwd: str, env_path: str | None = None):
        canon = db.canonicalize_cwd(cwd)
        probed_calls.append(canon)
        # Fail dir-0 so we also test stale _conservative_pending_tasks cleanup
        if canon == db.canonicalize_cwd(str(dirs[0])):
            return worker_mod.env.WorkspaceProbeResult(
                workspace_key=canon,
                status="probe_failed",
                reason="transient error",
            )
        return worker_mod.env.WorkspaceProbeResult(workspace_key=canon, status="not_git")

    monkeypatch.setattr(worker_mod.env, "probe_workspace_key", _counting_probe)

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.5,
        max_workers=2,
        max_workspace_probes_per_tick=2,
        skip_shell_probe=True,
        notify=False,
    )
    w = HostCommandWorker(cfg)
    # Enqueue 6 tasks across 5 unique dirs, with dir-0 repeated at the end to verify cache reuse
    tasks = [db.enqueue_command(f"echo t-{i}", str(dirs[i]), bus_dir=bus_dir)[0] for i in range(5)]
    t_dup, _ = db.enqueue_command("echo t-dup", str(dirs[0]), bus_dir=bus_dir)
    tasks.append(t_dup)

    # First tick probes exactly 2 unique dirs (dir-0 and dir-1) and caches dir-0 for t_dup
    has_more = w._sync_pending_workspace_keys()
    assert has_more is True
    assert probed_calls == [db.canonicalize_cwd(str(dirs[0])), db.canonicalize_cwd(str(dirs[1]))]
    assert db.get_task(tasks[0]["task_id"], bus_dir=bus_dir)["workspace_key"] == db.canonicalize_cwd(str(dirs[0]))
    assert db.get_task(t_dup["task_id"], bus_dir=bus_dir)["workspace_key"] == db.canonicalize_cwd(str(dirs[0]))
    assert db.get_task(tasks[1]["task_id"], bus_dir=bus_dir)["workspace_key"] == db.canonicalize_cwd(str(dirs[1]))
    assert db.get_task(tasks[2]["task_id"], bus_dir=bus_dir)["workspace_key"] is None
    assert tasks[0]["task_id"] in w._conservative_pending_tasks
    assert t_dup["task_id"] in w._conservative_pending_tasks

    # Cancel tasks[0] before worker starts; next _sync_pending_workspace_keys must prune stale ID
    db.cancel_task(tasks[0]["task_id"], bus_dir=bus_dir)
    has_more_2 = w._sync_pending_workspace_keys()
    assert has_more_2 is True
    assert tasks[0]["task_id"] not in w._conservative_pending_tasks
    assert t_dup["task_id"] in w._conservative_pending_tasks

    # Remaining ticks via live worker complete all non-cancelled tasks without stalling
    th = threading.Thread(target=w.run_forever, daemon=True)
    th.start()
    try:
        for t in tasks[1:]:
            assert _wait_terminal(t["task_id"], bus_dir, timeout=6.0)["status"] == "done"
        assert db.get_task(tasks[0]["task_id"], bus_dir=bus_dir)["status"] == "cancelled"
        assert w._conservative_pending_tasks == set()
        assert w._conservative_running_workspaces == {}
    finally:
        w.stop()
        th.join(timeout=5)


def test_h1_restart_resets_pending_workspace_keys_and_preserves_conservative_mutex(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """H1: Worker restart resets pending shell workspace_keys so probe_failed tasks re-register conservatively."""
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "restart-repo"
    sub = repo / "sub"
    sub.mkdir(parents=True)

    monkeypatch.setattr(
        worker_mod.env,
        "probe_workspace_key",
        lambda cwd, env_path=None: worker_mod.env.WorkspaceProbeResult(
            workspace_key=db.canonicalize_cwd(cwd),
            status="probe_failed",
            reason="git unavailable",
        ),
    )

    trace = tmp_path / "restart_trace.jsonl"
    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
    t_root, _ = db.enqueue_command(_trace_overlap_cmd(trace, "root", 0.35), str(repo), bus_dir=bus_dir)
    t_sub, _ = db.enqueue_command(_trace_overlap_cmd(trace, "sub", 0.35), str(sub), bus_dir=bus_dir)

    # First Worker resolves fallback keys into SQLite, then exits before executing.
    w1 = HostCommandWorker(cfg)
    assert w1._sync_pending_workspace_keys() is False
    assert db.get_task(t_root["task_id"], bus_dir=bus_dir)["workspace_key"] == db.canonicalize_cwd(str(repo))
    assert t_root["task_id"] in w1._conservative_pending_tasks

    # Also verify reset_pending_workspace_keys ignores non-pending and legacy agy rows.
    conn = db.connect_db(bus_dir)
    try:
        conn.execute(
            """
            INSERT INTO tasks (id, kind, prompt, cwd, mode, use_sandbox, status, log_path, workspace_key, created_at, updated_at)
            VALUES ('task_1700000900_00000001', 'agy', 'old', ?, 'accept-edits', 1, 'done', '/tmp/o.log', ?, '2026-01-01T00:00:00.000+00:00', '2026-01-01T00:00:00.000+00:00');
            """,
            (str(repo), db.canonicalize_cwd(str(repo))),
        )
    finally:
        conn.close()

    # Brand-new Worker #2 has empty in-memory conservative sets; startup reset must re-probe both tasks.
    w2, th2 = _start_worker_thread(cfg)
    try:
        assert _wait_terminal(t_root["task_id"], bus_dir, timeout=6.0)["status"] == "done"
        assert _wait_terminal(t_sub["task_id"], bus_dir, timeout=6.0)["status"] == "done"
    finally:
        w2.stop()
        th2.join(timeout=5)

    events = {json.loads(line)["tag"]: json.loads(line) for line in trace.read_text().splitlines()}
    assert not _intervals_overlap(events["root"], events["sub"])
    assert db.get_task("task_1700000900_00000001", bus_dir=bus_dir)["workspace_key"] == db.canonicalize_cwd(str(repo))


def test_h1_quarantine_conservative_and_recovered_root_exclusion_and_cache(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """H1: Quarantined fallback subdir blocks parent repo both while git fails and after git recovers."""
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "q-repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
    (repo / "README.md").write_text("hi\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True)
    sub = repo / "sub"
    sub.mkdir()
    nested_wt = repo / ".worktrees" / "wt-b"
    nested_wt.parent.mkdir()
    subprocess.run(["git", "-C", str(repo), "worktree", "add", "-q", "-b", "q-wt", str(nested_wt)], check=True)

    real_repo = db.canonicalize_cwd(str(repo))
    real_sub = db.canonicalize_cwd(str(sub))
    real_probe = worker_mod.env.probe_workspace_key

    orphan = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        start_new_session=True,
    )
    try:
        db.init_db(bus_dir)
        conn = db.connect_db(bus_dir)
        try:
            conn.execute(
                """
                INSERT INTO workspace_quarantine (workspace_key, task_id, pgid, quarantined_at, reason)
                VALUES (?, 'task_1700000901_deadbeef', ?, ?, 'orphan test');
                """,
                (real_sub, orphan.pid, db.utc_now_iso()),
            )
        finally:
            conn.close()

        # Case 1: git still fails for quarantined /repo/sub -> blocks resolved /repo task conservatively
        probe_calls: list[str] = []

        def _fail_sub(cwd: str, env_path: str | None = None):
            canon = db.canonicalize_cwd(cwd)
            probe_calls.append(canon)
            if canon == real_sub:
                return worker_mod.env.WorkspaceProbeResult(
                    workspace_key=real_sub,
                    status="probe_failed",
                    reason="dubious ownership",
                )
            return real_probe(cwd, env_path=env_path)

        monkeypatch.setattr(worker_mod.env, "probe_workspace_key", _fail_sub)
        cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
        w1, th1 = _start_worker_thread(cfg)
        try:
            t_repo, _ = db.enqueue_command("echo blocked-by-q", str(repo), bus_dir=bus_dir)
            time.sleep(0.3)
            assert db.get_task(t_repo["task_id"], bus_dir=bus_dir)["status"] == "pending"

            # Cache check: repeated _sync_quarantine_workspace_probes() does NOT re-probe unchanged key
            before_count = probe_calls.count(real_sub)
            assert w1._sync_quarantine_workspace_probes() is False
            assert probe_calls.count(real_sub) == before_count

            # refresh-env invalidates quarantine probe cache so next sync re-probes
            w1._refresh_env()
            assert w1._sync_quarantine_workspace_probes() is False
            assert probe_calls.count(real_sub) == before_count + 1
        finally:
            w1.stop()
            th1.join(timeout=5)

        # Case 2: git recovers on restart -> /repo/sub resolves to git_root=/repo, still blocks /repo
        # while healthy nested worktree /repo/.worktrees/wt-b runs immediately.
        monkeypatch.setattr(worker_mod.env, "probe_workspace_key", real_probe)
        w2, th2 = _start_worker_thread(cfg)
        try:
            t_wt, _ = db.enqueue_command("echo wt-ok", str(nested_wt), bus_dir=bus_dir)
            assert _wait_terminal(t_wt["task_id"], bus_dir, timeout=5.0)["status"] == "done"
            time.sleep(0.25)
            assert db.get_task(t_repo["task_id"], bus_dir=bus_dir)["status"] == "pending"
            assert real_repo in w2._quarantine_extra_busy_workspaces

            # Once orphan exits, quarantine clears and /repo task completes.
            orphan.terminate()
            orphan.wait(timeout=3)
            assert _wait_terminal(t_repo["task_id"], bus_dir, timeout=5.0)["status"] == "done"
            assert w2._quarantine_extra_busy_workspaces == set()
            assert w2._quarantine_conservative_workspaces == set()
        finally:
            w2.stop()
            th2.join(timeout=5)
    finally:
        if orphan.poll() is None:
            orphan.terminate()
            orphan.wait(timeout=3)


def test_m1_unstatable_cwd_never_stalls_worker_dispatch(tmp_path: Path) -> None:
    """M1: Unstatable cwd (0000 parent / 300-char segment) fails cleanly without stalling other tasks."""
    bus_dir = tmp_path / "bus"
    ok_dir = tmp_path / "ok_dir"
    ok_dir.mkdir()
    long_dir = str(tmp_path / ("z" * 300))

    locked_parent = tmp_path / "locked_parent"
    locked_parent.mkdir()
    locked_sub = locked_parent / "sub"
    locked_sub.mkdir()

    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
    chmod_applied = False
    if os.geteuid() != 0:
        os.chmod(locked_parent, 0o000)
        chmod_applied = True
    try:
        t_long, _ = db.enqueue_command("echo long", long_dir, bus_dir=bus_dir)
        t_locked = (
            db.enqueue_command("echo locked", str(locked_sub), bus_dir=bus_dir)[0]
            if chmod_applied
            else None
        )
        t_ok, _ = db.enqueue_command("echo ok-runs", str(ok_dir), bus_dir=bus_dir)

        w, th = _start_worker_thread(cfg)
        try:
            assert _wait_terminal(t_ok["task_id"], bus_dir, timeout=5.0)["status"] == "done"
            assert _wait_terminal(t_long["task_id"], bus_dir, timeout=5.0)["status"] == "failed"
            if t_locked is not None:
                assert _wait_terminal(t_locked["task_id"], bus_dir, timeout=5.0)["status"] == "failed"
        finally:
            w.stop()
            th.join(timeout=5)
    finally:
        if chmod_applied:
            os.chmod(locked_parent, 0o700)


def test_l1_execute_task_finalize_enospc_and_corrupt_timeout_release_conservative_lock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """L1: Exceptions in writer.finalize (ENOSPC) or bad timeout_seconds never leak conservative locks."""
    import errno

    bus_dir = tmp_path / "bus"
    repo = tmp_path / "enospc-repo"
    sub = repo / "sub"
    sub.mkdir(parents=True)

    monkeypatch.setattr(
        worker_mod.env,
        "probe_workspace_key",
        lambda cwd, env_path=None: worker_mod.env.WorkspaceProbeResult(
            workspace_key=db.canonicalize_cwd(cwd),
            status="probe_failed",
            reason="git unavailable",
        ),
    )

    real_finalize = worker_mod.output.BoundedLogWriter.finalize
    target: dict[str, str | None] = {"tid": None}

    def _enospc_finalize(self, *args, **kwargs):
        if target["tid"] and self.task_id == target["tid"]:
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_finalize(self, *args, **kwargs)

    monkeypatch.setattr(worker_mod.output.BoundedLogWriter, "finalize", _enospc_finalize)

    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
    w, th = _start_worker_thread(cfg)
    try:
        t_root, _ = db.enqueue_command("echo disk-full", str(repo), bus_dir=bus_dir)
        target["tid"] = t_root["task_id"]
        r_root = _wait_terminal(t_root["task_id"], bus_dir, timeout=5.0)
        assert r_root["status"] == "failed"
        assert r_root["exit_code"] == -1
        assert "No space left on device" in (r_root["summary"] or "")
        with w._lock:
            assert w._busy_workspaces == set()
            assert w._conservative_running_workspaces == {}
            assert w._running_task_ids == set()

        # Subsequent task in child directory runs cleanly (lock was not leaked)
        t_sub, _ = db.enqueue_command("echo child-ok", str(sub), bus_dir=bus_dir)
        assert _wait_terminal(t_sub["task_id"], bus_dir, timeout=5.0)["status"] == "done"

        # Direct execute_task with corrupt timeout_seconds also falls back cleanly and releases locks
        t_bad, _ = db.enqueue_command("echo bad-to", str(repo), bus_dir=bus_dir)
        db.update_task_workspace_keys({t_bad["task_id"]: db.canonicalize_cwd(str(repo))}, bus_dir=bus_dir)
        bad_row = db.claim_next_task(bus_dir=bus_dir)
        assert bad_row is not None and bad_row["id"] == t_bad["task_id"]
        with w._lock:
            w._busy_workspaces.add(db.canonicalize_cwd(str(repo)))
            w._conservative_running_workspaces.setdefault(db.canonicalize_cwd(str(repo)), set()).add(t_bad["task_id"])
            w._running_task_ids.add(t_bad["task_id"])
        corrupt = dict(bad_row, timeout_seconds="not-an-int")
        w.execute_task(corrupt)
        r_bad = db.get_task(t_bad["task_id"], bus_dir=bus_dir)
        assert r_bad is not None and r_bad["status"] == "failed"
        with w._lock:
            assert db.canonicalize_cwd(str(repo)) not in w._busy_workspaces
            assert w._conservative_running_workspaces == {}
            assert t_bad["task_id"] not in w._running_task_ids
    finally:
        w.stop()
        th.join(timeout=5)


@pytest.mark.parametrize("raw_value", ["abc", "", "2.5", "   "])
def test_l3_invalid_max_workspace_probes_per_tick_falls_back_with_warning(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    raw_value: str,
) -> None:
    """L3: Non-integer AGY_MAX_WORKSPACE_PROBES_PER_TICK warns and falls back to default 16."""
    monkeypatch.setenv("AGY_MAX_WORKSPACE_PROBES_PER_TICK", raw_value)
    with caplog.at_level(logging.WARNING, logger="agy_bus.worker"):
        cfg = WorkerConfig.from_env()
    assert cfg.max_workspace_probes_per_tick == worker_mod.DEFAULT_MAX_WORKSPACE_PROBES_PER_TICK == 16
    assert any("AGY_MAX_WORKSPACE_PROBES_PER_TICK" in r.message for r in caplog.records)


def test_quarantined_deleted_subdir_keeps_conservative_parent_exclusion(tmp_path: Path) -> None:
    """Low #2: Quarantined subdir deleted before restart keeps conservative exclusion on parent repo."""
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "del-q-repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
    (repo / "README.md").write_text("hi\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True)

    sub = repo / "sub"
    sub.mkdir()
    real_sub = db.canonicalize_cwd(str(sub))

    orphan = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        start_new_session=True,
    )
    try:
        db.init_db(bus_dir)
        conn = db.connect_db(bus_dir)
        try:
            conn.execute(
                """
                INSERT INTO workspace_quarantine (workspace_key, task_id, pgid, quarantined_at, reason)
                VALUES (?, 'task_1700000902_deadbeef', ?, ?, 'deleted subdir orphan');
                """,
                (real_sub, orphan.pid, db.utc_now_iso()),
            )
        finally:
            conn.close()

        # Delete the quarantined subdir before restarting Worker
        sub.rmdir()

        cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_workers=2, skip_shell_probe=True, notify=False)
        w, th = _start_worker_thread(cfg)
        try:
            t_repo, _ = db.enqueue_command("echo blocked-by-deleted-q", str(repo), bus_dir=bus_dir)
            time.sleep(0.3)
            assert db.get_task(t_repo["task_id"], bus_dir=bus_dir)["status"] == "pending"
            assert real_sub in w._quarantine_conservative_workspaces

            # Either unlock or orphan exit releases parent repo; test orphan exit here
            orphan.terminate()
            orphan.wait(timeout=3)
            assert _wait_terminal(t_repo["task_id"], bus_dir, timeout=5.0)["status"] == "done"
            assert w._quarantine_conservative_workspaces == set()
        finally:
            w.stop()
            th.join(timeout=5)
    finally:
        if orphan.poll() is None:
            orphan.terminate()
            orphan.wait(timeout=3)
