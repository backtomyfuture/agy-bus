"""Tests for agy_bus.mcp_server (6 tools, <=4.5KB schema, zero subprocesses) and agy_bus.cli."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from agy_bus import __version__, cli, db, mcp_server
from agy_bus.worker import HostCommandWorker, WorkerConfig


def test_exact_six_tools_no_resources_and_schema_budget() -> None:
    async def _inspect():
        tools = await mcp_server.mcp.list_tools()
        resources = await mcp_server.mcp.list_resources()
        return tools, resources

    tools, resources = asyncio.run(_inspect())
    names = [t.name for t in tools]
    assert set(names) == {
        "run_host_command",
        "get_task_status",
        "read_task_output",
        "cancel_task",
        "list_tasks",
        "get_host_info",
    }
    assert len(names) == 6
    assert resources == []

    serialized = json.dumps([t.model_dump(mode="json", exclude_none=True) for t in tools], ensure_ascii=False)
    assert len(serialized.encode("utf-8")) <= 4500, f"Schema too large: {len(serialized.encode('utf-8'))} bytes"
    assert "enqueue_task" not in serialized
    assert "get_agy_capabilities" not in serialized
    assert "include_log_tail" not in serialized
    assert "agy://capabilities" not in serialized


def test_mcp_run_dedup_list_cwd_and_zero_subprocess_host_info(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus"
    work_a = tmp_path / "proj_a"
    work_b = tmp_path / "proj_b"
    work_a.mkdir()
    work_b.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.1,
        allowed_roots=[str(work_a)],
        skip_shell_probe=True,
        notify=False,
    )
    w = HostCommandWorker(cfg)
    th = threading.Thread(target=w.run_forever, daemon=True)
    th.start()
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and db.read_host_state(bus_dir) is None:
            time.sleep(0.02)

        # run_host_command + wait
        res = asyncio.run(
            mcp_server.run_host_command(
                command="echo hello_v2",
                cwd=str(work_a),
                wait_seconds=10,
                request_id="idem-1",
            )
        )
        assert res["found"] is True
        assert res["status"] == "done"
        assert res["exit_code"] == 0
        assert "hello_v2" in res["summary"]

        # Duplicate request_id with identical params returns same task with deduplicated=True
        dup = asyncio.run(
            mcp_server.run_host_command(
                command="echo hello_v2",
                cwd=str(work_a),
                wait_seconds=0,
                request_id="idem-1",
            )
        )
        assert dup["task_id"] == res["task_id"]
        assert dup["deduplicated"] is True
        assert "hello_v2" in dup["summary"]

        # P2-4: Reusing request_id with a different command returns explicit conflict error
        conflict = asyncio.run(
            mcp_server.run_host_command(
                command="echo different_should_conflict",
                cwd=str(work_a),
                wait_seconds=0,
                request_id="idem-1",
            )
        )
        assert conflict["error"] == "request_id_conflict"
        assert conflict["existing_task_id"] == res["task_id"]

        # list_tasks(cwd=...) filters properly
        res_b = asyncio.run(
            mcp_server.run_host_command(command="echo proj_b", cwd=str(work_b), wait_seconds=5)
        )
        assert res_b["status"] == "failed"  # outside allowed_roots
        only_a = mcp_server.list_tasks(limit=10, cwd=str(work_a))
        assert [item["task_id"] for item in only_a] == [res["task_id"]]

        # get_host_info must NEVER spawn subprocesses
        def _boom(*_args, **_kwargs):
            raise AssertionError("get_host_info must not spawn subprocesses")

        monkeypatch.setattr(subprocess, "Popen", _boom)
        monkeypatch.setattr(subprocess, "run", _boom)
        info = mcp_server.get_host_info(cwd=str(work_a), include_path=False)
        assert info["worker_alive"] is True
        assert info["bridge_version"] == __version__
        assert info["worker_version"] == __version__
        assert info["version_compatible"] is True
        assert info["cwd_allowed"] is True
        assert "path" not in info
        assert set(info["tools"]) == {"git", "gh", "node", "npm", "python3", "uv"}

        info_b = mcp_server.get_host_info(cwd=str(work_b), include_path=True)
        assert info_b["cwd_allowed"] is False
        assert "path" in info_b
    finally:
        w.stop()
        th.join(timeout=5)


def test_get_host_info_version_mismatch_and_malformed_roots(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = tmp_path / "bus"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": "0.3.0",
            "heartbeat_at": db.utc_now_iso(),
            "env_source": "base",
            "allowed_roots": "/not/a/list",
        },
        bus_dir=bus_dir,
    )
    info = mcp_server.get_host_info(cwd=str(tmp_path))
    assert info["worker_alive"] is True
    assert info["version_compatible"] is False
    assert info["allowed_roots_invalid"] is True
    assert "cwd_allowed" not in info

    # P2-7: non-string items inside list are ignored cleanly
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": db.utc_now_iso(),
            "allowed_roots": [123, None, str(tmp_path)],
        },
        bus_dir=bus_dir,
    )
    info2 = mcp_server.get_host_info(cwd=str(tmp_path))
    assert info2["cwd_allowed"] is True


def test_mcp_configure_logging_refuses_symlinked_logs_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = tmp_path / "real_target"
    target.mkdir()
    os.chmod(target, 0o755)
    bus_dir = tmp_path / "bus"
    bus_dir.mkdir()
    (bus_dir / "logs").symlink_to(target)
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    mcp_server._configure_logging(attach_file=True)
    assert (target.stat().st_mode & 0o777) == 0o755
    assert not (target / "mcp_server.log").exists()


def test_cli_worker_logging_uses_worker_prefix(capsys: pytest.CaptureFixture[str]) -> None:
    import logging

    from agy_bus import worker as worker_mod

    worker_mod._configure_logging()
    logging.getLogger("agy_bus.worker").info("prefix-check")
    err = capsys.readouterr().err
    assert "[agy-bus-worker]" in err
    assert "prefix-check" in err


def test_get_task_status_exposes_log_capped_and_readable_lines(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = tmp_path / "bus"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    task, _ = db.enqueue_command("big", str(tmp_path), workspace_key=str(tmp_path), bus_dir=bus_dir)
    tid = task["task_id"]
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == tid
    assert (
        db.complete_task(
            tid,
            "done",
            0,
            "summary",
            output_lines=500,
            log_bytes=4096,
            log_capped=True,
            readable_lines=80,
            truncated=True,
            bus_dir=bus_dir,
        )
        == "committed"
    )
    status = asyncio.run(mcp_server.get_task_status(tid))
    assert status["log_capped"] is True
    assert status["readable_lines"] == 80


def test_cli_install_service_xml_escape_preserve_and_refresh_env_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import plistlib

    bus_dir = tmp_path / "bus"
    plist_path = tmp_path / "LaunchAgents" / "com.local.agy-bus.worker.plist"
    special_dir = tmp_path / "App & Test <v2>"
    special_dir.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setenv("AGY_PLIST_PATH", str(plist_path))
    db.init_db(bus_dir)

    # Seed an existing plist with custom env vars + deprecated keys + legacy AGY_POLL_INTERVAL=1.5
    plist_path.parent.mkdir(parents=True)
    plist_path.write_bytes(
        plistlib.dumps(
            {
                "Label": "com.local.agy-bus.worker",
                "WorkingDirectory": str(special_dir.resolve()),
                "EnvironmentVariables": {
                    "AGY_BIN": "/opt/homebrew/bin/agy",
                    "AGY_ALLOW_SKIP_PERMISSIONS": "1",
                    "AGY_POLL_INTERVAL": "1.5",
                    "AGY_ALLOWED_ROOTS": f"{special_dir}",
                    "AGY_TASK_TIMEOUT": "300",
                    "CUSTOM_USER_VAR": "keep-me",
                },
            }
        )
    )
    rc = cli._cmd_install_service(target_dir=str(special_dir), no_load=True)
    assert rc == 0
    out = capsys.readouterr().out
    assert "AGY_ALLOWED_ROOTS" in out
    parsed = plistlib.loads(plist_path.read_bytes())
    env_vars = parsed["EnvironmentVariables"]
    assert "AGY_BIN" not in env_vars
    assert "AGY_ALLOW_SKIP_PERMISSIONS" not in env_vars
    assert env_vars["AGY_POLL_INTERVAL"] == "0.5"
    assert env_vars["AGY_ALLOWED_ROOTS"] == str(special_dir)
    assert env_vars["AGY_TASK_TIMEOUT"] == "300"
    assert env_vars["CUSTOM_USER_VAR"] == "keep-me"

    # P2-13: refresh-env fails cleanly (no traceback) when marker path is a directory
    db.get_env_refresh_marker_path(bus_dir).mkdir(parents=True)
    assert cli._cmd_refresh_env() == 1
    assert "Failed to request environment refresh" in capsys.readouterr().err


def test_cli_doctor_install_service_and_refresh_env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bus_dir = tmp_path / "bus"
    plist_path = tmp_path / "LaunchAgents" / "com.local.agy-bus.worker.plist"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setenv("AGY_PLIST_PATH", str(plist_path))
    db.init_db(bus_dir)

    # install-service --no-load writes clean v2.0 plist
    rc = cli._cmd_install_service(target_dir=str(tmp_path / "app"), no_load=True)
    assert rc == 0
    plist_text = plist_path.read_text(encoding="utf-8")
    assert "AGY_BIN" not in plist_text
    assert "AGY_ALLOW_SKIP_PERMISSIONS" not in plist_text
    assert "AGY_NOTIFY_MIN_SECONDS" in plist_text
    assert str((tmp_path / "app").resolve()) in plist_text
    out = capsys.readouterr().out
    assert "Host macOS shell command runner" in out

    # refresh-env writes 0600 marker
    assert cli._cmd_refresh_env() == 0
    marker = db.get_env_refresh_marker_path(bus_dir)
    assert marker.is_file()
    assert stat.S_IMODE(marker.stat().st_mode) == 0o600
    capsys.readouterr()

    # doctor --json emits structured report with zero drift on fresh plist
    assert cli._cmd_doctor(as_json=True) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["version"] == __version__
    assert payload["plist_drift"] == []
    assert payload["bus_dir_mode"] == "0o700"
    assert payload["db_mode"] == "0o600"
    assert "agy_bin" not in payload
    assert "recommended_mcp_description" in payload

    # Simulate legacy plist drift
    plist_path.write_text("<dict><key>AGY_BIN</key><string>/x</string></dict>", encoding="utf-8")
    assert cli._cmd_doctor(as_json=True) == 0
    drift_payload = json.loads(capsys.readouterr().out)
    assert len(drift_payload["plist_drift"]) >= 2

    # status --cwd and clean --dry-run
    assert cli._cmd_status(5, None, str(tmp_path)) == 0
    assert cli._cmd_clean(14, 50, True) == 0
    capsys.readouterr()


def test_worker_configure_logging_sets_worker_prefix_after_mcp_import() -> None:
    import sys

    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import logging; "
                "from agy_bus import mcp_server, worker; "
                "worker._configure_logging(); "
                "root = logging.getLogger(); "
                "fmt = root.handlers[0].formatter._fmt; "
                "print(fmt)"
            ),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "[agy-bus-worker]" in proc.stdout
    assert "[agy-bus-mcp]" not in proc.stdout


def _setup_isolated_installer_project(tmp_path: Path) -> tuple[Path, Path, dict[str, str]]:
    """Create a self-contained project copy with stubbed uv & real venv for testing install.sh."""
    repo_root = Path(__file__).resolve().parents[1]
    proj = tmp_path / "proj"
    proj.mkdir()
    (proj / "pyproject.toml").write_text((repo_root / "pyproject.toml").read_text(encoding="utf-8"), encoding="utf-8")
    (proj / "install.sh").write_text((repo_root / "install.sh").read_text(encoding="utf-8"), encoding="utf-8")
    (proj / "install.sh").chmod(0o755)
    (proj / "tests").mkdir()
    (proj / "tests" / "test_smoke.py").write_text("def test_agy_bus_smoke():\n    assert True\n", encoding="utf-8")

    # Symlink the active virtualenv without resolving through bin/python so entry scripts stay intact.
    venv_dir = Path(sys.executable).parent.parent
    (proj / ".venv").symlink_to(venv_dir)

    fake_home = tmp_path / "home"
    stub_bin = fake_home / ".local" / "bin"
    stub_bin.mkdir(parents=True)
    uv_stub = stub_bin / "uv"
    uv_stub.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    uv_stub.chmod(0o755)

    env_vars = dict(os.environ)
    env_vars["HOME"] = str(fake_home)
    env_vars["AGY_SKIP_CLIPBOARD"] = "1"
    return proj, fake_home, env_vars


@pytest.mark.skipif(sys.platform != "darwin", reason="install.sh targets macOS")
def test_install_sh_from_empty_and_foreign_project_dirs(tmp_path: Path) -> None:
    """T01 & T02: install.sh --test runs only agy-bus tests regardless of caller cwd."""
    proj, fake_home, env_vars = _setup_isolated_installer_project(tmp_path)

    # T01: Empty directory — default self-check and --test must both succeed.
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    res_default = subprocess.run(
        ["bash", str(proj / "install.sh"), "--no-service"],
        cwd=str(empty_dir),
        env=env_vars,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_default.returncode == 0, res_default.stderr + res_default.stdout
    assert "Self-check OK:" in res_default.stdout

    res_empty_test = subprocess.run(
        ["bash", str(proj / "install.sh"), "--no-service", "--test"],
        cwd=str(empty_dir),
        env=env_vars,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_empty_test.returncode == 0, res_empty_test.stderr + res_empty_test.stdout
    assert "1 passed" in res_empty_test.stdout

    # T02: Foreign Python project with poison conftest & failing test must never be collected.
    foreign = tmp_path / "foreign_repo"
    foreign.mkdir()
    poison_marker = foreign / "POISON_EXECUTED"
    (foreign / "conftest.py").write_text(
        f"from pathlib import Path\nPath({str(poison_marker)!r}).write_text('pwned')\n",
        encoding="utf-8",
    )
    (foreign / "test_foreign.py").write_text("def test_boom():\n    assert False\n", encoding="utf-8")

    res_foreign = subprocess.run(
        ["bash", str(proj / "install.sh"), "--no-service", "--test"],
        cwd=str(foreign),
        env=env_vars,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_foreign.returncode == 0, res_foreign.stderr + res_foreign.stdout
    assert "1 passed" in res_foreign.stdout
    assert not poison_marker.exists()
    assert (fake_home / ".local" / "bin" / "agy-bus").is_symlink()


@pytest.mark.skipif(sys.platform != "darwin", reason="install.sh targets macOS")
def test_install_sh_no_service_never_writes_or_modifies_plist(tmp_path: Path) -> None:
    """T03: --no-service must neither create a LaunchAgent plist nor alter an existing custom one."""
    proj, fake_home, env_vars = _setup_isolated_installer_project(tmp_path)
    plist_path = fake_home / "Library" / "LaunchAgents" / "com.local.agy-bus.worker.plist"

    # Case 1: No pre-existing plist — must remain absent.
    res1 = subprocess.run(
        ["bash", str(proj / "install.sh"), "--no-service"],
        cwd=str(tmp_path),
        env=env_vars,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res1.returncode == 0, res1.stderr + res1.stdout
    assert not plist_path.exists()

    # Case 2: Existing custom plist — must remain byte-for-byte identical.
    plist_path.parent.mkdir(parents=True, exist_ok=True)
    custom_bytes = b"<!-- custom user LaunchAgent plist -->\n<plist><dict/></plist>\n"
    plist_path.write_bytes(custom_bytes)

    res2 = subprocess.run(
        ["bash", str(proj / "install.sh"), "--no-service"],
        cwd=str(tmp_path),
        env=env_vars,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res2.returncode == 0, res2.stderr + res2.stdout
    assert plist_path.read_bytes() == custom_bytes


def test_t09_mcp_deadline_deducts_db_lock_wait_and_keeps_event_loop_responsive(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T09: Enqueue SQLite contention counts toward total wait budget and never blocks asyncio loop."""
    import sqlite3

    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setenv("AGY_MCP_DB_BUSY_TIMEOUT_MS", "2000")
    db.init_db(bus_dir)

    # Case 1: Hold exclusive SQLite lock for 0.8s during wait_seconds=2 call.
    # Total call must stay <= ~2.35s (NOT 0.8 + 2.0 = 2.8s) and an independent asyncio ticker must advance.
    lock_conn = sqlite3.connect(str(db.get_db_path(bus_dir)), isolation_level=None, check_same_thread=False)
    lock_conn.execute("BEGIN EXCLUSIVE;")
    released = threading.Event()

    def _release_soon() -> None:
        time.sleep(0.8)
        lock_conn.execute("ROLLBACK;")
        lock_conn.close()
        released.set()

    rel_thread = threading.Thread(target=_release_soon, daemon=True)
    rel_thread.start()

    async def _run_with_ticker() -> tuple[dict, float, int]:
        ticks = 0
        stop_ticker = False

        async def _ticker() -> None:
            nonlocal ticks
            while not stop_ticker:
                ticks += 1
                await asyncio.sleep(0.05)

        ticker_task = asyncio.create_task(_ticker())
        t0 = time.monotonic()
        try:
            res = await mcp_server.run_host_command("echo contested", str(work), wait_seconds=2)
        finally:
            elapsed = time.monotonic() - t0
            stop_ticker = True
            await ticker_task
        return res, elapsed, ticks

    res, elapsed, ticks = asyncio.run(_run_with_ticker())
    rel_thread.join(timeout=3)
    assert released.is_set()
    assert res.get("found") is True and res.get("status") == "pending"
    assert elapsed < 2.45, f"Deadline budget exceeded: elapsed={elapsed:.2f}s"
    assert ticks >= 8, f"Event loop appears blocked during DB wait (ticks={ticks})"

    # Case 2: Sustained DB lock exceeding bridge busy_timeout returns structured retryable db_busy.
    monkeypatch.setenv("AGY_MCP_DB_BUSY_TIMEOUT_MS", "300")
    lock2 = sqlite3.connect(str(db.get_db_path(bus_dir)), isolation_level=None, check_same_thread=False)
    lock2.execute("BEGIN EXCLUSIVE;")
    try:
        t0 = time.monotonic()
        busy_res = asyncio.run(mcp_server.run_host_command("echo blocked", str(work), wait_seconds=1))
        busy_elapsed = time.monotonic() - t0
        assert busy_res.get("error") == "db_busy"
        assert busy_res.get("retryable") is True
        assert busy_elapsed < 1.2
    finally:
        lock2.execute("ROLLBACK;")
        lock2.close()


def test_t11_cli_logs_and_prune_reject_invalid_task_id_log_path_spoofing_and_fifo(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """T11: Invalid task_id pointing to another task's log must neither read nor delete victim log; FIFO refused."""
    import sqlite3

    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    victim, _ = db.enqueue_command("echo secret-victim", str(work), bus_dir=bus_dir)
    victim_log = db.derive_log_path(victim["task_id"], bus_dir)
    victim_log.write_text("VICTIM_SECRET_CONTENT\n", encoding="utf-8")

    # Insert an expired terminal row with an invalid task_id whose raw log_path points to victim_log.
    conn = sqlite3.connect(str(db.get_db_path(bus_dir)))
    conn.execute(
        """
        INSERT INTO tasks (id, kind, prompt, cwd, mode, use_sandbox, status, exit_code, summary, log_path, created_at, updated_at)
        VALUES ('spoofed_legacy_id', 'shell', 'echo x', ?, 'shell', 0, 'done', 0, 'ok', ?, '2020-01-01T00:00:00.000+00:00', '2020-01-01T00:00:01.000+00:00');
        """,
        (str(work), str(victim_log)),
    )
    conn.commit()
    conn.close()

    # CLI must refuse invalid task_id and never reveal victim_log.
    rc = cli._cmd_logs("spoofed_legacy_id", 20)
    captured = capsys.readouterr()
    assert rc == 1
    assert "VICTIM_SECRET_CONTENT" not in captured.out
    assert "Invalid task_id" in captured.err

    # CLI must also refuse a FIFO pre-planted at a valid task_id log path without blocking.
    fifo_task, _ = db.enqueue_command("echo fifo", str(work), bus_dir=bus_dir)
    fifo_log = db.derive_log_path(fifo_task["task_id"], bus_dir)
    os.mkfifo(fifo_log)
    t0 = time.monotonic()
    rc_fifo = cli._cmd_logs(fifo_task["task_id"], 20)
    assert time.monotonic() - t0 < 1.0
    assert rc_fifo == 1
    capsys.readouterr()

    # prune_tasks must NOT delete victim_log when pruning spoofed_legacy_id.
    res = db.prune_tasks(keep_days=0, keep_min=0, dry_run=False, bus_dir=bus_dir)
    assert res["deleted_tasks"] == 1
    assert res["deleted_logs"] == 0
    assert victim_log.is_file()
    assert victim_log.read_text(encoding="utf-8") == "VICTIM_SECRET_CONTENT\n"


def test_t12_request_id_idempotency_resets_after_history_prune(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T12: request_id deduplicates while task exists in history and may be reused after pruning."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    t1, d1 = db.enqueue_command(
        "echo step1",
        str(work),
        request_id="job-key-1",
        workspace_key=str(work),
        bus_dir=bus_dir,
    )
    assert d1 is False
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == t1["task_id"]
    assert (
        db.complete_task(t1["task_id"], status="done", exit_code=0, summary="step1\n", bus_dir=bus_dir)
        == "committed"
    )

    # While retained, replay deduplicates to t1.
    t1_dup, d1_dup = db.enqueue_command("echo step1", str(work), request_id="job-key-1", bus_dir=bus_dir)
    assert d1_dup is True and t1_dup["task_id"] == t1["task_id"]

    # After pruning completed history, the same request_id creates a fresh task as documented.
    pruned = db.prune_tasks(keep_days=0, keep_min=0, dry_run=False, bus_dir=bus_dir)
    assert pruned["deleted_tasks"] == 1
    t2, d2 = db.enqueue_command("echo step1", str(work), request_id="job-key-1", bus_dir=bus_dir)
    assert d2 is False and t2["task_id"] != t1["task_id"]
