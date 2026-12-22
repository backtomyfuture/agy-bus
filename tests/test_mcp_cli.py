"""Tests for agy_bus.mcp_server (6 tools, <=4.5KB schema, zero subprocesses) and agy_bus.cli."""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import logging
import os
import sqlite3
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from mcp.shared.memory import create_connected_server_and_client_session
from mcp.types import CallToolResult, TextContent

from agy_bus import __version__, cli, db, mcp_server
from agy_bus.worker import HostCommandWorker, WorkerConfig


def _parse_tool_json(result: CallToolResult) -> dict[str, Any]:
    assert isinstance(result, CallToolResult)
    assert len(result.content) == 1
    block = result.content[0]
    assert isinstance(block, TextContent)
    data = json.loads(block.text)
    assert isinstance(data, dict)
    return data


def _parse_tool_list(result: CallToolResult) -> list[dict[str, Any]]:
    assert isinstance(result, CallToolResult)
    items: list[dict[str, Any]] = []
    for block in result.content:
        assert isinstance(block, TextContent)
        data = json.loads(block.text)
        assert isinstance(data, dict)
        items.append(data)
    return items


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
    assert all(t.outputSchema is None for t in tools)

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
        res_call = asyncio.run(
            mcp_server.run_host_command(
                command="echo hello_v2",
                cwd=str(work_a),
                wait_seconds=10,
                request_id="idem-1",
            )
        )
        assert res_call.isError is False
        res = _parse_tool_json(res_call)
        assert res["found"] is True
        assert res["status"] == "done"
        assert res["exit_code"] == 0
        assert "hello_v2" in res["summary"]

        # Duplicate request_id with identical params returns same task with deduplicated=True
        dup_call = asyncio.run(
            mcp_server.run_host_command(
                command="echo hello_v2",
                cwd=str(work_a),
                wait_seconds=0,
                request_id="idem-1",
            )
        )
        assert dup_call.isError is False
        dup = _parse_tool_json(dup_call)
        assert dup["task_id"] == res["task_id"]
        assert dup["deduplicated"] is True
        assert "hello_v2" in dup["summary"]

        # P2-4: Reusing request_id with a different command returns explicit conflict error
        conflict_call = asyncio.run(
            mcp_server.run_host_command(
                command="echo different_should_conflict",
                cwd=str(work_a),
                wait_seconds=0,
                request_id="idem-1",
            )
        )
        assert conflict_call.isError is True
        conflict = _parse_tool_json(conflict_call)
        assert conflict["error"] == "request_id_conflict"
        assert conflict["existing_task_id"] == res["task_id"]

        # list_tasks(cwd=...) filters properly
        res_b_call = asyncio.run(
            mcp_server.run_host_command(command="echo proj_b", cwd=str(work_b), wait_seconds=5)
        )
        assert res_b_call.isError is False
        res_b = _parse_tool_json(res_b_call)
        assert res_b["status"] == "failed"  # outside allowed_roots
        only_a_call = asyncio.run(mcp_server.list_tasks(limit=10, cwd=str(work_a)))
        assert only_a_call.isError is False
        only_a = _parse_tool_list(only_a_call)
        assert [item["task_id"] for item in only_a] == [res["task_id"]]

        # get_host_info must NEVER spawn subprocesses
        def _boom(*_args, **_kwargs):
            raise AssertionError("get_host_info must not spawn subprocesses")

        monkeypatch.setattr(subprocess, "Popen", _boom)
        monkeypatch.setattr(subprocess, "run", _boom)
        info_call = asyncio.run(mcp_server.get_host_info(cwd=str(work_a), include_path=False))
        assert info_call.isError is False
        info = _parse_tool_json(info_call)
        assert info["worker_alive"] is True
        assert info["bridge_version"] == __version__
        assert info["worker_version"] == __version__
        assert info["version_compatible"] is True
        assert info["cwd_allowed"] is True
        assert "path" not in info
        assert set(info["tools"]) == {"git", "gh", "node", "npm", "python3", "uv"}

        info_b_call = asyncio.run(mcp_server.get_host_info(cwd=str(work_b), include_path=True))
        assert info_b_call.isError is False
        info_b = _parse_tool_json(info_b_call)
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
    info_call = asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path)))
    assert info_call.isError is False
    info = _parse_tool_json(info_call)
    assert info["worker_alive"] is True
    assert info["version_compatible"] is False
    assert info["allowed_roots_invalid"] is True
    assert "cwd_allowed" not in info
    assert info["cwd_allowed_unknown"] is True

    # Medium 1: ANY malformed item inside allowed_roots invalidates the entire list.
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": db.utc_now_iso(),
            "allowed_roots": [123, None, str(tmp_path)],
        },
        bus_dir=bus_dir,
    )
    info2_call = asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path)))
    assert info2_call.isError is False
    info2 = _parse_tool_json(info2_call)
    assert info2["allowed_roots_invalid"] is True
    assert "cwd_allowed" not in info2
    assert info2["cwd_allowed_unknown"] is True

    # Valid list of absolute paths evaluates cwd_allowed normally.
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": db.utc_now_iso(),
            "allowed_roots": [str(tmp_path)],
        },
        bus_dir=bus_dir,
    )
    info3_call = asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path)))
    assert info3_call.isError is False
    info3 = _parse_tool_json(info3_call)
    assert info3["cwd_allowed"] is True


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
    status_call = asyncio.run(mcp_server.get_task_status(tid))
    assert status_call.isError is False
    status = _parse_tool_json(status_call)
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

    async def _run_with_ticker() -> tuple[CallToolResult, float, int]:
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

    res_call, elapsed, ticks = asyncio.run(_run_with_ticker())
    rel_thread.join(timeout=3)
    assert released.is_set()
    assert res_call.isError is False
    res = _parse_tool_json(res_call)
    assert res.get("found") is True and res.get("status") == "pending"
    assert elapsed < 2.45, f"Deadline budget exceeded: elapsed={elapsed:.2f}s"
    assert ticks >= 8, f"Event loop appears blocked during DB wait (ticks={ticks})"

    # Case 2: Sustained DB lock exceeding bridge busy_timeout returns structured retryable db_busy.
    monkeypatch.setenv("AGY_MCP_DB_BUSY_TIMEOUT_MS", "300")
    lock2 = sqlite3.connect(str(db.get_db_path(bus_dir)), isolation_level=None, check_same_thread=False)
    lock2.execute("BEGIN EXCLUSIVE;")
    try:
        t0 = time.monotonic()
        busy_call = asyncio.run(mcp_server.run_host_command("echo blocked", str(work), wait_seconds=1))
        busy_elapsed = time.monotonic() - t0
        assert busy_call.isError is True
        busy_res = _parse_tool_json(busy_call)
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


def test_mcp_protocol_handshake_schema_and_annotations() -> None:
    """Real MCP session handshake reports package version, 6 tools <=4.5KB, and accurate annotations."""

    async def _run() -> None:
        async with create_connected_server_and_client_session(mcp_server.mcp._mcp_server) as session:
            init = await session.initialize()
            assert init.serverInfo.version == __version__
            assert init.serverInfo.version != importlib.metadata.version("mcp")

            tools_res = await session.list_tools()
            tools = tools_res.tools
            assert len(tools) == 6
            assert all(t.outputSchema is None for t in tools)
            serialized = json.dumps(
                [t.model_dump(mode="json", exclude_none=True) for t in tools],
                ensure_ascii=False,
            )
            assert len(serialized.encode("utf-8")) <= 4500

            resources_res = await session.list_resources()
            assert resources_res.resources == []

            by_name = {t.name: t for t in tools}
            run_ann = by_name["run_host_command"].annotations
            assert run_ann is not None
            assert run_ann.readOnlyHint is False
            assert run_ann.destructiveHint is True
            assert run_ann.idempotentHint is False
            assert run_ann.openWorldHint is True

            cancel_ann = by_name["cancel_task"].annotations
            assert cancel_ann is not None
            assert cancel_ann.readOnlyHint is False
            assert cancel_ann.destructiveHint is True
            assert cancel_ann.idempotentHint is True
            assert cancel_ann.openWorldHint is False

            for ro_name in ("get_task_status", "read_task_output", "list_tasks", "get_host_info"):
                ro_ann = by_name[ro_name].annotations
                assert ro_ann is not None
                assert ro_ann.readOnlyHint is True
                assert ro_ann.destructiveHint is False
                assert ro_ann.idempotentHint is True
                assert ro_ann.openWorldHint is False

    asyncio.run(_run())


def test_mcp_protocol_is_error_contracts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify CallToolResult.isError contracts over a real MCP client/server session."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setenv("AGY_MCP_DB_BUSY_TIMEOUT_MS", "250")
    db.init_db(bus_dir)

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.05,
        allowed_roots=[str(work)],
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

        async def _run() -> None:
            async with create_connected_server_and_client_session(mcp_server.mcp._mcp_server) as session:
                await session.initialize()

                # list_tasks empty -> isError=False, content=[]
                empty_list = await session.call_tool("list_tasks", {"limit": 10})
                assert empty_list.isError is False
                assert empty_list.content == []

                # Invalid parameters on run_host_command -> isError=True
                bad_run = await session.call_tool(
                    "run_host_command",
                    {"command": "echo hi", "cwd": "relative/path", "wait_seconds": 0},
                )
                assert bad_run.isError is True
                assert _parse_tool_json(bad_run)["error"] == "invalid_parameters"

                # Invalid status on direct list_tasks call (ValueError) -> isError=True
                bad_list_direct = await mcp_server.list_tasks(status="not_a_status")  # type: ignore[arg-type]
                assert bad_list_direct.isError is True
                assert _parse_tool_json(bad_list_direct)["error"] == "invalid_parameters"

                # Invalid status on MCP list_tasks call -> isError=True
                bad_list_mcp = await session.call_tool("list_tasks", {"status": "not_a_status"})
                assert bad_list_mcp.isError is True

                # Successful command -> isError=False
                ok_call = await session.call_tool(
                    "run_host_command",
                    {"command": "echo ok_proto", "cwd": str(work), "wait_seconds": 10, "request_id": "proto-ok"},
                )
                assert ok_call.isError is False
                ok_data = _parse_tool_json(ok_call)
                assert ok_data["status"] == "done"
                assert ok_data["exit_code"] == 0

                # request_id_conflict -> isError=True
                conflict_call = await session.call_tool(
                    "run_host_command",
                    {"command": "echo clash", "cwd": str(work), "wait_seconds": 0, "request_id": "proto-ok"},
                )
                assert conflict_call.isError is True
                conflict_data = _parse_tool_json(conflict_call)
                assert conflict_data["error"] == "request_id_conflict"
                assert conflict_data["existing_task_id"] == ok_data["task_id"]

                # Non-zero shell exit code -> isError=False
                nonzero_call = await session.call_tool(
                    "run_host_command",
                    {"command": "echo oops && exit 7", "cwd": str(work), "wait_seconds": 10},
                )
                assert nonzero_call.isError is False
                nonzero_data = _parse_tool_json(nonzero_call)
                assert nonzero_data["status"] == "failed"
                assert nonzero_data["exit_code"] == 7

                # list_tasks with 2 tasks -> isError=False and 2 TextContent blocks
                list_call = await session.call_tool("list_tasks", {"limit": 10, "cwd": str(work)})
                assert list_call.isError is False
                items = _parse_tool_list(list_call)
                assert len(items) == 2

                # Missing task across get_task_status / read_task_output / cancel_task -> isError=True
                missing_id = "task_1_deadbeef"
                gs_miss = await session.call_tool("get_task_status", {"task_id": missing_id})
                assert gs_miss.isError is True
                assert _parse_tool_json(gs_miss)["error"] == "task_not_found"

                ro_miss = await session.call_tool("read_task_output", {"task_id": missing_id})
                assert ro_miss.isError is True
                assert _parse_tool_json(ro_miss)["error"] == "task_not_found"

                ct_miss = await session.call_tool("cancel_task", {"task_id": missing_id})
                assert ct_miss.isError is True
                ct_miss_data = _parse_tool_json(ct_miss)
                assert ct_miss_data["error"] == "task_not_found"
                assert ct_miss_data["cancelled"] is False
                assert ct_miss_data["status"] is None

                # read_task_output invalid parameters and invalid cursor -> isError=True
                ro_bad = await session.call_tool("read_task_output", {"task_id": "bad-id"})
                assert ro_bad.isError is True
                assert _parse_tool_json(ro_bad)["error"] == "invalid_parameters"

                ro_cur = await session.call_tool(
                    "read_task_output",
                    {"task_id": ok_data["task_id"], "cursor": "bogus:1:2:3:4:5"},
                )
                assert ro_cur.isError is True
                assert _parse_tool_json(ro_cur)["error"] == "invalid_cursor"

                # cancel_task on pending task (via worker stop or direct DB insert) and repeat on terminal -> isError=False
                pending_task, _ = db.enqueue_command("sleep 30", str(work), bus_dir=bus_dir)
                # Ensure cancel works cleanly on either pending or running task; repeat cancel on terminal is isError=False.
                cancel_first = await session.call_tool("cancel_task", {"task_id": pending_task["task_id"]})
                assert cancel_first.isError is False
                assert _parse_tool_json(cancel_first)["cancelled"] is True

                cancel_terminal = await session.call_tool("cancel_task", {"task_id": ok_data["task_id"]})
                assert cancel_terminal.isError is False
                term_data = _parse_tool_json(cancel_terminal)
                assert term_data["cancelled"] is False
                assert term_data["status"] == "done"

                # Pre-enqueue db_busy and read/list/cancel db_busy -> isError=True
                lock_conn = sqlite3.connect(str(db.get_db_path(bus_dir)), isolation_level=None, check_same_thread=False)
                lock_conn.execute("BEGIN EXCLUSIVE;")
                try:
                    busy_run = await session.call_tool(
                        "run_host_command",
                        {"command": "echo blocked", "cwd": str(work), "wait_seconds": 1},
                    )
                    assert busy_run.isError is True
                    busy_run_data = _parse_tool_json(busy_run)
                    assert busy_run_data["error"] == "db_busy"
                    assert busy_run_data["retryable"] is True

                    busy_cancel = await session.call_tool("cancel_task", {"task_id": ok_data["task_id"]})
                    assert busy_cancel.isError is True
                    assert _parse_tool_json(busy_cancel)["error"] == "db_busy"

                    # Force OperationalError on read-only paths too (WAL allows reads under BEGIN EXCLUSIVE).
                    def _raise_locked(*_a: Any, **_kw: Any) -> Any:
                        raise sqlite3.OperationalError("database is locked")

                    monkeypatch.setattr(db, "list_tasks", _raise_locked)
                    busy_list = await session.call_tool("list_tasks", {"limit": 5})
                    assert busy_list.isError is True
                    busy_list_data = _parse_tool_json(busy_list)
                    assert busy_list_data["error"] == "db_busy"
                    assert busy_list_data["retryable"] is True

                    monkeypatch.setattr(mcp_server.output, "read_output", _raise_locked)
                    busy_read = await session.call_tool("read_task_output", {"task_id": ok_data["task_id"]})
                    assert busy_read.isError is True
                    assert _parse_tool_json(busy_read)["error"] == "db_busy"
                finally:
                    lock_conn.execute("ROLLBACK;")
                    lock_conn.close()

        asyncio.run(_run())
    finally:
        w.stop()
        th.join(timeout=5)


def test_mcp_protocol_p0_2_post_enqueue_poll_db_busy_preserves_task_id(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P0-2: If enqueue commits but status polling hits db_busy, return isError=False with accepted task_id."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    real_get_task = db.get_task

    def _poll_locked(*_args: Any, **_kwargs: Any) -> Any:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(db, "get_task", _poll_locked)

    async def _run() -> None:
        async with create_connected_server_and_client_session(mcp_server.mcp._mcp_server) as session:
            await session.initialize()

            # Fresh enqueue with wait_seconds > 0
            first_call = await session.call_tool(
                "run_host_command",
                {"command": "echo once", "cwd": str(work), "wait_seconds": 1, "request_id": "p02-key"},
            )
            assert first_call.isError is False
            first = _parse_tool_json(first_call)
            assert first["accepted"] is True
            assert first["status"] == "unknown"
            assert first["poll_error"] == "db_busy"
            assert "retryable" not in first
            assert "Do NOT re-run" in first["hint"]
            assert "deduplicated" not in first
            enqueued_id = first["task_id"]

            stored = real_get_task(enqueued_id, bus_dir=bus_dir)
            assert stored is not None
            assert stored["status"] == "pending"  # "unknown" must never be persisted in SQLite

            # Deduplicated replay with wait_seconds=0 still polls and must retain deduplicated=True
            dup_call = await session.call_tool(
                "run_host_command",
                {"command": "echo once", "cwd": str(work), "wait_seconds": 0, "request_id": "p02-key"},
            )
            assert dup_call.isError is False
            dup = _parse_tool_json(dup_call)
            assert dup["accepted"] is True
            assert dup["task_id"] == enqueued_id
            assert dup["status"] == "unknown"
            assert dup["poll_error"] == "db_busy"
            assert dup["deduplicated"] is True
            assert "retryable" not in dup
            assert "Do NOT re-run" in dup["hint"]

            stored_after = real_get_task(enqueued_id, bus_dir=bus_dir)
            assert stored_after is not None
            assert stored_after["status"] == "pending"

    asyncio.run(_run())


def test_get_host_info_full_runtime_and_offline_unknowns(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-8b/C5/P1-5: Expose allow_host_commands=False & degraded state; never fake offline cwd/tools."""
    bus_dir = tmp_path / "bus"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setenv("AGY_MAX_WAIT_SECONDS", "25")
    monkeypatch.setenv("AGY_DEFAULT_WAIT_SECONDS", "12")
    db.init_db(bus_dir)

    # Case 1: No host_state.json -> worker offline, unknown cwd_allowed & tools
    no_state_call = asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path)))
    assert no_state_call.isError is False
    no_state = _parse_tool_json(no_state_call)
    assert no_state["worker_alive"] is False
    assert no_state["max_wait_seconds"] == 25
    assert no_state["default_wait_seconds"] == 12
    assert "cwd_allowed" not in no_state
    assert no_state["cwd_allowed_unknown"] is True
    assert no_state["tools"] == {}
    assert no_state["tools_unknown"] is True

    # Case 2: Stale heartbeat -> still unknown cwd_allowed & tools (never fall back to bridge PATH)
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": "2020-01-01T00:00:00.000+00:00",
            "allow_host_commands": False,
            "allowed_roots": [str(tmp_path)],
            "default_task_timeout": 180,
            "queue_ttl": 600,
            "degraded": True,
            "pending_completions": 2,
            "last_persistence_error": "old error",
            "path": "/usr/bin:/bin",
        },
        bus_dir=bus_dir,
    )
    stale = _parse_tool_json(asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path))))
    assert stale["worker_alive"] is False
    assert "allow_host_commands" not in stale
    assert "allowed_roots" not in stale
    assert "cwd_allowed" not in stale
    assert stale["cwd_allowed_unknown"] is True
    assert stale["tools"] == {}
    assert stale["tools_unknown"] is True
    assert "default_task_timeout" not in stale
    assert "degraded" not in stale
    assert "pending_completions" not in stale
    assert "last_persistence_error" not in stale

    # Case 3: Alive Worker with allow_host_commands=False and degraded state
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": db.utc_now_iso(),
            "allow_host_commands": False,
            "allowed_roots": [str(tmp_path)],
            "default_task_timeout": 180,
            "queue_ttl": 600,
            "degraded": True,
            "pending_completions": 3,
            "last_persistence_error": "disk full",
            "path": "/usr/bin:/bin",
        },
        bus_dir=bus_dir,
    )
    alive_deg = _parse_tool_json(asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path))))
    assert alive_deg["worker_alive"] is True
    assert "allow_host_commands" in alive_deg
    assert alive_deg["allow_host_commands"] is False
    assert alive_deg["default_task_timeout"] == 180
    assert alive_deg["queue_ttl"] == 600
    assert alive_deg["degraded"] is True
    assert alive_deg["pending_completions"] == 3
    assert alive_deg["last_persistence_error"] == "disk full"
    assert alive_deg["cwd_allowed"] is True
    assert "tools_unknown" not in alive_deg
    assert set(alive_deg["tools"]) == {"git", "gh", "node", "npm", "python3", "uv"}

    # Case 4: Alive Worker missing allowed_roots and with empty path
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": db.utc_now_iso(),
            "allow_host_commands": True,
            "degraded": False,
            "pending_completions": 0,
            "path": "",
        },
        bus_dir=bus_dir,
    )
    alive_missing = _parse_tool_json(asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path))))
    assert alive_missing["allow_host_commands"] is True
    assert "degraded" not in alive_missing
    assert "pending_completions" not in alive_missing
    assert "last_persistence_error" not in alive_missing
    assert "cwd_allowed" not in alive_missing
    assert alive_missing["cwd_allowed_unknown"] is True
    assert alive_missing["tools"] == {}
    assert alive_missing["tools_unknown"] is True

    # Case 5: get_host_info, list_tasks, and cancel_task do not block the asyncio event loop
    def _slow_host_info(cwd: str, include_path: bool) -> tuple[dict[str, Any], bool]:
        time.sleep(0.25)
        return {"ok": True, "cwd": cwd, "include_path": include_path}, False

    def _slow_list(limit: int, status: str, cwd: str) -> list[dict[str, Any]]:
        time.sleep(0.25)
        return []

    def _slow_cancel(task_id: str) -> dict[str, Any]:
        time.sleep(0.25)
        return {"task_id": task_id, "cancelled": False, "status": "done", "message": "done"}

    monkeypatch.setattr(mcp_server, "_get_host_info_sync", _slow_host_info)
    monkeypatch.setattr(mcp_server, "_list_tasks_sync", _slow_list)
    monkeypatch.setattr(db, "cancel_task", _slow_cancel)

    async def _verify_non_blocking() -> int:
        ticks = 0
        stop = False

        async def _ticker() -> None:
            nonlocal ticks
            while not stop:
                ticks += 1
                await asyncio.sleep(0.02)

        t = asyncio.create_task(_ticker())
        try:
            r1, r2, r3 = await asyncio.gather(
                mcp_server.get_host_info(cwd=str(tmp_path)),
                mcp_server.list_tasks(limit=5),
                mcp_server.cancel_task("task_1_aaaaaaaa"),
            )
            assert r1.isError is False
            assert r2.isError is False
            assert r3.isError is False
        finally:
            stop = True
            await t
        return ticks

    ticks = asyncio.run(_verify_non_blocking())
    assert ticks >= 6, f"Async tool calls blocked event loop (ticks={ticks})"


def test_mcp_logging_private_mode_fifo_symlink_and_stderr_quiet(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """C3: Tighten log mode to 0600, refuse symlink/FIFO without crashing, keep stderr at WARNING."""
    bus_dir = tmp_path / "bus"
    logs_dir = bus_dir / "logs"
    logs_dir.mkdir(parents=True)
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    # 1. Pre-existing regular log file with 0644 is tightened via fchmod to 0600; INFO goes to file, not stderr.
    log_file = logs_dir / "mcp_server.log"
    log_file.write_text("existing\n", encoding="utf-8")
    os.chmod(log_file, 0o644)

    mcp_server._configure_logging(attach_file=True)
    assert stat.S_IMODE(log_file.stat().st_mode) == 0o600
    root_handlers = logging.getLogger().handlers
    stderr_handlers = [h for h in root_handlers if type(h) is logging.StreamHandler]
    assert len(stderr_handlers) == 1
    assert stderr_handlers[0].level == logging.WARNING

    logging.getLogger("agy_bus.mcp_server").info("info-only-file-entry")
    logging.getLogger("mcp.server.lowlevel.server").info("noisy-rpc-info")
    logging.getLogger("mcp.server.fastmcp").info("noisy-fastmcp-info")
    logging.getLogger("agy_bus.mcp_server").warning("warn-visible-stderr")

    err_text = capsys.readouterr().err
    assert "info-only-file-entry" not in err_text
    assert "noisy-rpc-info" not in err_text
    assert "noisy-fastmcp-info" not in err_text
    assert "warn-visible-stderr" in err_text

    file_text = log_file.read_text(encoding="utf-8")
    assert "info-only-file-entry" in file_text
    assert "noisy-rpc-info" not in file_text
    assert "noisy-fastmcp-info" not in file_text
    assert "warn-visible-stderr" in file_text

    # Reset file handler before unlinking.
    mcp_server._configure_logging(attach_file=False)

    # 2. Symlink at mcp_server.log is refused with stderr WARNING and leaves target untouched.
    target = tmp_path / "victim.log"
    target.write_text("untouched\n", encoding="utf-8")
    os.chmod(target, 0o644)
    log_file.unlink()
    log_file.symlink_to(target)
    mcp_server._configure_logging(attach_file=True)
    sym_err = capsys.readouterr().err
    assert "WARNING" in sym_err
    assert "Skipping MCP log file" in sym_err
    assert stat.S_IMODE(target.stat().st_mode) == 0o644
    assert target.read_text(encoding="utf-8") == "untouched\n"
    log_file.unlink()

    # 3. FIFO at mcp_server.log (no reader) is refused non-blockingly with stderr WARNING.
    os.mkfifo(log_file)
    t0 = time.monotonic()
    mcp_server._configure_logging(attach_file=True)
    assert time.monotonic() - t0 < 1.0
    fifo_err = capsys.readouterr().err
    assert "WARNING" in fifo_err
    assert "Skipping MCP log file" in fifo_err

    # 4. FIFO with an active reader is still refused by S_ISREG fstat check.
    reader_ready = threading.Event()
    stop_reader = threading.Event()

    def _hold_fifo_reader() -> None:
        fd = os.open(str(log_file), os.O_RDONLY | os.O_NONBLOCK)
        try:
            reader_ready.set()
            stop_reader.wait(timeout=2.0)
        finally:
            os.close(fd)

    reader = threading.Thread(target=_hold_fifo_reader, daemon=True)
    reader.start()
    assert reader_ready.wait(timeout=1.0)
    try:
        t1 = time.monotonic()
        mcp_server._configure_logging(attach_file=True)
        assert time.monotonic() - t1 < 1.0
        fifo_err2 = capsys.readouterr().err
        assert "Refusing non-regular MCP log file" in fifo_err2
    finally:
        stop_reader.set()
        reader.join(timeout=2.0)
        mcp_server._configure_logging(attach_file=False)


@pytest.mark.parametrize(
    "raw_bytes",
    [
        b"\xff\xfe",
        b'{"n": ' + b"9" * 5000 + b"}",
        b"[" * 1200 + b"]" * 1200,
    ],
)
def test_corrupted_host_state_does_not_lose_task_id_or_crash(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    raw_bytes: bytes,
) -> None:
    """High 1: Corrupted host_state.json (invalid UTF-8, huge int, deep nesting) never breaks MCP calls."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)
    db.get_host_state_path(bus_dir).write_bytes(raw_bytes)

    assert db.read_host_state(bus_dir) is None

    async def _run() -> None:
        async with create_connected_server_and_client_session(mcp_server.mcp._mcp_server) as session:
            await session.initialize()

            run_call = await session.call_tool(
                "run_host_command",
                {"command": "echo safe", "cwd": str(work), "wait_seconds": 0, "request_id": "corrupt-state-1"},
            )
            assert run_call.isError is False
            run_data = _parse_tool_json(run_call)
            tid = run_data["task_id"]
            assert tid.startswith("task_")

            # Deduplicated call triggers _get_task_status_until -> _build_hint -> read_host_state().
            dup_call = await session.call_tool(
                "run_host_command",
                {"command": "echo safe", "cwd": str(work), "wait_seconds": 0, "request_id": "corrupt-state-1"},
            )
            assert dup_call.isError is False
            dup_data = _parse_tool_json(dup_call)
            assert dup_data["task_id"] == tid
            assert dup_data["deduplicated"] is True

            status_call = await session.call_tool("get_task_status", {"task_id": tid})
            assert status_call.isError is False
            assert _parse_tool_json(status_call)["task_id"] == tid

            info_call = await session.call_tool("get_host_info", {"cwd": str(work)})
            assert info_call.isError is False
            info = _parse_tool_json(info_call)
            assert info["worker_alive"] is False
            assert info["cwd_allowed_unknown"] is True
            assert info["tools_unknown"] is True

    asyncio.run(_run())


def test_post_enqueue_poll_non_busy_exception_preserves_task_id(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """High 1: Any post-enqueue polling exception (even DatabaseError) keeps task_id and returns isError=False."""
    bus_dir = tmp_path / "bus"
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    real_get_task = db.get_task

    def _boom_disk_io(*_args: Any, **_kwargs: Any) -> Any:
        raise sqlite3.DatabaseError("disk I/O error")

    monkeypatch.setattr(db, "get_task", _boom_disk_io)

    async def _run() -> None:
        async with create_connected_server_and_client_session(mcp_server.mcp._mcp_server) as session:
            await session.initialize()

            first_call = await session.call_tool(
                "run_host_command",
                {"command": "echo once", "cwd": str(work), "wait_seconds": 1, "request_id": "nonbusy-poll-1"},
            )
            assert first_call.isError is False
            first = _parse_tool_json(first_call)
            assert first["accepted"] is True
            assert first["status"] == "unknown"
            assert first["poll_error"] == "DatabaseError"
            assert "retryable" not in first
            assert "Do NOT re-run" in first["hint"]
            assert "deduplicated" not in first
            tid = first["task_id"]

            stored = real_get_task(tid, bus_dir=bus_dir)
            assert stored is not None and stored["status"] == "pending"

            dup_call = await session.call_tool(
                "run_host_command",
                {"command": "echo once", "cwd": str(work), "wait_seconds": 0, "request_id": "nonbusy-poll-1"},
            )
            assert dup_call.isError is False
            dup = _parse_tool_json(dup_call)
            assert dup["accepted"] is True
            assert dup["task_id"] == tid
            assert dup["status"] == "unknown"
            assert dup["poll_error"] == "DatabaseError"
            assert dup["deduplicated"] is True
            assert "retryable" not in dup

    asyncio.run(_run())

    # Also verify _build_hint unexpected exceptions degrade gracefully to hint=None.
    monkeypatch.setattr(db, "get_task", real_get_task)

    def _boom_hint(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("unexpected hint failure")

    monkeypatch.setattr(mcp_server, "_build_hint", _boom_hint)
    stored_task = real_get_task(db.list_tasks(limit=1, bus_dir=bus_dir)[0]["id"], bus_dir=bus_dir)
    assert stored_task is not None
    status_call = asyncio.run(mcp_server.get_task_status(stored_task["id"]))
    assert status_call.isError is False
    assert "hint" not in _parse_tool_json(status_call)


@pytest.mark.parametrize(
    "bad_roots",
    [
        [123],
        [None],
        [""],
        ["   "],
        ["relative"],
        ["/a\x00b"],
        "__TMP_AND_BAD__",
    ],
)
def test_get_host_info_rejects_any_malformed_allowed_roots_entry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    bad_roots: Any,
) -> None:
    """Medium 1: Any malformed allowed_roots item invalidates the entire list."""
    bus_dir = tmp_path / "bus"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    roots_value = [str(tmp_path), 123] if bad_roots == "__TMP_AND_BAD__" else bad_roots
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": db.utc_now_iso(),
            "allowed_roots": roots_value,
            "path": "/usr/bin:/bin",
        },
        bus_dir=bus_dir,
    )
    info_call = asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path)))
    assert info_call.isError is False
    info = _parse_tool_json(info_call)
    assert info["allowed_roots_invalid"] is True
    assert info["cwd_allowed_unknown"] is True
    assert "cwd_allowed" not in info
    assert "allowed_roots" not in info


def test_get_host_info_string_bool_future_heartbeat_and_invalid_cwd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Low 2/3/4: Reject string booleans, future heartbeats (>60s), and invalid cwd values."""
    bus_dir = tmp_path / "bus"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    # Low 2: "false" string must NOT be coerced to allow_host_commands=True.
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": db.utc_now_iso(),
            "allow_host_commands": "false",
            "allowed_roots": [str(tmp_path)],
            "path": "/usr/bin:/bin",
        },
        bus_dir=bus_dir,
    )
    str_bool_info = _parse_tool_json(asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path))))
    assert str_bool_info["worker_alive"] is True
    assert "allow_host_commands" not in str_bool_info

    # Low 3: Heartbeat 10 years in the future must be treated as invalid/offline.
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": "2036-12-22T00:00:00.000+00:00",
            "allow_host_commands": True,
            "allowed_roots": [str(tmp_path)],
            "path": "/usr/bin:/bin",
        },
        bus_dir=bus_dir,
    )
    future_info = _parse_tool_json(asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path))))
    assert future_info["worker_alive"] is False
    assert "heartbeat_age_seconds" not in future_info
    assert "allow_host_commands" not in future_info
    assert "allowed_roots" not in future_info
    assert future_info["cwd_allowed_unknown"] is True
    assert future_info["tools_unknown"] is True

    # Low 4: Invalid cwd (relative or control/NUL byte) returns isError=True invalid_parameters JSON.
    for bad_cwd in ("relative", "/a\x00b"):
        bad_call = asyncio.run(mcp_server.get_host_info(cwd=bad_cwd))
        assert bad_call.isError is True
        bad_data = _parse_tool_json(bad_call)
        assert bad_data["error"] == "invalid_parameters"


def test_lone_surrogates_and_corrupt_quarantine_serialize_safely(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lone UTF-16 surrogates and NUL-corrupted quarantine entries never break stdio JSON serialization."""
    bus_dir = tmp_path / "bus"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    # 1. host_state.json containing JSON-escaped lone surrogates in path, env fields, and allowed_roots.
    db.get_host_state_path(bus_dir).write_text(
        json.dumps(
            {
                "worker_pid": os.getpid(),
                "worker_version": __version__,
                "heartbeat_at": db.utc_now_iso(),
                "path": "/usr/bin:/bad\udcff/bin",
                "shell": "/bin/zsh\udcff",
                "allowed_roots": ["/\ud800"],
            },
            ensure_ascii=True,
        ),
        encoding="utf-8",
    )
    info_call = asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path), include_path=True))
    assert info_call.isError is False
    dumped = info_call.model_dump_json()
    roundtrip = json.loads(dumped)
    info = json.loads(roundtrip["content"][0]["text"])
    assert info["allowed_roots_invalid"] is True
    assert info["cwd_allowed_unknown"] is True
    assert "cwd_allowed" not in info
    assert info["path"] == "/usr/bin:/bad\udcff/bin"

    # Also verify _json_list_result escapes lone surrogates cleanly.
    list_res = mcp_server._json_list_result([{"preview": "bad\udcfftext"}])
    assert json.loads(json.loads(list_res.model_dump_json())["content"][0]["text"])["preview"] == "bad\udcfftext"

    # 2. get_host_info(cwd="/tmp/\ud800") returns isError=True invalid_parameters and serializes cleanly.
    surr_cwd_call = asyncio.run(mcp_server.get_host_info(cwd="/tmp/\ud800"))
    assert surr_cwd_call.isError is True
    surr_dumped = surr_cwd_call.model_dump_json()
    surr_payload = json.loads(json.loads(surr_dumped)["content"][0]["text"])
    assert surr_payload["error"] == "invalid_parameters"

    # 3. Corrupted cached quarantined_workspaces with NUL byte and lone surrogate in workspace_key.
    db.get_host_state_path(bus_dir).write_text(
        json.dumps(
            {
                "worker_pid": os.getpid(),
                "worker_version": __version__,
                "heartbeat_at": db.utc_now_iso(),
                "path": "/usr/bin:/bin",
                "allowed_roots": [str(tmp_path)],
                "quarantined_workspaces": [
                    {"workspace_key": "/bad\x00path", "task_id": "task_1_00000001", "pgid": 1},
                    {"workspace_key": "/surr\ud800path", "task_id": "task_1_00000002", "pgid": 2},
                ],
            },
            ensure_ascii=True,
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(db, "list_quarantined_workspaces", lambda *_a, **_kw: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked")))
    q_call = asyncio.run(mcp_server.get_host_info(cwd=str(tmp_path)))
    assert q_call.isError is False
    q_dumped = q_call.model_dump_json()
    q_info = json.loads(json.loads(q_dumped)["content"][0]["text"])
    assert q_info["cwd_allowed"] is True
    assert "cwd_quarantined" not in q_info
