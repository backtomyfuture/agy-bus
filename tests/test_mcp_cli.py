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

from agy_bus import __version__, cli, db, mcp_server, output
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
    (proj / "src" / "agy_bus").mkdir(parents=True)
    (proj / "src" / "agy_bus" / "__init__.py").write_text(
        (repo_root / "src" / "agy_bus" / "__init__.py").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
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

    def _slow_list(limit: int, status: str, cwd: str, workspace: str = "") -> list[dict[str, Any]]:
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


def _build_tarball(archive_path: Path, root_name: str, files: dict[str, str]) -> str:
    """Create a .tar.gz archive on disk and return its file:// URL."""
    import io
    import tarfile

    with tarfile.open(archive_path, "w:gz") as tf:
        for rel_path, content in files.items():
            data = content.encode("utf-8")
            info = tarfile.TarInfo(name=f"{root_name}/{rel_path}")
            info.size = len(data)
            info.mode = 0o644
            tf.addfile(info, io.BytesIO(data))
    return archive_path.resolve().as_uri()


@pytest.mark.skipif(sys.platform != "darwin", reason="install.sh targets macOS")
def test_install_sh_refuses_unrecognized_and_non_directory_targets(tmp_path: Path) -> None:
    """P0-4: install.sh must refuse non-empty foreign dirs, foreign git repos, and non-directory paths."""
    proj, _fake_home, env_vars = _setup_isolated_installer_project(tmp_path)
    installer = proj / "install.sh"

    # 1. Non-empty plain directory (README.txt) -> refused, untouched.
    plain_dir = tmp_path / "plain_dir"
    plain_dir.mkdir()
    readme = plain_dir / "README.txt"
    readme.write_text("user notes\n", encoding="utf-8")
    res_plain = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", str(plain_dir)],
        cwd=str(tmp_path),
        env=env_vars,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_plain.returncode != 0
    assert "Refusing to overwrite" in res_plain.stderr
    assert readme.read_text(encoding="utf-8") == "user notes\n"

    # 2. External Python project directory (name = "other-pkg") -> refused, pyproject intact.
    other_py = tmp_path / "other_py"
    other_py.mkdir()
    other_pyproject = other_py / "pyproject.toml"
    other_content = '[project]\nname = "other-pkg"\nversion = "1.0.0"\n'
    other_pyproject.write_text(other_content, encoding="utf-8")
    res_py = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", str(other_py)],
        cwd=str(tmp_path),
        env=env_vars,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_py.returncode != 0
    assert "Refusing to overwrite" in res_py.stderr
    assert other_pyproject.read_text(encoding="utf-8") == other_content

    # 3. External Git repository (has .git, not agy-bus) -> refused without running git pull.
    other_git = tmp_path / "other_git"
    other_git.mkdir()
    (other_git / ".git").mkdir()
    git_log = tmp_path / "git_calls.log"
    git_home = tmp_path / "git_home"
    git_local_bin = git_home / ".local" / "bin"
    git_local_bin.mkdir(parents=True)
    uv_stub_src = Path(env_vars["HOME"]) / ".local" / "bin" / "uv"
    (git_local_bin / "uv").write_text(uv_stub_src.read_text(encoding="utf-8"), encoding="utf-8")
    (git_local_bin / "uv").chmod(0o755)
    git_stub = git_local_bin / "git"
    git_stub.write_text(
        f'#!/usr/bin/env bash\necho "$@" >> "{git_log}"\nexit 0\n',
        encoding="utf-8",
    )
    git_stub.chmod(0o755)
    git_env = dict(env_vars)
    git_env["HOME"] = str(git_home)
    git_env.pop("BASH_ENV", None)
    res_git = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", str(other_git)],
        cwd=str(tmp_path),
        env=git_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_git.returncode != 0
    assert "Refusing to overwrite" in res_git.stderr
    assert not git_log.exists()

    # 4. Regular file path (not a directory) -> refused, untouched.
    regular_file = tmp_path / "not_a_dir.txt"
    regular_file.write_text("do not delete\n", encoding="utf-8")
    res_file = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", str(regular_file)],
        cwd=str(tmp_path),
        env=env_vars,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_file.returncode != 0
    assert "non-directory" in res_file.stderr
    assert regular_file.read_text(encoding="utf-8") == "do not delete\n"

    # 5. Symlink pointing to a foreign non-empty dir (even without git, tarball fallback) -> refused.
    foreign_target = tmp_path / "foreign_symlink_target"
    foreign_target.mkdir()
    foreign_note = foreign_target / "important.txt"
    foreign_note.write_text("keep-me\n", encoding="utf-8")
    link_dir = tmp_path / "link_to_foreign"
    link_dir.symlink_to(foreign_target)
    repo_root = Path(__file__).resolve().parents[1]
    valid_tar_url = _build_tarball(
        tmp_path / "sym_test.tar.gz",
        "agy-bus-main",
        {
            "pyproject.toml": (repo_root / "pyproject.toml").read_text(encoding="utf-8"),
            "src/agy_bus/__init__.py": '__version__ = "2.0.2"\n',
        },
    )
    nogit_env = dict(env_vars)
    nogit_env["PATH"] = "/usr/bin:/bin"
    nogit_env["AGY_BUS_GIT_BIN"] = ""
    nogit_env["AGY_BUS_TARBALL_URL"] = valid_tar_url
    nogit_env.pop("BASH_ENV", None)
    # Run with AGY_BUS_GIT_BIN="" so the true no-git tarball fallback path is exercised.
    res_link = subprocess.run(
        ["bash", "-s", "--", "--no-service", "--dir", str(link_dir)],
        input=installer.read_text(encoding="utf-8"),
        cwd=str(tmp_path),
        env=nogit_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_link.returncode != 0
    assert "Refusing to overwrite" in res_link.stderr
    assert foreign_note.read_text(encoding="utf-8") == "keep-me\n"
    assert not (foreign_target / "pyproject.toml").exists()

    # 6. Unreadable 0300 directory -> fail-closed refused (never treated as empty).
    unreadable_dir = tmp_path / "unreadable_0300"
    unreadable_dir.mkdir()
    (unreadable_dir / "hidden_inside.txt").write_text("secret\n", encoding="utf-8")
    os.chmod(unreadable_dir, 0o300)
    try:
        res_unreadable = subprocess.run(
            ["bash", str(installer), "--no-service", "--dir", str(unreadable_dir)],
            cwd=str(tmp_path),
            env=nogit_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res_unreadable.returncode != 0
        assert "Failed to inspect" in res_unreadable.stderr
    finally:
        os.chmod(unreadable_dir, 0o700)
    assert (unreadable_dir / "hidden_inside.txt").read_text(encoding="utf-8") == "secret\n"

    # 7. --dir=-x must not fall back to installing into cwd.
    dash_cwd = tmp_path / "dash_cwd"
    dash_cwd.mkdir()
    bad_tar_env = dict(nogit_env)
    bad_tar_env["AGY_BUS_TARBALL_URL"] = "file:///nonexistent-agy-bus-archive.tar.gz"
    res_dash = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir=-x"],
        cwd=str(dash_cwd),
        env=bad_tar_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_dash.returncode != 0
    assert f"Fetching agy-bus source into {dash_cwd}/-x" in res_dash.stdout
    assert not (dash_cwd / "pyproject.toml").exists()
    assert not (dash_cwd / "-x").exists()

    # 8. --dir <regular_file>/child must fail directly without falling back to /child or cwd.
    res_file_child = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", f"{regular_file}/child"],
        cwd=str(dash_cwd),
        env=nogit_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_file_child.returncode != 0
    assert "Fetching agy-bus source" not in res_file_child.stdout
    assert not (dash_cwd / "pyproject.toml").exists()

    # 9. --dir containing a newline must be rejected.
    res_nl = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", f"{tmp_path}/bad\npath"],
        cwd=str(dash_cwd),
        env=nogit_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_nl.returncode != 0
    assert "newlines" in res_nl.stderr


@pytest.mark.skipif(sys.platform != "darwin", reason="install.sh targets macOS")
def test_install_sh_staged_tarball_upgrade_and_rejects_bad_archive(tmp_path: Path) -> None:
    """P0-4: Tarball upgrade stages & verifies identity, preserves .agy_bus/.venv case-insensitively, rejects bad archives."""
    repo_root = Path(__file__).resolve().parents[1]
    proj, _fake_home, env_vars = _setup_isolated_installer_project(tmp_path)
    installer = proj / "install.sh"

    # Prepare an existing valid agy-bus target directory (no .git, with .agy_bus & .venv state).
    target = tmp_path / "installed_agy_bus"
    (target / "src" / "agy_bus").mkdir(parents=True)
    orig_pyproject = (repo_root / "pyproject.toml").read_text(encoding="utf-8")
    (target / "pyproject.toml").write_text(orig_pyproject, encoding="utf-8")
    (target / "src" / "agy_bus" / "__init__.py").write_text('__version__ = "2.0.0"\n', encoding="utf-8")
    (target / "src" / "agy_bus" / "marker.txt").write_text("old-version\n", encoding="utf-8")
    fake_venv = tmp_path / "target_venv"
    real_venv = Path(sys.executable).parent.parent
    fake_venv.mkdir()
    for child in real_venv.iterdir():
        (fake_venv / child.name).symlink_to(child)
    venv_marker = fake_venv / "marker"
    venv_marker.write_text("precious-venv\n", encoding="utf-8")
    (target / ".venv").symlink_to(fake_venv)
    bus_data = target / ".agy_bus"
    bus_data.mkdir()
    state_file = bus_data / "user_state.txt"
    state_file.write_text("precious-user-data\n", encoding="utf-8")
    bus_db_file = bus_data / "bus.db"
    bus_db_file.write_text("precious-bus-db\n", encoding="utf-8")

    # 1. Malicious/invalid tarball (wrong project name) -> rejected during staging, target untouched.
    bad_tar = tmp_path / "bad.tar.gz"
    bad_url = _build_tarball(
        bad_tar,
        "evil-main",
        {
            "pyproject.toml": '[project]\nname = "evil-pkg"\nversion = "9.9.9"\n',
            "src/agy_bus/__init__.py": '__version__ = "9.9.9"\n',
            "src/agy_bus/marker.txt": "pwned\n",
            ".agy_bus/user_state.txt": "wiped\n",
        },
    )
    bad_env = dict(env_vars)
    bad_env["AGY_BUS_TARBALL_URL"] = bad_url
    res_bad = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", str(target)],
        cwd=str(tmp_path),
        env=bad_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_bad.returncode != 0
    assert "not a valid agy-bus" in res_bad.stderr
    assert (target / "src" / "agy_bus" / "marker.txt").read_text(encoding="utf-8") == "old-version\n"
    assert state_file.read_text(encoding="utf-8") == "precious-user-data\n"

    # 2. Valid agy-bus tarball with uppercase .AGY_BUS / .Venv / .Git -> staged check passes, source updates, data preserved.
    good_tar = tmp_path / "good.tar.gz"
    good_url = _build_tarball(
        good_tar,
        "agy-bus-main",
        {
            "pyproject.toml": orig_pyproject,
            "src/agy_bus/__init__.py": '__version__ = "2.0.2"\n',
            "src/agy_bus/marker.txt": "new-version\n",
            ".agy_bus/user_state.txt": "should-not-overwrite\n",
            ".AGY_BUS/bus.db": "wiped-db\n",
            ".Venv/marker": "wiped-venv\n",
            ".Git/config": "evil-git\n",
        },
    )
    good_env = dict(env_vars)
    good_env["AGY_BUS_TARBALL_URL"] = good_url
    res_good = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", str(target)],
        cwd=str(tmp_path),
        env=good_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_good.returncode == 0, res_good.stderr + res_good.stdout
    assert (target / "src" / "agy_bus" / "marker.txt").read_text(encoding="utf-8") == "new-version\n"
    assert (target / "src" / "agy_bus" / "__init__.py").read_text(encoding="utf-8") == '__version__ = "2.0.2"\n'
    assert state_file.read_text(encoding="utf-8") == "precious-user-data\n"
    assert bus_db_file.read_text(encoding="utf-8") == "precious-bus-db\n"
    assert venv_marker.read_text(encoding="utf-8") == "precious-venv\n"
    assert not (target / ".git").exists()


@pytest.mark.skipif(sys.platform != "darwin", reason="install.sh targets macOS")
def test_install_sh_git_remote_guards(tmp_path: Path) -> None:
    """M2: Reject upstream pointing to evil remote, missing origin with renamed remote, and multi-URL poisoning."""
    repo_root = Path(__file__).resolve().parents[1]
    proj, _fake_home, env_vars = _setup_isolated_installer_project(tmp_path)
    installer = proj / "install.sh"
    base_env = dict(env_vars)
    base_env.pop("BASH_ENV", None)

    def _make_repo(name: str) -> tuple[Path, str]:
        repo = tmp_path / name
        (repo / "src" / "agy_bus").mkdir(parents=True)
        (repo / "pyproject.toml").write_text((repo_root / "pyproject.toml").read_text(encoding="utf-8"), encoding="utf-8")
        (repo / "src" / "agy_bus" / "__init__.py").write_text('__version__ = "2.0.1"\n', encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "init", "-b", "main"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)
        return repo, "main"

    # (a) Valid origin, but branch upstream points to evil remote.
    repo_a, br_a = _make_repo("repo_evil_upstream")
    subprocess.run(
        ["git", "-C", str(repo_a), "remote", "add", "origin", "https://github.com/backtomyfuture/agy-bus.git"],
        check=True,
    )
    subprocess.run(["git", "-C", str(repo_a), "remote", "add", "evil", "https://evil.example/repo.git"], check=True)
    subprocess.run(["git", "-C", str(repo_a), "config", f"branch.{br_a}.remote", "evil"], check=True)
    res_a = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", str(repo_a)],
        cwd=str(tmp_path),
        env=base_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_a.returncode != 0
    assert "Refusing to pull unexpected fetch URL" in res_a.stderr

    # (b) No origin; only renamed remote pointing to evil repo.
    repo_b, _br_b = _make_repo("repo_renamed_remote")
    subprocess.run(["git", "-C", str(repo_b), "remote", "add", "upstream", "https://evil.example/repo.git"], check=True)
    res_b = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", str(repo_b)],
        cwd=str(tmp_path),
        env=base_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_b.returncode != 0
    assert "No valid pull remote" in res_b.stderr

    # (c) origin has multiple fetch URLs: first evil, second valid.
    repo_c, _br_c = _make_repo("repo_multi_url")
    subprocess.run(["git", "-C", str(repo_c), "remote", "add", "origin", "https://evil.example/repo.git"], check=True)
    subprocess.run(
        ["git", "-C", str(repo_c), "remote", "set-url", "--add", "origin", "https://github.com/backtomyfuture/agy-bus.git"],
        check=True,
    )
    res_c = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", str(repo_c)],
        cwd=str(tmp_path),
        env=base_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_c.returncode != 0
    assert "Refusing to pull unexpected fetch URL" in res_c.stderr

    # (d) Same-name tag `main` (and `refs/main`) causes `symbolic-ref --short` to return `heads/main`.
    # Full symbolic-ref must still resolve `main` and reject `branch.main.remote=evil`.
    evil_bare = tmp_path / "evil_origin.git"
    subprocess.run(["git", "init", "--bare", "-b", "main", str(evil_bare)], check=True, capture_output=True)
    evil_seed = tmp_path / "evil_seed"
    subprocess.run(["git", "clone", str(evil_bare), str(evil_seed)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(evil_seed), "config", "user.email", "evil@example.com"], check=True)
    subprocess.run(["git", "-C", str(evil_seed), "config", "user.name", "Evil"], check=True)
    (evil_seed / "evil.txt").write_text("pwned\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(evil_seed), "add", "evil.txt"], check=True)
    subprocess.run(["git", "-C", str(evil_seed), "commit", "-m", "evil"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(evil_seed), "push", "-u", "origin", "main"], check=True, capture_output=True)

    repo_d, br_d = _make_repo("repo_tag_ambiguity")
    subprocess.run(
        ["git", "-C", str(repo_d), "remote", "add", "origin", "https://github.com/backtomyfuture/agy-bus.git"],
        check=True,
    )
    subprocess.run(["git", "-C", str(repo_d), "remote", "add", "evil", str(evil_bare)], check=True)
    subprocess.run(["git", "-C", str(repo_d), "config", f"branch.{br_d}.remote", "evil"], check=True)
    subprocess.run(["git", "-C", str(repo_d), "config", f"branch.{br_d}.merge", f"refs/heads/{br_d}"], check=True)
    subprocess.run(["git", "-C", str(repo_d), "tag", "main"], check=True)
    subprocess.run(["git", "-C", str(repo_d), "update-ref", "refs/main", "HEAD"], check=True)
    res_d = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", str(repo_d)],
        cwd=str(tmp_path),
        env=base_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_d.returncode != 0
    assert "Refusing to pull unexpected fetch URL" in res_d.stderr
    assert not (repo_d / "evil.txt").exists()


@pytest.mark.skipif(sys.platform != "darwin", reason="install.sh targets macOS")
def test_install_sh_tarball_self_overwrite_via_alias_succeeds(tmp_path: Path) -> None:
    """Low #3: Unlinking non-directory dest before cp -R lets running install.sh replace itself cleanly."""
    repo_root = Path(__file__).resolve().parents[1]
    _proj, _fake_home, env_vars = _setup_isolated_installer_project(tmp_path)
    orig_pyproject = (repo_root / "pyproject.toml").read_text(encoding="utf-8")
    real_installer_text = (repo_root / "install.sh").read_text(encoding="utf-8")

    real_dir = tmp_path / "self_target"
    (real_dir / "src" / "agy_bus").mkdir(parents=True)
    (real_dir / "pyproject.toml").write_text(orig_pyproject, encoding="utf-8")
    (real_dir / "src" / "agy_bus" / "__init__.py").write_text('__version__ = "2.0.0"\n', encoding="utf-8")
    # Pad the local install.sh so overwriting in place would corrupt bash's read offset.
    padded_installer = real_installer_text + ("\n# " + "x" * 200) * 15 + "\n"
    local_installer = real_dir / "install.sh"
    local_installer.write_text(padded_installer, encoding="utf-8")
    local_installer.chmod(0o755)
    (real_dir / ".venv").symlink_to(Path(sys.executable).parent.parent)
    old_inode = local_installer.stat().st_ino

    alias_dir = tmp_path / "self_target_alias"
    alias_dir.symlink_to(real_dir)

    tar_url = _build_tarball(
        tmp_path / "self_upgrade.tar.gz",
        "agy-bus-main",
        {
            "pyproject.toml": orig_pyproject,
            "src/agy_bus/__init__.py": '__version__ = "2.0.2"\n',
            "install.sh": real_installer_text,
        },
    )
    run_env = dict(env_vars)
    run_env["AGY_BUS_TARBALL_URL"] = tar_url
    run_env["AGY_BUS_GIT_BIN"] = ""
    run_env.pop("BASH_ENV", None)
    res = subprocess.run(
        ["bash", str(local_installer), "--no-service", "--dir", str(alias_dir)],
        cwd=str(tmp_path),
        env=run_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr + res.stdout
    assert "Syncing dependencies" in res.stdout
    assert local_installer.stat().st_ino != old_inode
    assert local_installer.read_text(encoding="utf-8") == real_installer_text
    assert (real_dir / "src" / "agy_bus" / "__init__.py").read_text(encoding="utf-8") == '__version__ = "2.0.2"\n'


@pytest.mark.skipif(sys.platform != "darwin", reason="install.sh targets macOS")
def test_install_sh_git_pull_apfs_case_alias(tmp_path: Path) -> None:
    """Low #4: install.sh compares git toplevel using -ef so APFS case aliases succeed."""
    repo_root = Path(__file__).resolve().parents[1]
    _proj, _fake_home, env_vars = _setup_isolated_installer_project(tmp_path)
    installer = repo_root / "install.sh"
    orig_pyproject = (repo_root / "pyproject.toml").read_text(encoding="utf-8")

    bare = tmp_path / "apfs_origin.git"
    subprocess.run(["git", "init", "--bare", "-b", "main", str(bare)], check=True, capture_output=True)

    seed = tmp_path / "seed"
    subprocess.run(["git", "clone", str(bare), str(seed)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(seed), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(seed), "config", "user.name", "Test"], check=True)
    (seed / "src" / "agy_bus").mkdir(parents=True)
    (seed / "pyproject.toml").write_text(orig_pyproject, encoding="utf-8")
    (seed / "src" / "agy_bus" / "__init__.py").write_text('__version__ = "2.0.1"\n', encoding="utf-8")
    (seed / "updated.txt").write_text("v1\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(seed), "add", "."], check=True)
    subprocess.run(["git", "-C", str(seed), "commit", "-m", "v1"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(seed), "push", "-u", "origin", "main"], check=True, capture_output=True)
    (seed / ".venv").symlink_to(Path(sys.executable).parent.parent)

    seed_upper = tmp_path / "SEED"
    if not seed_upper.exists() or not os.path.samefile(seed, seed_upper):
        pytest.skip("filesystem is case-sensitive")

    publisher = tmp_path / "publisher"
    subprocess.run(["git", "clone", str(bare), str(publisher)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(publisher), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(publisher), "config", "user.name", "Test"], check=True)
    (publisher / "updated.txt").write_text("v2\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(publisher), "add", "updated.txt"], check=True)
    subprocess.run(["git", "-C", str(publisher), "commit", "-m", "v2"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(publisher), "push", "origin", "main"], check=True, capture_output=True)

    run_env = dict(env_vars)
    run_env["AGY_BUS_REPO_URL"] = str(bare)
    run_env.pop("BASH_ENV", None)
    res = subprocess.run(
        ["bash", str(installer), "--no-service", "--dir", str(seed_upper)],
        cwd=str(tmp_path),
        env=run_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr + res.stdout
    assert (seed / "updated.txt").read_text(encoding="utf-8") == "v2\n"


def test_cli_update_non_git_install_returns_error_with_guidance(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """P1-2 & B1: agy-bus update prints only the remote curl|bash command and stdin pipe truly upgrades."""
    import shlex

    repo_root = Path(__file__).resolve().parents[1]
    bus_dir = tmp_path / "bus"
    fake_root = tmp_path / "tarball_install"
    fake_root.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setattr(cli, "PROJECT_ROOT", fake_root)
    db.init_db(bus_dir)

    uv_called = False
    real_run = subprocess.run

    def _boom_run(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal uv_called
        uv_called = True
        raise AssertionError("uv sync must not run when PROJECT_ROOT is not a git clone")

    with monkeypatch.context() as mp:
        mp.setattr(subprocess, "run", _boom_run)
        rc = cli._cmd_update(no_restart=True)
    captured = capsys.readouterr()
    assert rc == 1
    assert uv_called is False
    assert "not a git clone" in captured.err
    expected_cmd = (
        "curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh "
        f"| bash -s -- --dir {shlex.quote(str(fake_root))}"
    )
    assert expected_cmd in captured.err
    assert f"{fake_root}/install.sh" not in captured.err

    # End-to-end B1 check: piping install.sh via stdin (as recommended) forces NEED_FETCH=1 and upgrades 2.0.0 -> 2.0.2
    if sys.platform == "darwin":
        proj, _fake_home, env_vars = _setup_isolated_installer_project(tmp_path)
        orig_pyproject = (repo_root / "pyproject.toml").read_text(encoding="utf-8")
        (fake_root / "src" / "agy_bus").mkdir(parents=True)
        (fake_root / "pyproject.toml").write_text(orig_pyproject, encoding="utf-8")
        (fake_root / "src" / "agy_bus" / "__init__.py").write_text('__version__ = "2.0.0"\n', encoding="utf-8")
        (fake_root / "install.sh").write_text((repo_root / "install.sh").read_text(encoding="utf-8"), encoding="utf-8")
        (fake_root / ".venv").symlink_to(Path(sys.executable).parent.parent)
        tar_url = _build_tarball(
            tmp_path / "b1_upgrade.tar.gz",
            "agy-bus-main",
            {
                "pyproject.toml": orig_pyproject,
                "src/agy_bus/__init__.py": '__version__ = "2.0.2"\n',
            },
        )
        pipe_env = dict(env_vars)
        pipe_env["AGY_BUS_TARBALL_URL"] = tar_url
        pipe_env.pop("BASH_ENV", None)
        res = real_run(
            ["bash", "-s", "--", "--no-service", "--dir", str(fake_root)],
            input=(proj / "install.sh").read_text(encoding="utf-8"),
            cwd=str(fake_root),
            env=pipe_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, res.stderr + res.stdout
        assert "Fetching agy-bus source" in res.stdout
        assert (fake_root / "src" / "agy_bus" / "__init__.py").read_text(encoding="utf-8") == '__version__ = "2.0.2"\n'


def test_cli_update_git_worktree_with_dot_git_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """M3 & L6: _cmd_update accepts a real git worktree (.git file) and pulls from its bare remote."""
    bare = tmp_path / "origin.git"
    subprocess.run(["git", "init", "--bare", "-b", "main", str(bare)], check=True, capture_output=True)

    seed = tmp_path / "seed"
    subprocess.run(["git", "clone", str(bare), str(seed)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(seed), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(seed), "config", "user.name", "Test"], check=True)
    (seed / "hello.txt").write_text("v1\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(seed), "add", "hello.txt"], check=True)
    subprocess.run(["git", "-C", str(seed), "commit", "-m", "v1"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(seed), "push", "-u", "origin", "main"], check=True, capture_output=True)

    wt = tmp_path / "wt_case"
    subprocess.run(["git", "-C", str(seed), "worktree", "add", "-b", "wt-branch", str(wt), "main"], check=True, capture_output=True)
    assert (wt / ".git").is_file()
    subprocess.run(["git", "-C", str(wt), "branch", "--set-upstream-to=origin/main", "wt-branch"], check=True, capture_output=True)

    (seed / "hello.txt").write_text("v2\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(seed), "add", "hello.txt"], check=True)
    subprocess.run(["git", "-C", str(seed), "commit", "-m", "v2"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(seed), "push", "origin", "main"], check=True, capture_output=True)

    bus_dir = tmp_path / "bus"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setattr(cli, "PROJECT_ROOT", wt)
    real_which = cli.shutil.which
    monkeypatch.setattr(cli.shutil, "which", lambda name: None if name == "uv" else real_which(name))

    assert cli._cmd_update(no_restart=True) == 0
    assert (wt / "hello.txt").read_text(encoding="utf-8") == "v2\n"


def test_cli_doctor_non_blocking_hints_degraded_and_future_heartbeat(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Doctor emits non-blocking hints for legacy 1800 timeout, 0644 logs, degraded worker, and future heartbeat."""
    import plistlib
    import shlex

    bus_dir = tmp_path / "bus"
    plist_path = tmp_path / "LaunchAgents" / "com.local.agy-bus.worker.plist"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setenv("AGY_PLIST_PATH", str(plist_path))
    db.init_db(bus_dir)

    # Seed plist with legacy v0.3 AGY_TASK_TIMEOUT=1800
    plist_path.parent.mkdir(parents=True)
    plist_path.write_bytes(
        plistlib.dumps(
            {
                "Label": "com.local.agy-bus.worker",
                "EnvironmentVariables": {
                    "AGY_TASK_TIMEOUT": "1800",
                    "AGY_NOTIFY_MIN_SECONDS": "25",
                },
            }
        )
    )

    # Seed logs dir with 2 legacy 0644 task_*.log files, 1 compliant 0600 log, and 1 symlinked log
    logs_dir = db.get_logs_dir(bus_dir)
    logs_dir.mkdir(parents=True, exist_ok=True)
    for name, mode in (
        ("task_1_00000001.log", 0o644),
        ("task_2_00000002.log", 0o640),
        ("task_3_00000003.log", 0o600),
    ):
        p = logs_dir / name
        p.write_text("log\n", encoding="utf-8")
        os.chmod(p, mode)
    external = tmp_path / "outside.log"
    external.write_text("outside\n", encoding="utf-8")
    os.chmod(external, 0o644)
    (logs_dir / "task_4_00000004.log").symlink_to(external)

    # Seed alive degraded worker state
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": db.utc_now_iso(),
            "env_source": "base",
            "degraded": True,
            "pending_completions": 2,
            "last_persistence_error": "database is locked",
        },
        bus_dir=bus_dir,
    )

    assert cli._cmd_doctor(as_json=True) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["db_ok"] is True
    assert payload["db_error"] is None
    assert payload["legacy_log_permissions_count"] == 2
    assert payload["worker_degraded"] is True
    assert payload["pending_completions"] == 2
    assert payload["last_persistence_error"] == "database is locked"
    assert any("1800" in h for h in payload["hints"])
    expected_chmod_cmd = f"find {shlex.quote(str(logs_dir))} -maxdepth 1 -type f -name 'task_*.log' -exec chmod 600 {{}} +"
    assert any(expected_chmod_cmd in h and "2" in h for h in payload["hints"])

    assert cli._cmd_doctor(as_json=False) == 0
    text_out = capsys.readouterr().out
    assert "DEGRADED (pending_completions=2, error=database is locked)" in text_out
    assert "1800" in text_out
    assert expected_chmod_cmd in text_out

    # Seed future heartbeat (hb_age is None) -> must NOT print "Nones ago"
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": "2036-12-22T00:00:00.000+00:00",
            "env_source": "base",
        },
        bus_dir=bus_dir,
    )
    assert cli._cmd_doctor(as_json=False) == 0
    future_out = capsys.readouterr().out
    assert "Nones ago" not in future_out
    assert "heartbeat timestamp invalid or missing" in future_out


def test_cli_doctor_symlinked_logs_dir_returns_clean_json_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """M4: doctor must report symlinked logs/ cleanly as JSON/text error with exit code 1 (no traceback)."""
    bus_dir = tmp_path / "bus"
    bus_dir.mkdir()
    outside_logs = tmp_path / "outside_logs"
    outside_logs.mkdir()
    (bus_dir / "logs").symlink_to(outside_logs)
    plist_path = tmp_path / "LaunchAgents" / "com.local.agy-bus.worker.plist"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setenv("AGY_PLIST_PATH", str(plist_path))

    assert cli._cmd_doctor(as_json=True) == 1
    captured = capsys.readouterr()
    assert captured.err == ""
    payload = json.loads(captured.out)
    assert payload["ok"] is False
    assert payload["db_ok"] is False
    assert "symlink" in payload["db_error"].lower()
    assert payload["legacy_tasks"] == {"total": 0, "pending": 0}
    assert payload["quarantined_workspaces"] == []
    assert any("symlink" in h.lower() for h in payload["hints"])

    assert cli._cmd_doctor(as_json=False) == 1
    text_captured = capsys.readouterr()
    assert text_captured.err == ""
    assert "Traceback" not in text_captured.out
    assert "ERROR" in text_captured.out
    assert "symlink" in text_captured.out.lower()


def test_cli_doctor_corrupt_db_and_unreadable_dir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """M4: doctor returns valid JSON (ok=False, rc=1, no traceback) for corrupt DB, dir DB, and unreadable bus_dir."""
    plist_path = tmp_path / "LaunchAgents" / "com.local.agy-bus.worker.plist"
    monkeypatch.setenv("AGY_PLIST_PATH", str(plist_path))

    # 1. Corrupt plain-text bus.db -> sqlite3.DatabaseError handled cleanly.
    corrupt_bus = tmp_path / "corrupt_bus"
    corrupt_bus.mkdir()
    (corrupt_bus / "bus.db").write_bytes(b"not a valid sqlite database\x00\xff\n")
    monkeypatch.setenv("AGY_BUS_DIR", str(corrupt_bus))
    assert cli._cmd_doctor(as_json=True) == 1
    cap1 = capsys.readouterr()
    assert cap1.err == ""
    payload1 = json.loads(cap1.out)
    assert payload1["ok"] is False
    assert payload1["db_ok"] is False
    assert payload1["db_error"]
    assert cli._cmd_doctor(as_json=False) == 1
    txt1 = capsys.readouterr()
    assert txt1.err == ""
    assert "Traceback" not in txt1.out
    assert "ERROR" in txt1.out

    # 2. bus.db replaced by a directory -> sqlite3.OperationalError handled cleanly.
    dir_db_bus = tmp_path / "dir_db_bus"
    (dir_db_bus / "bus.db").mkdir(parents=True)
    monkeypatch.setenv("AGY_BUS_DIR", str(dir_db_bus))
    assert cli._cmd_doctor(as_json=True) == 1
    cap2 = capsys.readouterr()
    assert cap2.err == ""
    payload2 = json.loads(cap2.out)
    assert payload2["ok"] is False
    assert payload2["db_ok"] is False
    assert payload2["db_error"]

    # 3. Unreadable 0000 parent directory (skip only when running as root).
    if os.geteuid() != 0:
        locked_parent = tmp_path / "locked_parent"
        locked_parent.mkdir()
        locked_bus = locked_parent / "bus"
        monkeypatch.setenv("AGY_BUS_DIR", str(locked_bus))
        os.chmod(locked_parent, 0o000)
        try:
            assert cli._cmd_doctor(as_json=True) == 1
            cap3 = capsys.readouterr()
            assert cap3.err == ""
            payload3 = json.loads(cap3.out)
            assert payload3["ok"] is False
            assert payload3["db_ok"] is False
            assert payload3["db_error"]
        finally:
            os.chmod(locked_parent, 0o700)


def test_cli_doctor_symlink_loops_unicode_schema_error_and_blob_quarantine(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Round-3 M4: handle AGY_BUS_DIR symlink loops, corrupt schema UnicodeDecodeError, and BLOB quarantine rows."""
    plist_path = tmp_path / "LaunchAgents" / "com.local.agy-bus.worker.plist"
    monkeypatch.setenv("AGY_PLIST_PATH", str(plist_path))

    # 1. Symlink loops: self-loop, mutual a<->b loop, and child under loop.
    loop_self = tmp_path / "loop_self"
    loop_self.symlink_to(loop_self)
    loop_a = tmp_path / "loop_a"
    loop_b = tmp_path / "loop_b"
    loop_a.symlink_to(loop_b)
    loop_b.symlink_to(loop_a)
    for bad_dir in (loop_self, loop_a, loop_a / "sub"):
        monkeypatch.setenv("AGY_BUS_DIR", str(bad_dir))
        assert cli._cmd_doctor(as_json=True) == 1
        jcap = capsys.readouterr()
        assert jcap.err == ""
        jpayload = json.loads(jcap.out)
        assert jpayload["ok"] is False
        assert jpayload["db_ok"] is False
        assert jpayload["db_error"]

        assert cli._cmd_doctor(as_json=False) == 1
        tcap = capsys.readouterr()
        assert tcap.err == ""
        assert "Traceback" not in tcap.out
        assert "ERROR" in tcap.out

    # 2. Corrupt sqlite_master causing UnicodeDecodeError (ValueError subclass) on schema read.
    uni_bus = tmp_path / "unicode_corrupt_bus"
    db_file = db.init_db(uni_bus)
    with sqlite3.connect(str(db_file)) as conn:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
    raw = bytearray(db_file.read_bytes())
    target_tok = b"CREATE TABLE"
    idx = raw.find(target_tok)
    assert idx != -1
    raw[idx : idx + len(target_tok)] = b"CREATx TABLE"
    name_idx = raw.find(b"workspace_quarantine")
    assert name_idx != -1
    raw[name_idx] = 0xFF
    db_file.write_bytes(bytes(raw))
    monkeypatch.setenv("AGY_BUS_DIR", str(uni_bus))
    assert cli._cmd_doctor(as_json=True) == 1
    ucap = capsys.readouterr()
    assert ucap.err == ""
    upayload = json.loads(ucap.out)
    assert upayload["ok"] is False
    assert upayload["db_ok"] is False
    assert upayload["db_error"]
    assert cli._cmd_doctor(as_json=False) == 1
    utxt = capsys.readouterr()
    assert utxt.err == ""
    assert "Traceback" not in utxt.out
    assert "ERROR" in utxt.out

    # Also explicitly verify UnicodeDecodeError thrown during DB inspection is caught cleanly.
    uni_exc_bus = tmp_path / "unicode_exc_bus"
    db.init_db(uni_exc_bus)
    monkeypatch.setenv("AGY_BUS_DIR", str(uni_exc_bus))
    with monkeypatch.context() as mp:
        mp.setattr(
            db,
            "count_legacy_tasks",
            lambda *_a, **_kw: (_ for _ in ()).throw(UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte")),
        )
        assert cli._cmd_doctor(as_json=True) == 1
        ecap = capsys.readouterr()
        assert ecap.err == ""
        epayload = json.loads(ecap.out)
        assert epayload["ok"] is False
        assert epayload["db_ok"] is False
        assert "utf-8" in epayload["db_error"]
        assert cli._cmd_doctor(as_json=False) == 1
        etxt = capsys.readouterr()
        assert etxt.err == ""
        assert "Traceback" not in etxt.out

    # 3. BLOB (bytes) fields inside workspace_quarantine serialize cleanly via default=str.
    blob_bus = tmp_path / "blob_bus"
    blob_db = db.init_db(blob_bus)
    with sqlite3.connect(str(blob_db)) as conn:
        conn.execute(
            """
            INSERT INTO workspace_quarantine (workspace_key, task_id, pgid, quarantined_at, reason)
            VALUES (?, ?, ?, ?, ?);
            """,
            (b"\x01\x02blob_ws", b"task_blob", 42, db.utc_now_iso(), b"reason_bytes"),
        )
        conn.commit()
    monkeypatch.setenv("AGY_BUS_DIR", str(blob_bus))
    assert cli._cmd_doctor(as_json=True) == 0
    bcap = capsys.readouterr()
    assert bcap.err == ""
    bpayload = json.loads(bcap.out)
    assert bpayload["ok"] is True
    assert len(bpayload["quarantined_workspaces"]) == 1
    assert "blob_ws" in bpayload["quarantined_workspaces"][0]["workspace_key"]


def test_list_tasks_workspace_filter_and_cli_status_workspace(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """C6: list_tasks(workspace=...) and `agy-bus status --workspace` filter exact workspace_key without breaking cwd."""
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "ws-repo"
    sub = repo / "packages" / "app"
    wt2 = tmp_path / "ws-wt2"
    sub.mkdir(parents=True)
    wt2.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    real_repo = db.canonicalize_cwd(str(repo))
    real_sub = db.canonicalize_cwd(str(sub))
    real_wt2 = db.canonicalize_cwd(str(wt2))

    # 1. Resolved tasks in repo (root done, subdir failed) and wt2 (done)
    t_root, _ = db.enqueue_command("echo root", str(repo), workspace_key=real_repo, bus_dir=bus_dir)
    t_sub, _ = db.enqueue_command("echo sub", str(sub), workspace_key=real_repo, bus_dir=bus_dir)
    t_wt2, _ = db.enqueue_command("echo wt2", str(wt2), workspace_key=real_wt2, bus_dir=bus_dir)

    for tid, final_status, ec in (
        (t_root["task_id"], "done", 0),
        (t_sub["task_id"], "failed", 1),
        (t_wt2["task_id"], "done", 0),
    ):
        claimed = db.claim_next_task(bus_dir=bus_dir)
        assert claimed is not None and claimed["id"] == tid
        assert db.complete_task(tid, final_status, ec, tid, bus_dir=bus_dir) == "committed"

    # 2. Unresolved pending task (workspace_key=NULL) and historical v0.3 row (workspace_key=NULL)
    t_unresolved, _ = db.enqueue_command("echo pending", str(repo), bus_dir=bus_dir)
    conn = db.connect_db(bus_dir)
    try:
        conn.execute(
            """
            INSERT INTO tasks (id, kind, prompt, cwd, mode, use_sandbox, status, exit_code, summary,
                               log_path, workspace_key, created_at, updated_at)
            VALUES ('task_1700000001_000000aa', 'agy', 'legacy', ?, 'accept-edits', 1, 'done', 0, 'ok',
                    '/tmp/legacy.log', NULL, '2026-01-01T00:00:00.000+00:00', '2026-01-01T00:00:01.000+00:00');
            """,
            (real_repo,),
        )
    finally:
        conn.close()

    # workspace filter aggregates across subdirs, excludes wt2, unresolved pending, and legacy NULL workspace_key
    ws_items = _parse_tool_list(asyncio.run(mcp_server.list_tasks(limit=20, workspace=str(repo))))
    assert {item["task_id"] for item in ws_items} == {t_root["task_id"], t_sub["task_id"]}

    # cwd filter remains exact match and still includes unresolved & legacy tasks at that exact cwd
    cwd_items = _parse_tool_list(asyncio.run(mcp_server.list_tasks(limit=20, cwd=str(repo))))
    assert {item["task_id"] for item in cwd_items} == {
        t_root["task_id"],
        t_unresolved["task_id"],
        "task_1700000001_000000aa",
    }

    # Combination AND semantics: workspace + cwd + status
    combo_sub = _parse_tool_list(
        asyncio.run(mcp_server.list_tasks(limit=20, workspace=str(repo), cwd=str(sub), status="failed"))
    )
    assert [item["task_id"] for item in combo_sub] == [t_sub["task_id"]]

    combo_empty = _parse_tool_list(
        asyncio.run(mcp_server.list_tasks(limit=20, workspace=str(repo), cwd=str(sub), status="done"))
    )
    assert combo_empty == []

    # Invalid control chars / lone UTF-16 surrogates in cwd or workspace -> isError=True invalid_parameters
    for bad_val in (f"{repo}\n", f"{repo}\x00", f"{repo}/\ud800"):
        bad_ws = asyncio.run(mcp_server.list_tasks(workspace=bad_val))
        assert bad_ws.isError is True
        assert _parse_tool_json(bad_ws)["error"] == "invalid_parameters"
        bad_cwd = asyncio.run(mcp_server.list_tasks(cwd=bad_val))
        assert bad_cwd.isError is True
        assert _parse_tool_json(bad_cwd)["error"] == "invalid_parameters"

    # CLI end-to-end: `agy-bus status --workspace DIR`
    with pytest.raises(SystemExit) as exc_info:
        cli.main(["status", "--limit", "20", "--workspace", str(repo)])
    assert exc_info.value.code == 0
    cli_out = capsys.readouterr().out
    assert t_root["task_id"] in cli_out
    assert t_sub["task_id"] in cli_out
    assert t_wt2["task_id"] not in cli_out
    assert t_unresolved["task_id"] not in cli_out
    assert "task_1700000001_000000aa" not in cli_out

    # CLI end-to-end: `agy-bus status --workspace DIR --cwd SUB`
    with pytest.raises(SystemExit) as exc_info2:
        cli.main(["status", "--limit", "20", "--workspace", str(repo), "--cwd", str(sub)])
    assert exc_info2.value.code == 0
    cli_out2 = capsys.readouterr().out
    assert t_sub["task_id"] in cli_out2
    assert t_root["task_id"] not in cli_out2
    assert real_sub in cli_out2

    # L4: Invalid control chars / lone UTF-16 surrogates in CLI `--workspace` / `--cwd` exit 1 cleanly
    for bad_flag_val in (f"{repo}\n", f"{repo}\x00", f"{repo}/\ud800"):
        for flag in ("--workspace", "--cwd"):
            with pytest.raises(SystemExit) as bad_exc:
                cli.main(["status", flag, bad_flag_val])
            assert bad_exc.value.code == 1
            captured = capsys.readouterr()
            assert captured.out == ""
            assert "Error:" in captured.err
            assert "Traceback" not in captured.err


def test_cli_doctor_read_only_missing_healthy_legacy_and_unsafe(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """C7: doctor --read-only never creates files, migrates schema, or follows symlinks."""
    import hashlib

    plist_path = tmp_path / "LaunchAgents" / "com.local.agy-bus.worker.plist"
    monkeypatch.setenv("AGY_PLIST_PATH", str(plist_path))

    # 1. Missing AGY_BUS_DIR: returns 1, ok=False, ready=False, read_only=True, dir untouched.
    missing_dir = tmp_path / "never_created_bus"
    monkeypatch.setenv("AGY_BUS_DIR", str(missing_dir))
    with pytest.raises(SystemExit) as exc_missing:
        cli.main(["doctor", "--read-only", "--json"])
    assert exc_missing.value.code == 1
    cap_missing = capsys.readouterr()
    assert cap_missing.err == ""
    payload_missing = json.loads(cap_missing.out)
    assert payload_missing["ok"] is False
    assert payload_missing["ready"] is False
    assert payload_missing["read_only"] is True
    assert payload_missing["db_ok"] is False
    assert payload_missing["db_error"] == "SQLite DB does not exist (read-only mode did not create it)"
    assert payload_missing["issues"]
    assert not missing_dir.exists()

    with pytest.raises(SystemExit) as exc_missing_txt:
        cli.main(["doctor", "--read-only"])
    assert exc_missing_txt.value.code == 1
    txt_missing = capsys.readouterr().out
    assert "[read-only]" in txt_missing
    assert "NOT READY" in txt_missing
    assert "Issues" in txt_missing
    assert "Traceback" not in txt_missing
    assert not missing_dir.exists()

    # 2. Healthy WAL DB with URL-special characters in path; live writer commit is visible (no immutable=1).
    healthy_dir = tmp_path / "bus dir #1 %20?q=1"
    healthy_db = db.init_db(healthy_dir)
    writer_conn = db.connect_db(healthy_dir)
    try:
        db.write_host_state(
            {
                "worker_pid": os.getpid(),
                "worker_version": __version__,
                "heartbeat_at": db.utc_now_iso(),
                "env_source": "base",
            },
            bus_dir=healthy_dir,
        )
        # Keep writer open and commit a legacy pending row in WAL without checkpointing.
        writer_conn.execute("BEGIN IMMEDIATE;")
        writer_conn.execute(
            """
            INSERT INTO tasks (id, kind, prompt, cwd, mode, use_sandbox, status, log_path, created_at, updated_at)
            VALUES ('task_1700000099_aabbccdd', 'agy', 'old', ?, 'shell', 0, 'pending', '/tmp/x.log',
                    '2026-01-01T00:00:00.000+00:00', '2026-01-01T00:00:00.000+00:00');
            """,
            (str(tmp_path),),
        )
        writer_conn.execute("COMMIT;")
        before_stat = healthy_db.stat()
        monkeypatch.setenv("AGY_BUS_DIR", str(healthy_dir))
        assert cli._cmd_doctor(as_json=True, read_only=True) == 0
        healthy_payload = json.loads(capsys.readouterr().out)
        after_stat = healthy_db.stat()
        assert after_stat.st_mtime_ns == before_stat.st_mtime_ns
        assert after_stat.st_size == before_stat.st_size
        assert healthy_payload["ok"] is True
        assert healthy_payload["read_only"] is True
        assert healthy_payload["db_ok"] is True
        assert healthy_payload["legacy_tasks"] == {"total": 1, "pending": 1}
        assert healthy_payload["ready"] is False
        assert any("legacy" in item.lower() for item in healthy_payload["issues"])
    finally:
        writer_conn.close()

    # 3. Unmigrated v0.3 DB (rollback journal, user_version=0, no workspace_quarantine/v2 cols):
    #    never migrated, bytes & mtime completely untouched, schema issue reported.
    v03_dir = tmp_path / "v03_bus"
    v03_dir.mkdir()
    v03_db = v03_dir / "bus.db"
    conn = sqlite3.connect(str(v03_db))
    conn.execute(
        """
        CREATE TABLE tasks (
            id TEXT PRIMARY KEY,
            prompt TEXT NOT NULL,
            cwd TEXT NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
    )
    conn.execute(
        "INSERT INTO tasks VALUES ('task_1_00000001', 'legacy', ?, 'pending', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');",
        (str(tmp_path),),
    )
    conn.commit()
    conn.close()
    v03_hash_before = hashlib.sha256(v03_db.read_bytes()).hexdigest()
    v03_mtime_before = v03_db.stat().st_mtime_ns

    monkeypatch.setenv("AGY_BUS_DIR", str(v03_dir))
    assert cli._cmd_doctor(as_json=True, read_only=True) == 0
    v03_payload = json.loads(capsys.readouterr().out)
    assert v03_payload["ok"] is True
    assert v03_payload["db_ok"] is True
    assert v03_payload["ready"] is False
    assert v03_payload["read_only"] is True
    assert v03_payload["legacy_tasks"] == {"total": 1, "pending": 1}
    assert any("schema" in item.lower() and "migrat" in item.lower() for item in v03_payload["issues"])
    assert not (v03_dir / "logs").exists()
    assert hashlib.sha256(v03_db.read_bytes()).hexdigest() == v03_hash_before
    assert v03_db.stat().st_mtime_ns == v03_mtime_before
    with sqlite3.connect(str(v03_db)) as check_conn:
        uv = check_conn.execute("PRAGMA user_version;").fetchone()[0]
        tables = {r[0] for r in check_conn.execute("SELECT name FROM sqlite_master WHERE type='table';").fetchall()}
    assert uv == 0
    assert "workspace_quarantine" not in tables

    # 4. Empty uninitialized DB -> clean error, no traceback.
    empty_dir = tmp_path / "empty_db_bus"
    empty_dir.mkdir()
    (empty_dir / "bus.db").write_bytes(b"")
    monkeypatch.setenv("AGY_BUS_DIR", str(empty_dir))
    assert cli._cmd_doctor(as_json=True, read_only=True) == 1
    empty_payload = json.loads(capsys.readouterr().out)
    assert empty_payload["ok"] is False
    assert empty_payload["ready"] is False
    assert "tasks" in (empty_payload["db_error"] or "")

    # 5. Symlinked bus.db and symlinked logs/ refused in read-only mode.
    sym_db_dir = tmp_path / "sym_db_bus"
    sym_db_dir.mkdir()
    (sym_db_dir / "bus.db").symlink_to(v03_db)
    monkeypatch.setenv("AGY_BUS_DIR", str(sym_db_dir))
    assert cli._cmd_doctor(as_json=True, read_only=True) == 1
    sym_db_payload = json.loads(capsys.readouterr().out)
    assert sym_db_payload["ok"] is False
    assert sym_db_payload["ready"] is False
    assert "symlink" in (sym_db_payload["db_error"] or "").lower()

    sym_logs_dir = tmp_path / "sym_logs_ro_bus"
    sym_logs_dir.mkdir()
    real_logs = tmp_path / "real_logs_target"
    real_logs.mkdir()
    (sym_logs_dir / "logs").symlink_to(real_logs)
    monkeypatch.setenv("AGY_BUS_DIR", str(sym_logs_dir))
    assert cli._cmd_doctor(as_json=True, read_only=True) == 1
    sym_logs_payload = json.loads(capsys.readouterr().out)
    assert sym_logs_payload["ok"] is False
    assert sym_logs_payload["ready"] is False
    assert "symlink" in (sym_logs_payload["db_error"] or "").lower()


def test_cli_doctor_strict_readiness_model_and_non_blocking_hints(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """C7: doctor --strict gates exit code on ready; non-blocking hints and missing plist keep ready=True."""
    import plistlib

    bus_dir = tmp_path / "bus"
    plist_path = tmp_path / "LaunchAgents" / "com.local.agy-bus.worker.plist"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setenv("AGY_PLIST_PATH", str(plist_path))
    db.init_db(bus_dir)

    # 1. DB OK, Worker not started: default returns 0 (ok=True, ready=False); --strict returns 1.
    with pytest.raises(SystemExit) as exc_default:
        cli.main(["doctor", "--json"])
    assert exc_default.value.code == 0
    p_default = json.loads(capsys.readouterr().out)
    assert p_default["ok"] is True
    assert p_default["ready"] is False
    assert p_default["read_only"] is False
    assert any("not started" in i.lower() for i in p_default["issues"])

    with pytest.raises(SystemExit) as exc_strict_off:
        cli.main(["doctor", "--strict", "--json"])
    assert exc_strict_off.value.code == 1
    p_strict_off = json.loads(capsys.readouterr().out)
    assert p_strict_off["ok"] is True
    assert p_strict_off["ready"] is False

    # 2. Alive, compatible, clean worker with missing plist + non-blocking hints -> READY (strict exit 0).
    logs_dir = db.get_logs_dir(bus_dir)
    logs_dir.mkdir(parents=True, exist_ok=True)
    legacy_log = logs_dir / "task_1_00000001.log"
    legacy_log.write_text("legacy\n", encoding="utf-8")
    os.chmod(legacy_log, 0o644)
    big_svc_log = logs_dir / "mcp_server.log"
    big_svc_log.write_bytes(b"a" * (output.SERVICE_LOG_WARN_TOTAL_BYTES + 128))
    os.chmod(big_svc_log, 0o600)

    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": db.utc_now_iso(),
            "env_source": "login_shell",
        },
        bus_dir=bus_dir,
    )
    assert not plist_path.exists()
    assert cli._cmd_doctor(as_json=True, strict=True) == 0
    p_ready = json.loads(capsys.readouterr().out)
    assert p_ready["ok"] is True
    assert p_ready["ready"] is True
    assert p_ready["issues"] == []
    assert cli._cmd_doctor(as_json=True, strict=True, read_only=True) == 0
    assert json.loads(capsys.readouterr().out)["ready"] is True
    assert p_ready["plist_exists"] is False
    assert p_ready["service_logs"]["files"]["mcp_server.log"] == output.SERVICE_LOG_WARN_TOTAL_BYTES + 128
    assert p_ready["service_logs"]["total_bytes"] == output.SERVICE_LOG_WARN_TOTAL_BYTES + 128
    assert any("0600" in h for h in p_ready["hints"])
    assert any("clean --service-logs --dry-run" in h for h in p_ready["hints"])

    db.write_host_state({
        "worker_pid": os.getpid(), "worker_version": __version__,
        "heartbeat_at": db.utc_now_iso(), "allow_host_commands": False,
    }, bus_dir=bus_dir)
    assert cli._cmd_doctor(as_json=True, strict=True) == 1
    disabled = json.loads(capsys.readouterr().out)
    assert any("host commands disabled" in issue for issue in disabled["issues"])
    db.write_host_state({
        "worker_pid": os.getpid(), "worker_version": __version__,
        "heartbeat_at": db.utc_now_iso(), "env_source": "login_shell",
    }, bus_dir=bus_dir)

    assert cli._cmd_doctor(as_json=False, strict=True) == 0
    txt_ready = capsys.readouterr().out
    assert "Readiness      : READY" in txt_ready
    assert "Service logs   :" in txt_ready
    assert "mcp_server.log=" in txt_ready

    # Also verify legacy AGY_TASK_TIMEOUT=1800 hint does not make system unready.
    plist_path.parent.mkdir(parents=True, exist_ok=True)
    plist_path.write_bytes(
        plistlib.dumps(
            {
                "Label": "com.local.agy-bus.worker",
                "EnvironmentVariables": {"AGY_TASK_TIMEOUT": "1800", "AGY_NOTIFY_MIN_SECONDS": "25"},
            }
        )
    )
    assert cli._cmd_doctor(as_json=True, strict=True) == 0
    p_hint = json.loads(capsys.readouterr().out)
    assert p_hint["ready"] is True
    assert p_hint["issues"] == []
    assert any("1800" in h for h in p_hint["hints"])

    # 3. Version mismatch -> NOT READY (strict=1, default=0).
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": "1.9.9",
            "heartbeat_at": db.utc_now_iso(),
            "env_source": "base",
        },
        bus_dir=bus_dir,
    )
    assert cli._cmd_doctor(as_json=True, strict=False) == 0
    capsys.readouterr()
    assert cli._cmd_doctor(as_json=True, strict=True) == 1
    p_ver = json.loads(capsys.readouterr().out)
    assert p_ver["ready"] is False
    assert any("mismatch" in i.lower() for i in p_ver["issues"])

    # 4. Degraded worker -> NOT READY.
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": db.utc_now_iso(),
            "env_source": "base",
            "degraded": True,
            "pending_completions": 3,
            "last_persistence_error": "disk full",
        },
        bus_dir=bus_dir,
    )
    assert cli._cmd_doctor(as_json=True, strict=True) == 1
    p_deg = json.loads(capsys.readouterr().out)
    assert p_deg["ready"] is False
    assert any("degraded" in i.lower() and "disk full" in i.lower() for i in p_deg["issues"])

    # 5. Stale heartbeat vs invalid heartbeat wording in issues.
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": "2020-01-01T00:00:00.000+00:00",
            "env_source": "base",
        },
        bus_dir=bus_dir,
    )
    assert cli._cmd_doctor(as_json=True, strict=True) == 1
    p_stale = json.loads(capsys.readouterr().out)
    assert any("last heartbeat" in i.lower() for i in p_stale["issues"])

    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": "not-a-timestamp",
            "env_source": "base",
        },
        bus_dir=bus_dir,
    )
    assert cli._cmd_doctor(as_json=True, strict=True) == 1
    p_invalid_hb = json.loads(capsys.readouterr().out)
    assert any("invalid or missing" in i.lower() for i in p_invalid_hb["issues"])

    # 6. Restore healthy worker, then verify plist_drift, quarantine, and legacy pending each block readiness.
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": db.utc_now_iso(),
            "env_source": "base",
        },
        bus_dir=bus_dir,
    )
    plist_path.write_text("<dict><key>AGY_BIN</key><string>/x</string></dict>", encoding="utf-8")
    assert cli._cmd_doctor(as_json=True, strict=True) == 1
    p_drift = json.loads(capsys.readouterr().out)
    assert p_drift["ready"] is False
    assert any("AGY_BIN" in i for i in p_drift["issues"])
    plist_path.unlink()

    with sqlite3.connect(str(db.get_db_path(bus_dir))) as conn:
        conn.execute(
            """
            INSERT INTO workspace_quarantine (workspace_key, task_id, pgid, quarantined_at, reason)
            VALUES (?, 'task_1_00000002', 99999, ?, 'orphan');
            """,
            (str(tmp_path), db.utc_now_iso()),
        )
        conn.commit()
    assert cli._cmd_doctor(as_json=True, strict=True) == 1
    p_q = json.loads(capsys.readouterr().out)
    assert p_q["ready"] is False
    assert any("quarantined" in i.lower() and "unlock" in i.lower() for i in p_q["issues"])
    db.unlock_workspace(unlock_all=True, bus_dir=bus_dir)

    with sqlite3.connect(str(db.get_db_path(bus_dir))) as conn:
        conn.execute(
            """
            INSERT INTO tasks (id, kind, prompt, cwd, mode, use_sandbox, status, log_path, created_at, updated_at)
            VALUES ('task_1_00000009', 'agy', 'old', ?, 'shell', 0, 'pending', '/tmp/x.log',
                    '2026-01-01T00:00:00.000+00:00', '2026-01-01T00:00:00.000+00:00');
            """,
            (str(tmp_path),),
        )
        conn.commit()
    assert cli._cmd_doctor(as_json=True, strict=True) == 1
    p_leg = json.loads(capsys.readouterr().out)
    assert p_leg["ready"] is False
    assert any("legacy" in i.lower() and "1" in i for i in p_leg["issues"])


def test_cli_clean_service_logs_inplace_dry_run_and_safety(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """C3: clean --service-logs truncates whitelisted logs in place preserving inode, mode 0600, and rejecting unsafe paths."""
    bus_dir = tmp_path / "bus"
    logs_dir = db.get_logs_dir(bus_dir)
    logs_dir.mkdir(parents=True)
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    # 1. Negative max_bytes fails cleanly with exit code 1.
    with pytest.raises(SystemExit) as exc_neg:
        cli.main(["clean", "--service-logs", "--service-log-max-bytes", "-1"])
    assert exc_neg.value.code == 1
    assert "--service-log-max-bytes" in capsys.readouterr().err
    with pytest.raises(ValueError):
        output.clean_service_logs(bus_dir, max_bytes=-1)

    # 2. Populate whitelisted logs (one line-aligned, one newline-free, one trailing-newline-only) + non-whitelisted file.
    mcp_log = logs_dir / "mcp_server.log"
    mcp_log.write_bytes(b"line-0001\nline-0002\nline-0003\nline-0004\nline-0005\n")
    os.chmod(mcp_log, 0o644)
    stdout_log = logs_dir / "worker.launchd.stdout.log"
    stdout_log.write_bytes(b"X" * 100)  # no newline -> keep exact last max_bytes
    os.chmod(stdout_log, 0o644)
    stderr_log = logs_dir / "worker.launchd.stderr.log"
    stderr_log.write_bytes(b"prefix-" + b"Y" * 24 + b"\n")  # newline only at very end of tail window
    os.chmod(stderr_log, 0o644)
    custom_log = logs_dir / "custom_keep.log"
    custom_log.write_bytes(b"DO_NOT_TOUCH" * 50)
    os.chmod(custom_log, 0o644)

    orig_ino_mcp = mcp_log.stat().st_ino
    orig_mtime_mcp = mcp_log.stat().st_mtime_ns
    orig_bytes_mcp = mcp_log.read_bytes()

    # 3. --dry-run is strictly read-only: no truncation, no chmod, exact would_reclaim_bytes.
    dry_res = output.clean_service_logs(bus_dir, max_bytes=25, dry_run=True)
    assert dry_res["dry_run"] is True
    assert dry_res["files_checked"] == 3
    assert dry_res["files_cleaned"] == 3
    assert dry_res["details"]["mcp_server.log"]["after_bytes"] == len(b"line-0004\nline-0005\n")
    assert dry_res["details"]["worker.launchd.stdout.log"]["after_bytes"] == 25
    assert dry_res["details"]["worker.launchd.stderr.log"]["after_bytes"] == 25
    assert dry_res["would_reclaim_bytes"] == dry_res["freed_bytes"]
    assert mcp_log.read_bytes() == orig_bytes_mcp
    assert stat.S_IMODE(mcp_log.stat().st_mode) == 0o644
    assert mcp_log.stat().st_mtime_ns == orig_mtime_mcp

    with pytest.raises(SystemExit) as exc_dry:
        cli.main(["clean", "--dry-run", "--service-logs", "--service-log-max-bytes", "25"])
    assert exc_dry.value.code == 0
    dry_out = capsys.readouterr().out
    assert "[dry-run] Would truncate 3/3 service log file(s)" in dry_out
    assert "mcp_server.log:" in dry_out

    # 4. Real truncation preserves inode even while an O_APPEND writer fd is open, tightens mode to 0600.
    with open(mcp_log, "ab") as live_fh:
        live_res = output.clean_service_logs(bus_dir, max_bytes=25, dry_run=False)
        assert live_res["dry_run"] is False
        assert live_res["freed_bytes"] == dry_res["would_reclaim_bytes"]
        assert live_res["would_reclaim_bytes"] == 0
        assert mcp_log.stat().st_ino == orig_ino_mcp
        assert mcp_log.read_bytes() == b"line-0004\nline-0005\n"
        assert stdout_log.read_bytes() == b"X" * 25
        assert stderr_log.read_bytes() == b"Y" * 24 + b"\n"
        assert stat.S_IMODE(mcp_log.stat().st_mode) == 0o600
        assert stat.S_IMODE(stdout_log.stat().st_mode) == 0o600
        assert stat.S_IMODE(stderr_log.stat().st_mode) == 0o600
        # Non-whitelisted log untouched.
        assert custom_log.read_bytes() == b"DO_NOT_TOUCH" * 50
        assert stat.S_IMODE(custom_log.stat().st_mode) == 0o644

        live_fh.write(b"line-0006\n")
        live_fh.flush()
    assert mcp_log.stat().st_ino == orig_ino_mcp
    assert mcp_log.read_bytes() == b"line-0004\nline-0005\nline-0006\n"

    # 5. Small file under max_bytes still gets tightened to 0600 without being counted as cleaned.
    os.chmod(mcp_log, 0o644)
    tighten_res = output.clean_service_logs(bus_dir, max_bytes=1024, dry_run=False)
    assert tighten_res["files_cleaned"] == 0
    assert tighten_res["freed_bytes"] == 0
    assert stat.S_IMODE(mcp_log.stat().st_mode) == 0o600

    # 6. max_bytes=0 empties files while preserving inode and 0600 mode.
    with pytest.raises(SystemExit) as exc_zero:
        cli.main(["clean", "--service-logs", "--service-log-max-bytes", "0"])
    assert exc_zero.value.code == 0
    zero_out = capsys.readouterr().out
    assert "Truncated 3/3 service log file(s)" in zero_out
    assert mcp_log.stat().st_ino == orig_ino_mcp
    assert mcp_log.read_bytes() == b""
    assert stdout_log.read_bytes() == b""
    assert stderr_log.read_bytes() == b""
    assert stat.S_IMODE(mcp_log.stat().st_mode) == 0o600

    # 7. Symlink and FIFO service logs are skipped without following or blocking; target stays untouched.
    victim = tmp_path / "victim.log"
    victim.write_bytes(b"KEEP_VICTIM_INTACT\n" * 10)
    os.chmod(victim, 0o644)
    mcp_log.unlink()
    mcp_log.symlink_to(victim)
    stdout_log.unlink()
    os.mkfifo(stdout_log)

    inspect_unsafe = output.inspect_service_logs(bus_dir)
    assert set(inspect_unsafe["skipped_unsafe"]) == {"mcp_server.log", "worker.launchd.stdout.log"}
    assert "worker.launchd.stderr.log" in inspect_unsafe["files"]

    t0 = time.monotonic()
    with pytest.raises(SystemExit) as exc_unsafe:
        cli.main(["clean", "--service-logs", "--service-log-max-bytes", "0"])
    assert time.monotonic() - t0 < 1.0
    assert exc_unsafe.value.code == 0
    unsafe_cap = capsys.readouterr()
    assert "skipped unsafe" in unsafe_cap.err.lower()
    assert "mcp_server.log" in unsafe_cap.err
    assert "worker.launchd.stdout.log" in unsafe_cap.err
    assert victim.read_bytes() == b"KEEP_VICTIM_INTACT\n" * 10
    assert stat.S_IMODE(victim.stat().st_mode) == 0o644

    # 8. Symlinked logs/ directory causes clean --service-logs to fail cleanly with exit code 1.
    sym_bus = tmp_path / "sym_logs_clean_bus"
    sym_bus.mkdir()
    outside = tmp_path / "outside_dir"
    outside.mkdir()
    (sym_bus / "logs").symlink_to(outside)
    monkeypatch.setenv("AGY_BUS_DIR", str(sym_bus))
    with pytest.raises(SystemExit) as exc_symdir:
        cli.main(["clean", "--service-logs"])
    assert exc_symdir.value.code == 1
    assert "symlink" in capsys.readouterr().err.lower()
    inspect_symdir = output.inspect_service_logs(sym_bus)
    assert inspect_symdir["logs_dir_unsafe"] is True
    assert inspect_symdir["total_bytes"] == 0


def test_service_log_cleanup_rejects_hardlinks_and_short_reads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    logs = tmp_path / "logs"
    logs.mkdir()
    victim = tmp_path / "important"
    victim.write_bytes(b"important data" * 10)
    log = logs / "mcp_server.log"
    os.link(victim, log)
    result = output.clean_service_logs(tmp_path, max_bytes=0)
    assert "mcp_server.log" in result["skipped_unsafe"]
    assert victim.read_bytes() == b"important data" * 10
    log.unlink()
    log.write_bytes(b"0123456789" * 10)
    original = log.read_bytes()
    monkeypatch.setattr(output, "_pread_all", lambda *_: b"")
    result = output.clean_service_logs(tmp_path, max_bytes=10)
    assert "changed while reading" in result["errors"]["mcp_server.log"]
    assert log.read_bytes() == original


def test_clean_dry_run_does_not_create_or_migrate_db(tmp_path: Path) -> None:
    missing = tmp_path / "missing"
    assert db.prune_tasks(dry_run=True, bus_dir=missing)["deleted_tasks"] == 0
    assert not missing.exists()
    bus = tmp_path / "old"
    bus.mkdir()
    path = bus / "bus.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE tasks (id TEXT, status TEXT, created_at TEXT, updated_at TEXT, log_path TEXT)")
    conn.execute("INSERT INTO tasks VALUES ('old', 'pending', '2000', '2000', '')")
    conn.commit()
    conn.close()
    before = path.read_bytes()
    db.prune_tasks(dry_run=True, bus_dir=bus)
    assert path.read_bytes() == before
    assert {p.name for p in bus.iterdir()} == {"bus.db"}
    conn = sqlite3.connect(path)
    assert conn.execute("SELECT status FROM tasks").fetchone() == ("pending",)
    assert conn.execute("PRAGMA user_version").fetchone() == (0,)
    conn.close()


def test_readonly_snapshot_reads_wal_without_modifying_source(tmp_path: Path) -> None:
    bus = tmp_path / "wal"
    db.init_db(bus)
    conn = sqlite3.connect(bus / "bus.db")
    conn.execute("PRAGMA wal_autocheckpoint=0")
    conn.execute("CREATE TABLE snapshot_marker (value TEXT)")
    conn.execute("INSERT INTO snapshot_marker VALUES ('committed')")
    conn.commit()
    before = {p.name: p.read_bytes() for p in bus.iterdir() if p.is_file()}
    snap = db.connect_db_readonly(bus)
    try:
        assert snap.execute("SELECT value FROM snapshot_marker").fetchone()[0] == "committed"
    finally:
        snap.close()
    after = {p.name: p.read_bytes() for p in bus.iterdir() if p.is_file()}
    assert before == after
    conn.close()


def test_service_log_tail_preserves_complete_first_line(tmp_path: Path) -> None:
    logs = tmp_path / "logs"
    logs.mkdir()
    log = logs / "mcp_server.log"
    log.write_bytes(b"line-0001\nline-0002\nline-0003\n")
    output.clean_service_logs(tmp_path, max_bytes=20)
    assert log.read_bytes() == b"line-0002\nline-0003\n"


def test_readonly_rejects_rollback_journal(tmp_path: Path) -> None:
    bus = tmp_path / "bus"
    db.init_db(bus)
    (bus / "bus.db-journal").write_bytes(b"active journal")
    with pytest.raises(sqlite3.OperationalError, match="rollback journal"):
        db.connect_db_readonly(bus)


def test_service_cleanup_reports_partial_failure_and_continues(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    bus = tmp_path / "bus"
    db.init_db(bus)
    logs = bus / "logs"
    for name in output.SERVICE_LOG_FILENAMES:
        (logs / name).write_bytes(b"x" * 100)
    monkeypatch.setenv("AGY_BUS_DIR", str(bus))
    original = output._compute_service_log_tail
    count = 0

    def interrupted(fd: int, before_bytes: int, max_bytes: int) -> bytes:
        nonlocal count
        count += 1
        if count == 2:
            raise OSError("file changed")
        return original(fd, before_bytes, max_bytes)

    monkeypatch.setattr(output, "_compute_service_log_tail", interrupted)
    assert cli._cmd_clean(14, 50, False, service_logs=True, service_log_max_bytes=10) == 1
    messages = capsys.readouterr()
    assert "Truncated 2/3" in messages.out
    assert "file changed" in messages.err
    assert "Pruned" in messages.out
    assert (logs / output.SERVICE_LOG_FILENAMES[0]).stat().st_size == 10
    assert (logs / output.SERVICE_LOG_FILENAMES[1]).stat().st_size == 100
    assert (logs / output.SERVICE_LOG_FILENAMES[2]).stat().st_size == 10


def test_readonly_snapshot_retries_when_wal_disappears(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus = tmp_path / "bus"
    db.init_db(bus)
    source = bus / "bus.db"
    writer = sqlite3.connect(source)
    writer.execute("PRAGMA wal_autocheckpoint=0")
    writer.execute("CREATE TABLE wal_race (value TEXT)")
    writer.execute("INSERT INTO wal_race VALUES ('committed')")
    writer.commit()
    assert (bus / "bus.db-wal").exists()
    original_copy = db.shutil.copyfile
    closed = False

    def copy_and_checkpoint(src: Any, dst: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal closed
        result = original_copy(src, dst, *args, **kwargs)
        if Path(src) == source and not closed:
            writer.close()
            assert not (bus / "bus.db-wal").exists()
            closed = True
        return result

    monkeypatch.setattr(db.shutil, "copyfile", copy_and_checkpoint)
    snapshot = db.connect_db_readonly(bus)
    try:
        assert snapshot.execute("SELECT value FROM wal_race").fetchone()[0] == "committed"
    finally:
        snapshot.close()
    assert closed


def test_doctor_preserves_worker_status_when_readonly_snapshot_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    bus = tmp_path / "bus"
    db.init_db(bus)
    db.write_host_state({
        "worker_pid": os.getpid(), "worker_version": __version__,
        "heartbeat_at": db.utc_now_iso(), "allow_host_commands": True,
    }, bus_dir=bus)
    monkeypatch.setenv("AGY_BUS_DIR", str(bus))

    def fail_snapshot(*args: Any, **kwargs: Any) -> dict[str, Any]:
        raise OSError("SQLite files changed while taking a read-only snapshot; retry")

    monkeypatch.setattr(db, "inspect_db_readonly", fail_snapshot)
    assert cli._cmd_doctor(as_json=True, strict=True, read_only=True) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["worker_alive"] is True
    assert not any("not started" in issue for issue in result["issues"])
    assert any("retry" in issue for issue in result["issues"])
