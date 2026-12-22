"""Tests for agy_bus.output: BoundedLogWriter, pipe safety, evidence windows, and read_output."""

from __future__ import annotations

import os
import sys
import threading
import time
from pathlib import Path

import pytest

from agy_bus import db, output
from agy_bus.worker import HostCommandWorker, WorkerConfig


def _prepare_bus(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    bus_dir = tmp_path / "bus"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)
    return bus_dir


def test_short_output_verbatim_and_unterminated_line(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    task, _ = db.enqueue_command("printf 'hello 中文'", str(tmp_path), workspace_key=str(tmp_path), bus_dir=bus_dir)
    tid = task["task_id"]
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == tid
    writer = output.BoundedLogWriter(tid, db.derive_log_path(tid, bus_dir), str(tmp_path), str(tmp_path), "printf")
    # Split multi-byte UTF-8 character across chunk boundaries
    payload = "hello 中文 world".encode("utf-8")
    writer.write_bytes(payload[:8])
    writer.write_bytes(payload[8:])
    writer.finalize("done", 0)
    summary, truncated, evidence = writer.build_summary("done", 0)
    assert summary == "hello 中文 world"
    assert truncated is False
    assert evidence is None
    assert writer.output_lines == 1
    assert (
        db.complete_task(tid, "done", 0, summary, writer.output_lines, writer.log_bytes, truncated, evidence, bus_dir)
        == "committed"
    )

    res = output.read_output(tid, start_line=0)
    assert res["view_mode"] == "range"
    assert res["start_line"] == 1
    assert res["content"] == "1:0 hello 中文 world"
    assert res["has_more"] is False


def test_long_done_summary_budget_and_next_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    task, _ = db.enqueue_command("emit-many", str(tmp_path), bus_dir=bus_dir)
    tid = task["task_id"]
    writer = output.BoundedLogWriter(tid, db.derive_log_path(tid, bus_dir), str(tmp_path), str(tmp_path), "emit-many")
    for idx in range(1, 301):
        writer.write_bytes((f"line-{idx:03d}: " + ("x" * 20) + "\n").encode("utf-8"))
    writer.finalize("done", 0)
    summary, truncated, evidence = writer.build_summary("done", 0)
    assert truncated is True
    assert len(summary) <= output.SUCCESS_SUMMARY_CHARS
    assert "line-001:" in summary
    assert "line-300:" in summary
    assert evidence is not None
    nr = evidence["next_read"]
    assert nr["task_id"] == tid
    assert nr["end_line"] == 300
    assert len(writer._full_chunks) == 0


def test_long_failed_evidence_window_aligns_with_read_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    task, _ = db.enqueue_command("pytest", str(tmp_path), workspace_key=str(tmp_path), bus_dir=bus_dir)
    tid = task["task_id"]
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == tid
    writer = output.BoundedLogWriter(tid, db.derive_log_path(tid, bus_dir), str(tmp_path), str(tmp_path), "pytest")

    for idx in range(1, 501):
        if idx == 150:
            line = "\x1b[31mAssertionError: expected 42 got 99\x1b[0m\n"
        elif idx == 350:
            line = "TypeError: cannot add str and int\n"
        else:
            line = f"verbose log line {idx} " + ("." * 15) + "\n"
        writer.write_bytes(line.encode("utf-8"))
    writer.finalize("failed", 1)

    summary, truncated, evidence = writer.build_summary("failed", 1, reason="Command exited with code 1.")
    assert truncated is True
    assert len(summary) <= output.FAILURE_SUMMARY_CHARS
    assert "Command exited with code 1." in summary
    assert "AssertionError: expected 42 got 99" in summary
    assert "TypeError: cannot add str and int" in summary
    assert evidence is not None
    assert evidence["windows"]
    first_win = evidence["windows"][0]
    assert first_win["anchor_line"] == 150

    assert (
        db.complete_task(tid, "failed", 1, summary, writer.output_lines, writer.log_bytes, truncated, evidence, bus_dir)
        == "committed"
    )

    # Smart default start_line=0 jumps to evidence window
    smart = output.read_output(tid, start_line=0)
    assert smart["view_mode"] == "evidence_window"
    assert smart["start_line"] == evidence["next_read"]["start_line"]
    assert f"{first_win['anchor_line']}:0 " in smart["content"]
    assert "AssertionError: expected 42 got 99" in smart["content"]

    # Explicit start_line=1 overrides smart default
    explicit = output.read_output(tid, start_line=1, end_line=3)
    assert explicit["view_mode"] == "range"
    assert explicit["start_line"] == 1
    assert "1:0 verbose log line 1 " in explicit["content"]
    assert "AssertionError" not in explicit["content"]


def test_bounded_log_writer_cap_drains_pipe_without_deadlock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.1,
        max_log_bytes=4096,
        skip_shell_probe=True,
        notify=False,
    )
    w = HostCommandWorker(cfg)
    t = threading.Thread(target=w.run_forever, daemon=True)
    t.start()
    try:
        # Produce > 512 KiB (far bigger than pipe buffer and 4 KiB cap)
        cmd = f"{sys.executable} -c \"import sys; [sys.stdout.write('L%05d ' % i + 'A'*120 + '\\n') for i in range(4500)]\""
        task, _ = db.enqueue_command(cmd, str(tmp_path), bus_dir=bus_dir)
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            row = db.get_task(task["task_id"], bus_dir=bus_dir)
            if row and row["status"] in db.TERMINAL_STATUSES:
                break
            time.sleep(0.05)
        assert row["status"] == "done"
        assert row["log_bytes"] <= 4096
        assert row["output_lines"] == 4500
        assert row["truncated"] is True
        assert row["evidence"]["next_read"]["end_line"] <= row["output_lines"]
        # Read back works cleanly even on capped log
        back = output.read_output(task["task_id"], start_line=0)
        assert "error" not in back
        assert back["content"].startswith("1:0 L00000 ")
    finally:
        w.stop()
        t.join(timeout=5)


def test_huge_single_line_malformed_utf8_and_stderr_interleave(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    task, _ = db.enqueue_command("big-line", str(tmp_path), bus_dir=bus_dir)
    tid = task["task_id"]
    writer = output.BoundedLogWriter(tid, db.derive_log_path(tid, bus_dir), str(tmp_path), str(tmp_path), "big-line")
    writer.write_bytes(b"\xff\xfe" + b"Z" * (output.MAX_LINE_PARSE_BYTES * 2) + b"\n")
    writer.write_bytes(b"ok-after-big\n")
    writer.finalize("done", 0)
    assert writer.output_lines == 2
    assert len(writer._head_lines) == 2
    assert len(writer._head_lines[0][1]) <= output.LINE_CHAR_CAP

    # Real stderr + stdout ordering via Worker (and no forced pipefail)
    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.1, skip_shell_probe=True, notify=False)
    w = HostCommandWorker(cfg)
    t = threading.Thread(target=w.run_forever, daemon=True)
    t.start()
    try:
        pipe_task, _ = db.enqueue_command("false | head -n 1 && echo PIPE_OK", str(tmp_path), bus_dir=bus_dir)
        err_task, _ = db.enqueue_command(
            "echo OUT1; echo ERR1 >&2; echo OUT2",
            str(tmp_path),
            bus_dir=bus_dir,
        )
        for tid_wait in (pipe_task["task_id"], err_task["task_id"]):
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                row = db.get_task(tid_wait, bus_dir=bus_dir)
                if row and row["status"] in db.TERMINAL_STATUSES:
                    break
                time.sleep(0.05)
            assert row["status"] == "done"
        err_row = db.get_task(err_task["task_id"], bus_dir=bus_dir)
        assert "OUT1" in err_row["summary"]
        assert "ERR1" in err_row["summary"]
        assert "OUT2" in err_row["summary"]
        assert err_row["summary"].index("OUT1") < err_row["summary"].index("ERR1") < err_row["summary"].index("OUT2")
        pipe_row = db.get_task(pipe_task["task_id"], bus_dir=bus_dir)
        assert "PIPE_OK" in pipe_row["summary"]
    finally:
        w.stop()
        t.join(timeout=5)


def test_legacy_v03_footer_and_symlink_rejection(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    tid = "task_1700000099_cafebabe"
    log_path = db.derive_log_path(tid, bus_dir)
    log_path.write_text(
        f"=== agy-bus task: {tid} ===\n"
        "started_at: 2026-01-01T00:00:00.000+00:00\n"
        "cwd: /tmp\n"
        "mode: accept-edits\n"
        "command: legacy\n"
        "\n"
        "--- STREAM OUTPUT ---\n"
        "legacy line 1\n"
        "legacy line 2\n"
        "\n"
        "--- RESULT ---\n"
        "finished_at: 2026-01-01T00:00:02.000+00:00\n"
        "status: done\n"
        "exit_code: 0\n"
        "token_usage: {\"total_tokens\": 10}\n"
        "denied_actions: foo\n"
        "\n"
        "--- GIT DIFF STAT ---\n"
        " a.py | 1 +\n",
        encoding="utf-8",
    )
    conn = db.connect_db(bus_dir)
    try:
        conn.execute(
            """
            INSERT INTO tasks (id, kind, prompt, cwd, mode, use_sandbox, status, exit_code, summary, log_path, created_at, updated_at)
            VALUES (?, 'agy', 'old', '/tmp', 'accept-edits', 1, 'done', 0, 'ok', ?, '2026-01-01T00:00:00.000+00:00', '2026-01-01T00:00:02.000+00:00');
            """,
            (tid, str(log_path)),
        )
    finally:
        conn.close()

    res = output.read_output(tid, start_line=1)
    assert res["content"] == "1:0 legacy line 1\n2:0 legacy line 2\n"
    assert "token_usage" not in res["content"]

    # Symlink log is rejected by O_NOFOLLOW
    sym_tid = "task_1700000100_deadbeef"
    target = tmp_path / "secret.log"
    target.write_text("secret", encoding="utf-8")
    db.derive_log_path(sym_tid, bus_dir).symlink_to(target)
    conn = db.connect_db(bus_dir)
    try:
        conn.execute(
            """
            INSERT INTO tasks (id, kind, prompt, cwd, mode, use_sandbox, status, exit_code, summary, log_path, created_at, updated_at)
            VALUES (?, 'shell', 's', '/tmp', 'shell', 0, 'done', 0, 'ok', ?, '2026-01-01T00:00:00.000+00:00', '2026-01-01T00:00:02.000+00:00');
            """,
            (sym_tid, str(db.derive_log_path(sym_tid, bus_dir))),
        )
    finally:
        conn.close()
    assert output.read_output(sym_tid, start_line=1) == {"error": "log_unavailable"}


def test_log_failed_warning_and_no_next_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _prepare_bus(tmp_path, monkeypatch)
    # Use a directory path as log_path so os.open fails cleanly
    bad_path = tmp_path / "is_a_dir"
    bad_path.mkdir()
    writer = output.BoundedLogWriter("task_1700000200_11223344", bad_path, str(tmp_path), str(tmp_path), "cmd")
    assert writer.log_failed is True
    writer.write_bytes(b"line\n" * 1000)
    writer.finalize("failed", 1)
    summary, truncated, evidence = writer.build_summary("failed", 1, reason="Command exited with code 1.")
    assert summary.startswith("Log unavailable or incomplete.")
    assert truncated is True
    assert evidence is None
    assert "read_task_output" not in summary


def test_header_escape_fifo_and_symlinked_logs_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    # P2-5: header escapes newlines/control chars and caps command preview so _bounds stays valid
    tid = "task_1700000300_aabbccdd"
    log_path = db.derive_log_path(tid, bus_dir)
    writer = output.BoundedLogWriter(
        tid,
        log_path,
        f"{tmp_path}\nFAKE_HEADER: 1",
        str(tmp_path),
        "echo hi\n" + ("A" * 6000),
    )
    writer.write_bytes(b"real output\n")
    writer.finalize("done", 0)
    header_lines = log_path.read_text(encoding="utf-8").splitlines()
    assert header_lines[6] == "--- STREAM OUTPUT ---"
    assert len(header_lines[4]) <= output.HEADER_COMMAND_PREVIEW_CHARS + 16

    # P2-13: pre-planted FIFO does not block
    fifo_tid = "task_1700000301_aabbccdd"
    fifo_path = db.derive_log_path(fifo_tid, bus_dir)
    os.mkfifo(fifo_path)
    fifo_writer = output.BoundedLogWriter(fifo_tid, fifo_path, str(tmp_path), str(tmp_path), "echo x")
    assert fifo_writer.log_failed is True

    # P2-13: symlinked logs/ dir refused
    alt_bus = tmp_path / "alt_bus"
    alt_bus.mkdir()
    real_target = tmp_path / "real_target"
    real_target.mkdir()
    (alt_bus / "logs").symlink_to(real_target)
    sym_writer = output.BoundedLogWriter(
        "task_1700000302_aabbccdd",
        alt_bus / "logs" / "task_1700000302_aabbccdd.log",
        str(tmp_path),
        str(tmp_path),
        "echo x",
    )
    assert sym_writer.log_failed is True


def test_live_partial_read_and_summary_sanitization_and_cap_windows(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    # P2-11: live task with bytes but zero newlines returns partial=True
    live_task, _ = db.enqueue_command("echo -n partial", str(tmp_path), bus_dir=bus_dir)
    live_id = live_task["task_id"]
    lw = output.BoundedLogWriter(live_id, db.derive_log_path(live_id, bus_dir), str(tmp_path), str(tmp_path), "p")
    lw.write_bytes(b"progress: 50%")
    live_read = output.read_output(live_id, start_line=0)
    assert live_read["partial"] is True
    assert live_read["content"] == "1:0 progress: 50%"
    assert live_read["has_more"] is False
    lw.finalize("done", 0)

    # P2-12: verbatim strips ANSI/control chars (keeps \n, \t) while raw log keeps bytes
    v_task, _ = db.enqueue_command("ansi", str(tmp_path), bus_dir=bus_dir)
    v_id = v_task["task_id"]
    vw = output.BoundedLogWriter(v_id, db.derive_log_path(v_id, bus_dir), str(tmp_path), str(tmp_path), "ansi")
    vw.write_bytes(b"\x1b[32mgreen\x1b[0m\x07\tok\n")
    vw.finalize("done", 0)
    v_sum, v_trunc, _ = vw.build_summary("done", 0)
    assert v_trunc is False
    assert v_sum == "green\tok\n"
    assert b"\x1b[32m" in db.derive_log_path(v_id, bus_dir).read_bytes()

    # P2-12: eslint/tsc indented line:col error anchors cleanly
    # P2-10: capped log filters windows past readable_lines and mentions cap
    c_task, _ = db.enqueue_command("eslint", str(tmp_path), bus_dir=bus_dir)
    c_id = c_task["task_id"]
    cw = output.BoundedLogWriter(
        c_id,
        db.derive_log_path(c_id, bus_dir),
        str(tmp_path),
        str(tmp_path),
        "eslint",
        max_log_bytes=600,
    )
    for idx in range(1, 201):
        if idx == 150:
            cw.write_bytes(b"  12:4  error  no-unused-vars\n")
        else:
            cw.write_bytes(f"info line {idx:03d} ok\n".encode("utf-8"))
    cw.finalize("failed", 1)
    c_sum, c_trunc, c_ev = cw.build_summary("failed", 1, reason="Command exited with code 1.")
    assert cw.log_capped is True
    assert c_trunc is True
    assert "log capped" in c_sum.lower()
    assert "12:4  error  no-unused-vars" in c_sum
    assert c_ev is not None
    assert "windows" not in c_ev  # anchor at line 150 was past persisted readable lines
    assert c_ev["next_read"]["end_line"] == cw.persisted_lines()
