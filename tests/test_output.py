"""Tests for agy_bus.output: BoundedLogWriter, pipe safety, evidence windows, and read_output."""

from __future__ import annotations

import itertools
import json
import os
import re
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


_SEG_RE = re.compile(r"^(\d+):(\d+) (.*)$", re.DOTALL)
_WS_SEQ = itertools.count(1)


def _create_claimed_writer(
    tmp_path: Path,
    bus_dir: Path,
    command: str = "emit",
    max_log_bytes: int = 16 * 1024 * 1024,
) -> tuple[str, output.BoundedLogWriter]:
    ws_key = f"{tmp_path}-ws-{next(_WS_SEQ)}"
    task, _ = db.enqueue_command(command, str(tmp_path), workspace_key=ws_key, bus_dir=bus_dir)
    tid = task["task_id"]
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == tid
    writer = output.BoundedLogWriter(
        tid,
        db.derive_log_path(tid, bus_dir),
        str(tmp_path),
        str(tmp_path),
        command,
        max_log_bytes=max_log_bytes,
    )
    return tid, writer


def _reconstruct_pages(pages: list[dict[str, object]], max_chars: int) -> tuple[str, dict[int, str]]:
    lines: dict[int, str] = {}
    for page in pages:
        content = page["content"]
        assert isinstance(content, str)
        assert len(content) <= max_chars
        if not content:
            continue
        for seg in content.splitlines(keepends=True):
            m = _SEG_RE.match(seg)
            assert m is not None, f"Bad segment prefix: {seg[:40]!r}"
            lineno = int(m.group(1))
            col = int(m.group(2))
            body = m.group(3)
            prev = lines.get(lineno, "")
            assert col == len(prev), f"Offset mismatch on line {lineno}: got col={col}, expected {len(prev)}"
            lines[lineno] = prev + body
    ordered = "".join(lines[k] for k in sorted(lines))
    return ordered, lines


def _drain_pages(
    tid: str,
    *,
    start_line: int = 0,
    end_line: int = 0,
    search: str = "",
    context_lines: int = 3,
    max_chars: int = 4000,
    max_pages: int = 2000,
) -> list[dict[str, object]]:
    pages: list[dict[str, object]] = []
    cursor = ""
    for _ in range(max_pages):
        res = output.read_output(
            tid,
            start_line=start_line,
            end_line=end_line,
            search=search,
            context_lines=context_lines,
            max_chars=max_chars,
            cursor=cursor,
        )
        assert "error" not in res, f"Unexpected error: {res}"
        assert len(res["content"]) <= max_chars
        pages.append(res)
        if not res["has_more"]:
            assert "next_cursor" not in res
            return pages
        assert res.get("next_cursor")
        cursor = res["next_cursor"]
    raise AssertionError(f"Exceeded {max_pages} pages (possible infinite loop)")


def test_partial_single_line_start_line_gt_1(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    tid, lw = _create_claimed_writer(tmp_path, bus_dir, command="echo -n progress")
    lw.write_bytes(b"progress: 50%")

    for search in ("", "prog", "missing"):
        res = output.read_output(tid, start_line=2, search=search)
        assert res["task_id"] == tid
        assert res["live"] is True
        assert res["partial"] is True
        assert res["start_line"] == 2
        assert res["content"] == ""
        assert res["has_more"] is False
        assert "next_cursor" not in res
        assert res["view_mode"] == ("search" if search else "range")

    first = output.read_output(tid, start_line=1)
    assert first["partial"] is True
    assert first["start_line"] == 1
    assert first["content"] == "1:0 progress: 50%"
    assert first["has_more"] is False
    lw.finalize("done", 0)


def test_partial_over_64k_search_and_full_pagination(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    tid, lw = _create_claimed_writer(tmp_path, bus_dir, command="long-partial")
    prefix = "A" * 80000
    needle = "NEEDLE_AT_80K"
    suffix = "B" * (100 * 1024 - len(prefix) - len(needle))
    payload = prefix + needle + suffix
    assert len(payload) == 100 * 1024
    assert "\n" not in payload
    lw.write_bytes(payload.encode("utf-8"))

    # Search term past 64 KiB in an unterminated live log
    hit_pages = _drain_pages(tid, start_line=0, search=needle, max_chars=4000)
    assert all(p.get("partial") is True for p in hit_pages)
    assert needle in hit_pages[0]["content"]
    assert "omitted" in hit_pages[0]["content"]
    assert hit_pages[-1]["has_more"] is False

    # Full pagination without search reconstructs exact 100 KiB payload
    pages = _drain_pages(tid, start_line=0, max_chars=4000)
    assert len(pages) > 1
    assert pages[0]["has_more"] is True
    assert "next_cursor" in pages[0]
    assert all(p.get("partial") is True for p in pages)
    reconstructed, _ = _reconstruct_pages(pages, max_chars=4000)
    assert reconstructed == payload
    lw.finalize("done", 0)


@pytest.mark.parametrize("is_partial", [False, True])
def test_search_across_64k_chunk_boundary_ascii_and_utf8(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    is_partial: bool,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)

    # ASCII token straddling the exact 65536-byte chunk boundary
    ascii_tid, ascii_w = _create_claimed_writer(tmp_path, bus_dir, command="ascii-boundary")
    ascii_needle = "CROSS_64K_BOUNDARY"
    ascii_prefix = "x" * (65536 - 6)
    ascii_data = (ascii_prefix + ascii_needle + ("y" * 2000) + ("" if is_partial else "\n")).encode("utf-8")
    ascii_w.write_bytes(ascii_data)
    if not is_partial:
        ascii_w.finalize("done", 0)
        db.complete_task(ascii_tid, "done", 0, "ok", ascii_w.output_lines, ascii_w.log_bytes, False, None, bus_dir)
    ascii_pages = _drain_pages(ascii_tid, start_line=0, search=ascii_needle, max_chars=4000)
    assert ascii_needle in ascii_pages[0]["content"]
    if is_partial:
        assert ascii_pages[0].get("partial") is True
        ascii_w.finalize("done", 0)

    # 3-byte Chinese UTF-8 char straddling the exact 65536-byte chunk boundary
    zh_tid, zh_w = _create_claimed_writer(tmp_path, bus_dir, command="utf8-boundary")
    # 21845 * 3 = 65535 bytes; next char '天' occupies bytes 65535, 65536, 65537
    zh_needle = "中中天空测试"
    zh_data = (("中" * 21845) + "天空测试" + ("甲" * 1000) + ("" if is_partial else "\n")).encode("utf-8")
    assert len(("中" * 21845).encode("utf-8")) == 65535
    zh_w.write_bytes(zh_data)
    if not is_partial:
        zh_w.finalize("done", 0)
        db.complete_task(zh_tid, "done", 0, "ok", zh_w.output_lines, zh_w.log_bytes, False, None, bus_dir)
    zh_pages = _drain_pages(zh_tid, start_line=0, search=zh_needle, max_chars=4000)
    assert zh_needle in zh_pages[0]["content"]
    assert "\ufffd" not in zh_pages[0]["content"]
    if is_partial:
        assert zh_pages[0].get("partial") is True
        zh_w.finalize("done", 0)

    # 4-byte Emoji straddling the exact 65536-byte chunk boundary
    em_tid, em_w = _create_claimed_writer(tmp_path, bus_dir, command="emoji-boundary")
    # 16383 * 4 + 2 = 65534 bytes; next emoji occupies bytes 65534..65537
    em_needle = "😀🚀🎯🔥"
    em_data = (("ab" + ("😀" * 16383)) + "🚀🎯🔥" + ("z" * 1000) + ("" if is_partial else "\n")).encode("utf-8")
    assert len(("ab" + ("😀" * 16383)).encode("utf-8")) == 65534
    em_w.write_bytes(em_data)
    if not is_partial:
        em_w.finalize("done", 0)
        db.complete_task(em_tid, "done", 0, "ok", em_w.output_lines, em_w.log_bytes, False, None, bus_dir)
    em_pages = _drain_pages(em_tid, start_line=0, search=em_needle, max_chars=4000)
    assert em_needle in em_pages[0]["content"]
    assert "\ufffd" not in em_pages[0]["content"]
    if is_partial:
        assert em_pages[0].get("partial") is True
        em_w.finalize("done", 0)


def test_cursor_survives_running_to_failed_evidence_and_partial_finalize(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)

    # Subtest A: running cursor (start_line=0 -> range 1..0) survives transition to failed + evidence.next_read
    tid, w = _create_claimed_writer(tmp_path, bus_dir, command="fail-later")
    snapshot_lines = [f"line-{i:03d}: " + ("d" * 60) + "\n" for i in range(1, 181)]
    snapshot_text = "".join(snapshot_lines)
    w.write_bytes(snapshot_text.encode("utf-8"))

    p1 = output.read_output(tid, start_line=0, max_chars=1000)
    assert "error" not in p1
    assert p1["view_mode"] == "range"
    assert p1["start_line"] == 1
    assert p1["has_more"] is True
    cur = p1["next_cursor"]

    # Task now writes extra lines, fails, writes evidence.next_read=[100, 160], and appends footer
    w.write_bytes(b"line-181: AssertionError: boom\n")
    w.finalize("failed", 1)
    evidence = {"next_read": {"task_id": tid, "start_line": 100, "end_line": 160}}
    assert db.complete_task(tid, "failed", 1, "boom", w.output_lines, w.log_bytes, True, evidence, bus_dir) == "committed"

    pages = [p1]
    while cur:
        nxt = output.read_output(tid, start_line=0, max_chars=1000, cursor=cur)
        assert "error" not in nxt, f"Unexpected cursor error after transition: {nxt}"
        assert nxt["view_mode"] == "range"
        assert nxt["start_line"] == 1
        pages.append(nxt)
        cur = nxt.get("next_cursor", "") if nxt["has_more"] else ""
    reconstructed, _ = _reconstruct_pages(pages, max_chars=1000)
    assert reconstructed == snapshot_text

    # Subtest B: failed evidence_window cursor stays locked inside [100, 160] across pages
    ev_pages: list[dict[str, object]] = []
    ev_cur = ""
    first_ev = output.read_output(tid, start_line=0, max_chars=256)
    assert first_ev["view_mode"] == "evidence_window"
    assert first_ev["start_line"] == 100
    assert first_ev["has_more"] is True
    ev_pages.append(first_ev)
    ev_cur = first_ev["next_cursor"]
    # Mutate evidence in DB to verify cursor keeps its locked window
    conn = db.connect_db(bus_dir)
    try:
        conn.execute(
            "UPDATE tasks SET evidence_json = ? WHERE id = ?",
            (json.dumps({"next_read": {"task_id": tid, "start_line": 10, "end_line": 20}}), tid),
        )
    finally:
        conn.close()
    while ev_cur:
        nxt = output.read_output(tid, start_line=0, max_chars=256, cursor=ev_cur)
        assert "error" not in nxt
        assert nxt["view_mode"] == "evidence_window"
        assert nxt["start_line"] == 100
        ev_pages.append(nxt)
        ev_cur = nxt.get("next_cursor", "") if nxt["has_more"] else ""
    ev_text, ev_lines = _reconstruct_pages(ev_pages, max_chars=256)
    assert min(ev_lines) == 100
    assert max(ev_lines) == 160
    assert ev_text == "".join(snapshot_lines[99:160])

    # Subtest C: is_partial=True cursor survives appending newline + more lines + finalize
    ptid, pw = _create_claimed_writer(tmp_path, bus_dir, command="partial-then-done")
    partial_snapshot = "P" * 5000
    pw.write_bytes(partial_snapshot.encode("utf-8"))
    pp1 = output.read_output(ptid, start_line=0, max_chars=2000)
    assert pp1["partial"] is True
    assert pp1["has_more"] is True
    pcur = pp1["next_cursor"]

    pw.write_bytes(b"_DONE\nsecond line\n")
    pw.finalize("done", 0)
    assert db.complete_task(ptid, "done", 0, "ok", pw.output_lines, pw.log_bytes, False, None, bus_dir) == "committed"

    ppages = [pp1]
    while pcur:
        nxt = output.read_output(ptid, start_line=0, max_chars=2000, cursor=pcur)
        assert "error" not in nxt
        assert nxt["view_mode"] == "range"
        assert nxt["start_line"] == 1
        ppages.append(nxt)
        pcur = nxt.get("next_cursor", "") if nxt["has_more"] else ""
    preconstructed, _ = _reconstruct_pages(ppages, max_chars=2000)
    assert preconstructed == partial_snapshot


def test_multibyte_utf8_boundaries_and_partial_eof_no_loop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)

    # Full pagination of 3-byte Chinese + 4-byte Emoji across max_chars=256 and 64 KiB boundaries
    text = ("中文😀🚀" * 12000)  # 48000 chars, 168000 bytes (> 2 * 64 KiB)
    tid, w = _create_claimed_writer(tmp_path, bus_dir, command="utf8-pages")
    w.write_bytes(text.encode("utf-8"))
    partial_pages = _drain_pages(tid, start_line=0, max_chars=256)
    assert all(p.get("partial") is True for p in partial_pages)
    reconstructed, _ = _reconstruct_pages(partial_pages, max_chars=256)
    assert reconstructed == text
    assert "\ufffd" not in reconstructed
    w.finalize("done", 0)

    # Isolated incomplete UTF-8 bytes at EOF of is_partial=True -> empty, has_more=False, no loop
    for raw_tail in (b"\xc3", b"\xe4\xb8", b"\xf0\x9f\x98"):
        itid, iw = _create_claimed_writer(tmp_path, bus_dir, command="only-incomplete")
        iw.write_bytes(raw_tail)
        res = output.read_output(itid, start_line=0)
        assert res["partial"] is True
        assert res["content"] == ""
        assert res["has_more"] is False
        assert "next_cursor" not in res
        iw.finalize("done", 0)

    # Valid text followed by truncated UTF-8 tail at EOF (both short and > max_chars, plus search)
    stid, sw = _create_claimed_writer(tmp_path, bus_dir, command="text-plus-incomplete")
    sw.write_bytes("hello中文".encode("utf-8") + b"\xe4\xb8")
    res_s = output.read_output(stid, start_line=0)
    assert res_s["partial"] is True
    assert res_s["content"] == "1:0 hello中文"
    assert res_s["has_more"] is False
    assert "\ufffd" not in res_s["content"]
    res_hit = output.read_output(stid, start_line=0, search="中文")
    assert res_hit["partial"] is True
    assert res_hit["content"] == "1:0 hello中文"
    assert res_hit["has_more"] is False
    res_miss = output.read_output(stid, start_line=0, search="不存在")
    assert res_miss["partial"] is True
    assert res_miss["content"] == ""
    assert res_miss["has_more"] is False
    sw.finalize("done", 0)

    ltid, lw = _create_claimed_writer(tmp_path, bus_dir, command="long-plus-incomplete")
    long_valid = "中" * 3000
    lw.write_bytes(long_valid.encode("utf-8") + b"\xf0\x9f\x98")
    lpages = _drain_pages(ltid, start_line=0, max_chars=256)
    assert all(p.get("partial") is True for p in lpages)
    lreconstructed, _ = _reconstruct_pages(lpages, max_chars=256)
    assert lreconstructed == long_valid
    assert "\ufffd" not in lreconstructed
    lw.finalize("done", 0)


def test_mixed_multiline_and_long_lines_exact_reconstruction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    tid, w = _create_claimed_writer(tmp_path, bus_dir, command="mixed")
    payload = (
        "\n"
        "short ascii line\n"
        "短中文与表情😀测试\r\n"
        + ("L" * 70000)
        + "\n"
        + "\n"
        + ("汉😀" * 20000)  # 40000 chars, 140000 bytes
        + "\n"
        + "final line without newline"
    )
    w.write_bytes(payload.encode("utf-8"))
    w.finalize("done", 0)
    db.complete_task(tid, "done", 0, "ok", w.output_lines, w.log_bytes, False, None, bus_dir)

    for max_chars in (256, 4000):
        pages = _drain_pages(tid, start_line=1, max_chars=max_chars)
        reconstructed, _ = _reconstruct_pages(pages, max_chars=max_chars)
        assert reconstructed == payload

    # Search with skip/omitted_note where post-skip remainder fits in max_chars:
    # verify pos is never double-counted and the next line is completely intact.
    stid, sw = _create_claimed_writer(tmp_path, bus_dir, command="skip-check")
    skip_payload = ("a" * 5000) + "TARGET_HIT" + ("b" * 100) + "\nNEXT_LINE_INTACT\n"
    sw.write_bytes(skip_payload.encode("utf-8"))
    sw.finalize("done", 0)
    db.complete_task(stid, "done", 0, "ok", sw.output_lines, sw.log_bytes, False, None, bus_dir)
    spages = _drain_pages(stid, start_line=1, search="TARGET_HIT", context_lines=1, max_chars=4000)
    joined = "".join(p["content"] for p in spages)
    assert "TARGET_HIT" in joined
    assert "omitted" in joined
    assert "2:0 NEXT_LINE_INTACT\n" in joined


    # Search with skip/omitted_note where remaining max_chars is too small for the label:
    # verify room < 1 breaks cleanly without losing the omitted match on the next page.
    rtid, rw = _create_claimed_writer(tmp_path, bus_dir, command="room-check")
    rw.write_bytes((("m" * 240) + "\n" + ("n" * 500) + "RARE_MATCH\n").encode("utf-8"))
    rw.finalize("done", 0)
    db.complete_task(rtid, "done", 0, "ok", rw.output_lines, rw.log_bytes, False, None, bus_dir)
    rpages = _drain_pages(rtid, start_line=1, search="RARE_MATCH", context_lines=1, max_chars=256)
    rjoined = "".join(p["content"] for p in rpages)
    assert "RARE_MATCH" in rjoined
    assert "omitted" in rjoined


def test_cursor_invalidated_on_param_change_tamper_or_file_replace(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    tid, w = _create_claimed_writer(tmp_path, bus_dir, command="cursor-security")
    other_tid, ow = _create_claimed_writer(tmp_path, bus_dir, command="other")
    content = "".join(f"row-{i:04d} payload data\n" for i in range(1, 201)).encode("utf-8")
    w.write_bytes(content)
    w.finalize("done", 0)
    db.complete_task(tid, "done", 0, "ok", w.output_lines, w.log_bytes, False, None, bus_dir)
    ow.write_bytes(content)
    ow.finalize("done", 0)
    db.complete_task(other_tid, "done", 0, "ok", ow.output_lines, ow.log_bytes, False, None, bus_dir)

    p1 = output.read_output(tid, start_line=0, end_line=0, search="", context_lines=3, max_chars=256)
    assert p1["has_more"] is True
    cur = p1["next_cursor"]
    parts = cur.split(":")
    assert len(parts) == 9
    key, mode_code, rs, re_s, limit_s, pos_s, line_s, col_s, through_s = parts
    limit_i = int(limit_s)
    pos_i = int(pos_s)

    # Parameter changes must invalidate cursor
    assert output.read_output(tid, start_line=1, cursor=cur) == {"error": "invalid_cursor"}
    assert output.read_output(tid, start_line=2, cursor=cur) == {"error": "invalid_cursor"}
    assert output.read_output(tid, start_line=0, end_line=10, cursor=cur) == {"error": "invalid_cursor"}
    assert output.read_output(tid, start_line=0, search="row", cursor=cur) == {"error": "invalid_cursor"}
    assert output.read_output(tid, start_line=0, context_lines=2, cursor=cur) == {"error": "invalid_cursor"}
    assert output.read_output(other_tid, start_line=0, cursor=cur) == {"error": "invalid_cursor"}

    # Structural and field tampering must invalidate cursor
    tampered_cursors = [
        ":".join(parts[:-1]),
        cur + ":0",
        ":".join([key, "x", rs, re_s, limit_s, pos_s, line_s, col_s, through_s]),
        ":".join([key, "s", rs, re_s, limit_s, pos_s, line_s, col_s, through_s]),
        ":".join([key, "e", rs, re_s, limit_s, pos_s, line_s, col_s, through_s]),
        ":".join([key, mode_code, "01", re_s, limit_s, pos_s, line_s, col_s, through_s]),
        ":".join([key, mode_code, "0", re_s, limit_s, pos_s, line_s, col_s, through_s]),
        ":".join([key, mode_code, "5", "4", limit_s, pos_s, line_s, col_s, through_s]),
        ":".join([key, mode_code, rs, re_s, pos_s, pos_s, line_s, col_s, through_s]),
        ":".join([key, mode_code, rs, re_s, str(limit_i + 1), pos_s, line_s, col_s, through_s]),
        ":".join([key, mode_code, rs, re_s, limit_s, "-1", line_s, col_s, through_s]),
        ":".join([key, mode_code, rs, re_s, limit_s, pos_s, "0", col_s, through_s]),
        ":".join([key, mode_code, rs, re_s, limit_s, pos_s, str(pos_i + 2), col_s, through_s]),
        ":".join([key, mode_code, rs, re_s, limit_s, pos_s, line_s, str(pos_i + 1), through_s]),
        ":".join([key, mode_code, rs, re_s, limit_s, pos_s, line_s, col_s, str(limit_i + 12)]),
        ":".join(["0" * 24, mode_code, rs, re_s, limit_s, pos_s, line_s, col_s, through_s]),
    ]
    for bad in tampered_cursors:
        assert output.read_output(tid, start_line=0, cursor=bad) == {"error": "invalid_cursor"}, bad

    # Tampering line > resolved_end when resolved_end > 0
    bounded = output.read_output(tid, start_line=1, end_line=50, max_chars=256)
    bparts = bounded["next_cursor"].split(":")
    bparts[6] = "51"
    assert output.read_output(tid, start_line=1, end_line=50, cursor=":".join(bparts)) == {"error": "invalid_cursor"}

    # Replacing log file (new inode with identical bytes) must invalidate cursor
    log_path = db.derive_log_path(tid, bus_dir)
    raw_bytes = log_path.read_bytes()
    replacement = log_path.with_suffix(".new")
    replacement.write_bytes(raw_bytes)
    os.chmod(replacement, 0o600)
    os.replace(replacement, log_path)
    assert output.read_output(tid, start_line=0, cursor=cur) == {"error": "invalid_cursor"}

    # Passing a valid partial cursor with changed start_line=2 must return invalid_cursor, not empty partial
    ptid, pw = _create_claimed_writer(tmp_path, bus_dir, command="partial-cursor")
    pw.write_bytes(b"Z" * 5000)
    pp1 = output.read_output(ptid, start_line=0, max_chars=1000)
    assert pp1["partial"] is True
    assert pp1["has_more"] is True
    assert output.read_output(ptid, start_line=2, cursor=pp1["next_cursor"]) == {"error": "invalid_cursor"}
    pw.finalize("done", 0)


def test_scan_bytes_budget_paginates_large_file_search(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    tid, w = _create_claimed_writer(tmp_path, bus_dir, command="huge-search")

    # Build a > 1.3 MiB file with needle placed past 1.2 MiB
    needle = "LATE_NEEDLE_1_2_MIB"
    chunk = ("filler-line " + ("q" * 87) + "\n").encode("utf-8")  # 100 bytes per line
    assert len(chunk) == 100
    before_lines = (1250 * 1024) // 100
    w.write_bytes(chunk * before_lines)
    w.write_bytes(f"hit here: {needle}\n".encode("utf-8"))
    w.write_bytes(chunk * 1000)
    w.finalize("done", 0)
    db.complete_task(tid, "done", 0, "ok", w.output_lines, w.log_bytes, False, None, bus_dir)

    p1 = output.read_output(tid, start_line=1, search=needle, context_lines=0, max_chars=512)
    assert "error" not in p1
    assert p1["content"] == ""
    assert p1["has_more"] is True
    assert "next_cursor" in p1
    assert len(p1["content"]) <= 512

    p1_parts = p1["next_cursor"].split(":")
    p1_pos = int(p1_parts[5])
    # First page must stop around SCAN_BYTES (within one 64 KiB read), not scan the whole file
    assert p1_pos >= output.SCAN_BYTES
    assert p1_pos < output.SCAN_BYTES + 65536 + 1024

    p2 = output.read_output(tid, start_line=1, search=needle, context_lines=0, max_chars=512, cursor=p1["next_cursor"])
    assert "error" not in p2
    assert needle in p2["content"]
    assert len(p2["content"]) <= 512
    assert p2["has_more"] is False

    # With default context_lines=3 and small max_chars=512, page 2 hits and trailing context drains cleanly
    ctx_pages = _drain_pages(tid, start_line=1, search=needle, context_lines=3, max_chars=512)
    assert ctx_pages[0]["content"] == ""
    assert ctx_pages[0]["has_more"] is True
    assert any(needle in p["content"] for p in ctx_pages[1:])
    assert ctx_pages[-1]["has_more"] is False

    # Single huge > 1.3 MiB unterminated partial line: search term after 1.2 MiB
    ptid, pw = _create_claimed_writer(tmp_path, bus_dir, command="huge-partial-search")
    pw.write_bytes(b"a" * (1250 * 1024) + needle.encode("utf-8") + b"b" * 10000)
    pp1 = output.read_output(ptid, start_line=0, search=needle, max_chars=512)
    assert pp1["partial"] is True
    assert pp1["content"] == ""
    assert pp1["has_more"] is True
    assert len(pp1["content"]) <= 512
    pp2 = output.read_output(ptid, start_line=0, search=needle, max_chars=512, cursor=pp1["next_cursor"])
    assert pp2["partial"] is True
    assert needle in pp2["content"]
    assert len(pp2["content"]) <= 512
    pw.finalize("done", 0)

    # Single huge line with needle crossing the SCAN_BYTES boundary directly
    btid, bw = _create_claimed_writer(tmp_path, bus_dir, command="scan-boundary-search")
    cross_needle = "ACROSS_SCAN_BYTES_LIMIT"
    bw.write_bytes(b"k" * (output.SCAN_BYTES - 8) + cross_needle.encode("utf-8") + b"m" * 20000 + b"\n")
    bw.finalize("done", 0)
    db.complete_task(btid, "done", 0, "ok", bw.output_lines, bw.log_bytes, False, None, bus_dir)
    bpages = _drain_pages(btid, start_line=1, search=cross_needle, context_lines=0, max_chars=512)
    assert any(cross_needle in p["content"] for p in bpages)


@pytest.mark.parametrize("finalize_task", [False, True])
def test_h1_partial_snapshot_mid_utf8_no_fffd_after_append(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    finalize_task: bool,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    tid, w = _create_claimed_writer(tmp_path, bus_dir, command="h1-snapshot")
    # Write "x"*300 + first 2 bytes of '中' (0xe4 0xb8), leaving the 3rd byte (0xad) unwritten.
    w.write_bytes(("x" * 300 + "中").encode("utf-8")[:-1])

    p1 = output.read_output(tid, start_line=0, max_chars=256)
    assert "error" not in p1
    assert p1["partial"] is True
    assert p1["has_more"] is True
    cur = p1["next_cursor"]

    # Complete the UTF-8 character and append a newline (staying running or transitioning to done).
    w.write_bytes(b"\xad\n")
    if finalize_task:
        w.finalize("done", 0)
        db.complete_task(tid, "done", 0, "ok", w.output_lines, w.log_bytes, False, None, bus_dir)

    p2 = output.read_output(tid, start_line=0, max_chars=256, cursor=cur)
    assert "error" not in p2
    assert "\ufffd" not in p1["content"]
    assert "\ufffd" not in p2["content"]
    assert p2["has_more"] is False
    assert "next_cursor" not in p2
    reconstructed, _ = _reconstruct_pages([p1, p2], max_chars=256)
    assert reconstructed == "x" * 300

    if not finalize_task:
        w.finalize("done", 0)


def test_h2_invalid_utf8_maximal_subpart_offset_and_pagination(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert output._byte_offset_for_chars(b"\xf0\x9f\x98" + b"abcdefghijklmnop", 10) == 12
    assert output._byte_offset_for_chars(b"\xe4\xb8" + b"abcdefghijklmnop", 10) == 11

    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    tid, w = _create_claimed_writer(tmp_path, bus_dir, command="h2-gbk-invalid-utf8")
    gbk_bytes = "中文日志测试编码边界".encode("gbk")
    raw_line = (
        (b"\xf0\x9f\x98" + b"abc" + b"\xe4\xb8" + gbk_bytes + b"ok") * 40
        + b"\n"
        + gbk_bytes * 60
        + b"\n"
        + b"tail-valid-" + "表情😀".encode("utf-8")
    )
    w.write_bytes(raw_line)
    w.finalize("done", 0)
    db.complete_task(tid, "done", 0, "ok", w.output_lines, w.log_bytes, False, None, bus_dir)

    pages = _drain_pages(tid, start_line=1, max_chars=256)
    reconstructed, _ = _reconstruct_pages(pages, max_chars=256)
    assert reconstructed == raw_line.decode("utf-8", "replace")


def test_m1_incomplete_chunk_does_not_glue_next_label(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    tid, w = _create_claimed_writer(tmp_path, bus_dir, command="m1-glue")
    payload = b"a" * 65500 + b"NDL" + b"b" * 30 + b"c" * 500 + b"\n"
    w.write_bytes(payload)
    w.finalize("done", 0)
    db.complete_task(tid, "done", 0, "ok", w.output_lines, w.log_bytes, False, None, bus_dir)

    pages = _drain_pages(tid, start_line=1, search="NDL", max_chars=4000)
    assert len(pages) == 2
    assert pages[0]["has_more"] is True
    assert "1:65536 " not in pages[0]["content"]
    assert pages[0]["content"].endswith("ccc")
    assert pages[1]["content"].startswith("1:65536 ")
    assert pages[1]["content"] == "1:65536 " + ("c" * 497) + "\n"
    assert pages[1]["has_more"] is False


def test_m2_cursor_in_range_position_tamper_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    tid, w = _create_claimed_writer(tmp_path, bus_dir, command="m2-tamper")
    payload = ("a" * 1000) + "MATCH" + ("b" * 1000) + "\n" + ("c" * 100) + "\n"
    w.write_bytes(payload.encode("utf-8"))
    w.finalize("done", 0)
    db.complete_task(tid, "done", 0, "ok", w.output_lines, w.log_bytes, False, None, bus_dir)

    p1 = output.read_output(tid, start_line=0, search="MATCH", context_lines=3, max_chars=256)
    assert "error" not in p1
    assert p1["has_more"] is True
    parts = p1["next_cursor"].split(":")
    assert len(parts) == 9

    key, mode_code, rs, re_s, limit_s, pos_s, line_s, col_s, through_s = parts
    limit_i, pos_i, line_i, col_i, through_i = map(int, (limit_s, pos_s, line_s, col_s, through_s))
    assert limit_i - 1 > pos_i
    assert col_i > 0
    assert through_i > 0

    # Each tampered value stays inside every numeric bounds check, so only the fingerprint rejects it.
    in_range_tampers = [
        (4, str(limit_i - 1)),
        (5, str(pos_i - 1)),
        (6, str(line_i + 1)),
        (7, str(col_i - 1)),
        (8, str(through_i + 1)),
    ]
    for idx, new_val in in_range_tampers:
        mutated = list(parts)
        mutated[idx] = new_val
        res = output.read_output(
            tid,
            start_line=0,
            search="MATCH",
            context_lines=3,
            max_chars=256,
            cursor=":".join(mutated),
        )
        assert res == {"error": "invalid_cursor"}, f"field[{idx}] tamper was accepted: {mutated}"


def test_l4_lone_surrogate_search_returns_invalid_parameters(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = _prepare_bus(tmp_path, monkeypatch)
    tid, w = _create_claimed_writer(tmp_path, bus_dir, command="l4-surrogate")
    w.write_bytes(b"hello world\n")
    w.finalize("done", 0)
    db.complete_task(tid, "done", 0, "ok", w.output_lines, w.log_bytes, False, None, bus_dir)

    for bad_search in ("\ud800", "\udfff", "abc\ud800def"):
        assert output.read_output(tid, search=bad_search) == {"error": "invalid_parameters"}
