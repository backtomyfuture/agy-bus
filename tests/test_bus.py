"""Automated tests for agy-bus: SQLite WAL state, concurrency, streaming logs, cancellation, git diff, and stdio MCP."""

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

from agy_bus import cli, db, mcp_server
from agy_bus import __version__ as package_version
from agy_bus.worker import (
    MAX_SUMMARY_CHARS,
    AgyBusWorker,
    WorkerConfig,
    build_agy_command,
    format_stream_line,
    parse_agents_output,
    parse_agy_output,
    parse_models_output,
    parse_run_stats,
    parse_usage_output,
)

MOCK_AGY_SCRIPT = r"""#!/usr/bin/env python3
import json
import os
import sys
import time
from pathlib import Path

args = sys.argv[1:]
if args == ["--version"]:
    print("agy 1.5.23-mock")
    sys.exit(0)
if args == ["models"]:
    print("gemini-4-hydrogen-high\tGemini 4 Hydrogen (High)\ngemini-2.5-flash\tGemini 2.5 Flash")
    sys.exit(0)
if args == ["agents"]:
    print("default\ncoder\nreviewer")
    sys.exit(0)
if args == ["usage"]:
    print("Gemini Models\tWeekly Limit Remaining\t80%\t2026-12-08T08:50:23Z")
    sys.exit(0)

prompt = ""
mode = ""
output_format = ""
conversation = None
has_sandbox = "--sandbox" in args

i = 0
while i < len(args):
    if args[i] in ("-p", "--print", "--prompt") and i + 1 < len(args):
        prompt = args[i + 1]
        i += 2
    elif args[i] == "--mode" and i + 1 < len(args):
        mode = args[i + 1]
        i += 2
    elif args[i] == "--output-format" and i + 1 < len(args):
        output_format = args[i + 1]
        i += 2
    elif args[i] in ("--conversation", "-r", "--resume") and i + 1 < len(args):
        conversation = args[i + 1]
        i += 2
    else:
        i += 1

cfg = {}
for token in prompt.split():
    if "=" in token:
        k, v = token.split("=", 1)
        cfg[k] = v

if "stream_lines" in cfg:
    count = int(cfg["stream_lines"])
    step = float(cfg.get("step", "0.1"))
    for idx in range(count):
        print(f"live-progress-line-{idx}", flush=True)
        time.sleep(step)

if "touch_file" in cfg:
    target = Path(os.getcwd()) / cfg["touch_file"]
    target.write_text("modified by mock agy\n", encoding="utf-8")

start_ts = time.time()
sleep_sec = float(cfg.get("sleep", "0"))
if sleep_sec > 0:
    time.sleep(sleep_sec)
end_ts = time.time()

if "trace" in cfg:
    trace_file = Path(cfg["trace"])
    with trace_file.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({
            "tag": cfg.get("tag", ""),
            "cwd": os.getcwd(),
            "start": start_ts,
            "end": end_ts,
        }) + "\n")

exit_code = int(cfg.get("exit", "0"))
fmt = cfg.get("fmt", "json")

if fmt == "json":
    payload = {
        "conversation_id": cfg.get("conv", conversation or "conv-json-001"),
        "result": f"OK cwd={Path(os.getcwd()).name} mode={mode} sandbox={has_sandbox} conv={conversation}",
    }
    print(json.dumps(payload), flush=True)
elif fmt == "ndjson":
    print(json.dumps({"event": "start", "conversation_id": "conv-ndjson-002"}), flush=True)
    print(json.dumps({"event": "progress", "message": "working..."}), flush=True)
    print(json.dumps({"event": "final", "result": "NDJSON final summary"}), flush=True)
elif fmt == "text":
    print("Plain text fallback output from mock agy", flush=True)
elif fmt == "long":
    print(json.dumps({"conversation_id": "conv-long-003", "result": "A" * 3000}), flush=True)
elif fmt == "stderr_fail":
    print("fatal mock error on stderr", file=sys.stderr, flush=True)
elif fmt == "stream_stats":
    print(json.dumps({"event": "init", "conversation_id": "conv-stats-1"}), flush=True)
    print(json.dumps({
        "event": "step_update",
        "step_update": {
            "state": "DONE",
            "usage": {"input_tokens": 10, "output_tokens": 5, "cache_read_tokens": 3, "total_tokens": 18},
        },
    }), flush=True)
    print(json.dumps({
        "event": "result",
        "result": {
            "status": "SUCCESS",
            "text": "Stats summary",
            "usage": {"input_tokens": 100, "output_tokens": 50, "cache_read_tokens": 20, "total_tokens": 170},
            "denied_actions": [{"action": "Write"}],
        },
    }), flush=True)

sys.exit(exit_code)
"""


@pytest.fixture()
def mock_agy(tmp_path: Path) -> Path:
    script = tmp_path / "mock_agy.py"
    script.write_text(MOCK_AGY_SCRIPT, encoding="utf-8")
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return script


def _wait_for_statuses(bus_dir: Path, task_ids: list[str], terminal: set[str], timeout: float = 10.0) -> dict[str, dict]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        results = {tid: db.get_task(tid, bus_dir=bus_dir) for tid in task_ids}
        if all(r is not None and r["status"] in terminal for r in results.values()):
            return results  # type: ignore[return-value]
        time.sleep(0.05)
    raise AssertionError(f"Timed out waiting for tasks {task_ids}: {[db.get_task(tid, bus_dir=bus_dir) for tid in task_ids]}")


def test_enqueue_worker_done_and_summary_extraction(tmp_path: Path, mock_agy: Path) -> None:
    bus_dir = tmp_path / "bus"
    work_dir = tmp_path / "repo_a"
    work_dir.mkdir()

    t_json = db.enqueue_task(
        prompt="fmt=json conv=conv-custom-99",
        cwd=str(work_dir),
        mode="accept-edits",
        use_sandbox=True,
        conversation_id="conv-prev-1",
        bus_dir=bus_dir,
    )
    t_ndjson = db.enqueue_task(prompt="fmt=ndjson", cwd=str(work_dir), bus_dir=bus_dir)
    t_long = db.enqueue_task(prompt="fmt=long", cwd=str(work_dir), bus_dir=bus_dir)

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=2,
            task_timeout=10,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(
            bus_dir,
            [t_json["task_id"], t_ndjson["task_id"], t_long["task_id"]],
            {"done", "failed"},
        )
    finally:
        worker.stop()
        thread.join(timeout=5)

    r_json = res[t_json["task_id"]]
    assert r_json["status"] == "done"
    assert r_json["exit_code"] == 0
    assert r_json["conversation_id"] == "conv-custom-99"
    assert "sandbox=True" in r_json["summary"]
    assert "conv=conv-prev-1" in r_json["summary"]
    assert Path(r_json["log_path"]).is_file()

    r_ndjson = res[t_ndjson["task_id"]]
    assert r_ndjson["status"] == "done"
    assert r_ndjson["conversation_id"] == "conv-ndjson-002"
    assert r_ndjson["summary"] == "NDJSON final summary"

    r_long = res[t_long["task_id"]]
    assert r_long["status"] == "done"
    assert len(r_long["summary"]) <= MAX_SUMMARY_CHARS
    assert "truncated" in r_long["summary"]


def test_same_cwd_serial_and_different_cwd_concurrent(tmp_path: Path, mock_agy: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo_a = tmp_path / "repo_a"
    repo_b = tmp_path / "repo_b"
    repo_a.mkdir()
    repo_b.mkdir()
    trace_file = tmp_path / "trace.jsonl"

    t_a1 = db.enqueue_task(prompt=f"tag=a1 sleep=0.35 trace={trace_file}", cwd=str(repo_a), bus_dir=bus_dir)
    t_a2 = db.enqueue_task(prompt=f"tag=a2 sleep=0.35 trace={trace_file}", cwd=str(repo_a), bus_dir=bus_dir)
    t_b1 = db.enqueue_task(prompt=f"tag=b1 sleep=0.35 trace={trace_file}", cwd=str(repo_b), bus_dir=bus_dir)

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=2,
            task_timeout=10,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(
            bus_dir,
            [t_a1["task_id"], t_a2["task_id"], t_b1["task_id"]],
            {"done", "failed"},
        )
    finally:
        worker.stop()
        thread.join(timeout=5)

    assert all(r["status"] == "done" for r in res.values())

    records = {
        json.loads(line)["tag"]: json.loads(line)
        for line in trace_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    }
    assert set(records.keys()) == {"a1", "a2", "b1"}
    assert records["a2"]["start"] >= records["a1"]["end"] - 0.01

    overlap_start = max(records["a1"]["start"], records["b1"]["start"])
    overlap_end = min(records["a1"]["end"], records["b1"]["end"])
    assert overlap_end > overlap_start


def test_timeout_and_nonzero_exit_marked_failed(tmp_path: Path, mock_agy: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "repo"
    repo.mkdir()

    t_timeout = db.enqueue_task(prompt="sleep=4 fmt=text", cwd=str(repo), bus_dir=bus_dir)
    t_fail = db.enqueue_task(prompt="exit=42 fmt=stderr_fail", cwd=str(repo), bus_dir=bus_dir)

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=2,
            task_timeout=1,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(
            bus_dir,
            [t_timeout["task_id"], t_fail["task_id"]],
            {"done", "failed"},
            timeout=10.0,
        )
    finally:
        worker.stop()
        thread.join(timeout=5)

    r_timeout = res[t_timeout["task_id"]]
    assert r_timeout["status"] == "failed"
    assert r_timeout["exit_code"] == 124
    assert "timed out" in r_timeout["summary"].lower()

    r_fail = res[t_fail["task_id"]]
    assert r_fail["status"] == "failed"
    assert r_fail["exit_code"] == 42
    assert "fatal mock error" in r_fail["summary"]


def test_live_log_streaming_and_cancel_running_task(tmp_path: Path, mock_agy: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = tmp_path / "bus_stream"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    enq = mcp_server.enqueue_task(
        prompt="stream_lines=30 step=0.2 fmt=text",
        cwd=str(repo),
    )
    task_id = enq["task_id"]

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            task_timeout=15,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        # Wait until live output appears in the log while task is still running
        saw_live_line = False
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            st = asyncio.run(mcp_server.get_task_status(task_id, include_log_tail=True, tail_lines=20))
            if st["status"] == "running" and "live-progress-line-0" in st.get("log_tail", ""):
                saw_live_line = True
                assert st["elapsed_seconds"] is not None
                break
            time.sleep(0.1)
        assert saw_live_line, "Expected live streaming output while task is still running"

        # Cancel the running task
        cancel_res = mcp_server.cancel_task(task_id)
        assert cancel_res["cancelled"] is True
        assert cancel_res["status"] == "cancelling"

        res = _wait_for_statuses(bus_dir, [task_id], {"cancelled", "failed", "done"}, timeout=6.0)
        final = res[task_id]
        assert final["status"] == "cancelled"
        assert "cancelled by user" in (final["summary"] or "").lower()
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_cancel_task_and_recover_stale_tasks(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "repo"
    repo.mkdir()

    t1 = db.enqueue_task(prompt="pending task to cancel", cwd=str(repo), bus_dir=bus_dir)
    cancel_res = db.cancel_task(t1["task_id"], bus_dir=bus_dir)
    assert cancel_res["cancelled"] is True
    assert cancel_res["status"] == "cancelled"

    # Second cancel fails because it's already cancelled
    cancel_again = db.cancel_task(t1["task_id"], bus_dir=bus_dir)
    assert cancel_again["cancelled"] is False
    assert cancel_again["status"] == "cancelled"

    # Running task accepts cancel request with status='cancelling'
    t2 = db.enqueue_task(prompt="stale running task", cwd=str(repo), bus_dir=bus_dir)
    claimed = db.claim_next_task(busy_cwds=set(), bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == t2["task_id"]
    assert claimed["status"] == "running"

    cancel_running = db.cancel_task(t2["task_id"], bus_dir=bus_dir)
    assert cancel_running["cancelled"] is True
    assert cancel_running["status"] == "cancelling"
    assert db.is_cancel_requested(t2["task_id"], bus_dir=bus_dir) is True

    recovered_count = db.recover_stale_tasks(bus_dir=bus_dir)
    assert recovered_count == 1
    after = db.get_task(t2["task_id"], bus_dir=bus_dir)
    assert after is not None
    assert after["status"] == "failed"
    assert "restarted" in (after["summary"] or "").lower()


def test_mcp_tools_direct_and_log_tail(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = tmp_path / "bus_mcp"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    enq = mcp_server.enqueue_task(prompt="hello world task", cwd=str(repo), mode="plan", use_sandbox=False)
    assert enq["status"] == "pending"
    assert enq["mode"] == "plan"
    assert enq["use_sandbox"] is False
    for omitted in (
        "preset",
        "conversation_id",
        "continue_latest",
        "effort",
        "agent",
        "add_dirs",
        "json_schema",
        "timeout_seconds",
        "disable_slash_commands",
        "project",
        "remote_agent",
        "skip_permissions",
    ):
        assert omitted not in enq

    Path(enq["log_path"]).write_text("line1\nline2\nline3\n", encoding="utf-8")

    st_no_tail = asyncio.run(mcp_server.get_task_status(enq["task_id"], include_log_tail=False))
    assert st_no_tail["found"] is True
    assert "log_tail" not in st_no_tail
    assert "hint" in st_no_tail
    for omitted in (
        "exit_code",
        "elapsed_seconds",
        "cancel_requested",
        "summary",
        "git_diff_stat",
        "token_usage",
        "denied_actions",
        "conversation_id",
        "effort",
        "agent",
        "add_dirs",
        "json_schema",
        "continue_latest",
        "timeout_seconds",
        "project",
        "remote_agent",
        "started_at",
    ):
        assert omitted not in st_no_tail

    st_tail = asyncio.run(mcp_server.get_task_status(enq["task_id"], include_log_tail=True, tail_lines=2))
    assert st_tail["log_tail"] == "line2\nline3\n"

    listed = mcp_server.list_tasks(limit=5, status="pending")
    assert len(listed) == 1
    assert listed[0]["task_id"] == enq["task_id"]
    assert listed[0]["prompt_preview"] == "hello world task"
    for omitted in ("exit_code", "elapsed_seconds", "conversation_id"):
        assert omitted not in listed[0]

    cancelled = mcp_server.cancel_task(enq["task_id"])
    assert cancelled["cancelled"] is True
    st_cancelled = asyncio.run(mcp_server.get_task_status(enq["task_id"]))
    assert "hint" not in st_cancelled


def test_async_get_task_status_non_blocking_parallel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = tmp_path / "bus_async"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    t1 = mcp_server.enqueue_task(prompt="pending 1", cwd=str(repo))
    t2 = mcp_server.enqueue_task(prompt="pending 2", cwd=str(repo))

    async def _poll_both() -> tuple[dict, dict]:
        return await asyncio.gather(
            mcp_server.get_task_status(t1["task_id"], wait_seconds=1),
            mcp_server.get_task_status(t2["task_id"], wait_seconds=1),
        )

    start = time.monotonic()
    r1, r2 = asyncio.run(_poll_both())
    elapsed = time.monotonic() - start
    assert r1["status"] == "pending" and r2["status"] == "pending"
    # Parallel async waits of 1s each should finish well under 1.8s (serial would take >=2.0s)
    assert elapsed < 1.8


def test_git_diff_stat_preset_and_structured_capabilities(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus_git"
    repo = tmp_path / "git_repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    # Initialize a tiny git repo with one committed file
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Tester"], cwd=repo, check=True)
    (repo / "app.py").write_text("print('v1')\n", encoding="utf-8")
    subprocess.run(["git", "add", "app.py"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=repo, check=True)

    # Test preset + model-with-tier suppression of redundant effort
    enq_plan = mcp_server.enqueue_task(
        prompt="fmt=json",
        cwd=str(repo),
        preset="plan",
        model="gemini-4-hydrogen-high",
    )
    assert enq_plan["mode"] == "plan"
    assert "effort" not in enq_plan  # Suppressed because model already ends with -high

    enq_edit = mcp_server.enqueue_task(
        prompt="fmt=json touch_file=app.py",
        cwd=str(repo),
        preset="code",
    )
    assert enq_edit["mode"] == "accept-edits"

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            task_timeout=10,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(bus_dir, [enq_plan["task_id"], enq_edit["task_id"]], {"done", "failed"})
        assert res[enq_edit["task_id"]]["status"] == "done"
        diff_stat = res[enq_edit["task_id"]]["git_diff_stat"] or ""
        assert "app.py" in diff_stat

        caps = mcp_server.get_agy_capabilities()
        assert caps["worker_alive"] is True
        assert caps["models"][0] == {"id": "gemini-4-hydrogen-high", "label": "Gemini 4 Hydrogen (High)"}
        assert caps["agents"] == ["default", "coder", "reviewer"]
        assert caps["usage"][0]["group"] == "Gemini Models"
        assert caps["usage"][0]["remaining"] == "80%"
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_prune_tasks_respects_keep_min_and_days(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus_prune"
    repo = tmp_path / "repo"
    repo.mkdir()

    ids = []
    for i in range(4):
        t = db.enqueue_task(prompt=f"task {i}", cwd=str(repo), bus_dir=bus_dir)
        Path(t["log_path"]).write_text(f"log content {i}\n", encoding="utf-8")
        db.complete_task(t["task_id"], "done", 0, f"done {i}", bus_dir=bus_dir)
        ids.append(t["task_id"])

    # Age the first 3 tasks beyond 30 days
    conn = db.connect_db(bus_dir)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        for tid in ids[:3]:
            conn.execute("UPDATE tasks SET updated_at = '2020-01-01T00:00:00.000+00:00' WHERE id = ?;", (tid,))
        conn.execute("COMMIT;")
    finally:
        conn.close()

    # Dry run keeping at least 2 tasks should target the 2 oldest
    preview = db.prune_tasks(keep_days=14, keep_min=2, dry_run=True, bus_dir=bus_dir)
    assert preview["deleted_tasks"] == 2
    assert preview["deleted_logs"] == 2
    assert len(db.list_tasks(limit=10, bus_dir=bus_dir)) == 4

    # Actual prune
    actual = db.prune_tasks(keep_days=14, keep_min=2, dry_run=False, bus_dir=bus_dir)
    assert actual["deleted_tasks"] == 2
    remaining = db.list_tasks(limit=10, bus_dir=bus_dir)
    assert len(remaining) == 2


def test_parse_helpers() -> None:
    conv_id, summary = parse_agy_output("simple plain output", "")
    assert conv_id is None
    assert summary == "simple plain output"

    assert parse_models_output("m1\tModel One\nm2") == [
        {"id": "m1", "label": "Model One"},
        {"id": "m2", "label": "m2"},
    ]
    assert parse_agents_output("a1\na2\tdesc") == ["a1", "a2"]
    assert parse_usage_output("Gemini\tWeekly\t50%\t2026-12-08Z") == [
        {"group": "Gemini", "metric": "Weekly", "remaining": "50%", "reset_at": "2026-12-08Z"}
    ]


def test_mcp_stdio_protocol_handshake(tmp_path: Path) -> None:
    """Verify stdio JSON-RPC initialize + tools/list returns all 5 tools with clean stdout and no anyOf/outputSchema."""
    bus_dir = tmp_path / "bus_stdio"
    env = os.environ.copy()
    env["AGY_BUS_DIR"] = str(bus_dir)

    proc = subprocess.Popen(
        [sys.executable, "-m", "agy_bus.mcp_server"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    assert proc.stdin is not None and proc.stdout is not None

    try:
        init_req = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "pytest-client", "version": "1.0.0"},
            },
        }
        proc.stdin.write(json.dumps(init_req) + "\n")
        proc.stdin.flush()

        init_line = proc.stdout.readline()
        init_resp = json.loads(init_line)
        assert init_resp["id"] == 1
        assert "result" in init_resp
        assert "instructions" in init_resp["result"]

        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}) + "\n")
        proc.stdin.flush()

        tools_line = proc.stdout.readline()
        assert "anyOf" not in tools_line
        assert "outputSchema" not in tools_line
        tools_resp = json.loads(tools_line)
        assert tools_resp["id"] == 2
        tool_names = {t["name"] for t in tools_resp["result"]["tools"]}
        assert tool_names == {
            "enqueue_task",
            "run_host_command",
            "read_task_output",
            "get_task_status",
            "list_tasks",
            "cancel_task",
            "get_agy_capabilities",
        }
        enq_tool = next(t for t in tools_resp["result"]["tools"] if t["name"] == "enqueue_task")
        assert "Gemini-first" in enq_tool["description"]
        assert "run_host_command" in enq_tool["description"]
        assert "skip_permissions=True" in enq_tool["description"]
        assert "conversation_id" in enq_tool["description"]
    finally:
        proc.stdin.close()
        proc.terminate()
        proc.wait(timeout=5)


def test_extended_agy_flags_capabilities_and_wait_seconds(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify full agy CLI flags, skip_permissions guard, capabilities cache, and wait_seconds."""
    from agy_bus.worker import build_agy_command

    bus_dir = tmp_path / "bus_ext"
    repo = tmp_path / "repo"
    extra = tmp_path / "extra_dir"
    repo.mkdir()
    extra.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    schema_str = json.dumps({"type": "object", "properties": {"ok": {"type": "boolean"}}})
    settings_str = json.dumps({"agentMode": "auto"})

    enq = mcp_server.enqueue_task(
        prompt="fmt=json sleep=0.2",
        cwd=str(repo),
        mode="auto",
        use_sandbox=False,
        continue_latest=True,
        model="gemini-2.5-pro",
        effort="high",
        agent="coder",
        add_dirs=[str(extra)],
        json_schema=schema_str,
        timeout_seconds=120,
        disable_slash_commands=True,
        settings=settings_str,
        project="proj-alpha",
        remote_agent=True,
        skip_permissions=True,
    )
    task = db.get_task(enq["task_id"], bus_dir=bus_dir)
    assert task is not None

    monkeypatch.delenv("AGY_ALLOW_SKIP_PERMISSIONS", raising=False)
    assert WorkerConfig.from_env().allow_skip_permissions is True
    monkeypatch.setenv("AGY_ALLOW_SKIP_PERMISSIONS", "0")
    assert WorkerConfig.from_env().allow_skip_permissions is False

    with pytest.raises(PermissionError, match="AGY_ALLOW_SKIP_PERMISSIONS"):
        build_agy_command(task, str(mock_agy), allow_skip_permissions=False)

    cmd = build_agy_command(task, str(mock_agy), allow_skip_permissions=True)
    assert "--model" in cmd and "gemini-2.5-pro" in cmd
    assert "--effort" in cmd and "high" in cmd
    assert "--agent" in cmd and "coder" in cmd
    assert "--add-dir" in cmd and str(extra.resolve()) in cmd
    assert "--sandbox" not in cmd
    assert "--continue" in cmd
    assert "--json-schema" in cmd and schema_str in cmd
    assert "--print-timeout" in cmd and "120s" in cmd
    assert "--disable-slash-commands" in cmd
    assert "--settings" in cmd and settings_str in cmd
    assert "--project" in cmd and "proj-alpha" in cmd
    assert "--remote-agent" in cmd
    assert "--dangerously-skip-permissions" in cmd

    with pytest.raises(ValueError, match="mutually exclusive"):
        db.enqueue_task(
            prompt="bad",
            cwd=str(repo),
            conversation_id="conv-1",
            continue_latest=True,
            bus_dir=bus_dir,
        )

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            task_timeout=10,
            notify=False,
            allow_skip_permissions=True,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        st = asyncio.run(mcp_server.get_task_status(enq["task_id"], wait_seconds=5))
        assert st["status"] == "done"
        assert st["exit_code"] == 0
        assert st["elapsed_seconds"] is not None
        assert st["model"] == "gemini-2.5-pro"
        assert st["effort"] == "high"
        assert st["agent"] == "coder"
        assert st["continue_latest"] is True
        assert st["project"] == "proj-alpha"
        assert st["remote_agent"] is True
        assert st["conversation_id"] and f'conversation_id="{st["conversation_id"]}"' in st["hint"]

        listed_done = mcp_server.list_tasks(limit=5, status="done")
        assert len(listed_done) == 1
        assert listed_done[0]["exit_code"] == 0
        assert listed_done[0]["elapsed_seconds"] is not None
        assert listed_done[0]["conversation_id"] == st["conversation_id"]

        caps = mcp_server.get_agy_capabilities()
        assert caps["worker_alive"] is True
        assert caps["agy_version"] == "agy 1.5.23-mock"
        assert any(m["id"] == "gemini-4-hydrogen-high" for m in caps["models"])
        assert "coder" in caps["agents"]
        assert caps["allow_skip_permissions"] is True
        for raw_key in ("models_raw", "agents_raw", "usage_raw"):
            assert raw_key not in caps
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_cli_doctor_json_output(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify `agy-bus doctor --json` emits valid JSON with expected health keys."""
    bus_dir = tmp_path / "bus_doctor"
    fake_home = tmp_path / "home"
    fake_home.mkdir()

    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("USERPROFILE", str(fake_home))
    monkeypatch.setattr(cli.worker, "_default_agy_bin", lambda: str(mock_agy))

    exit_code = cli._cmd_doctor(as_json=True)
    assert exit_code == 0

    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["agy_ok"] is True
    assert payload["agy_version"] == "agy 1.5.23-mock"
    assert payload["db_ok"] is True
    assert isinstance(payload["mcp_command"], str) and "agy-bus-mcp" in payload["mcp_command"]
    assert "skill_synced" not in payload


def test_init_db_idempotent_cache_and_reinit_on_delete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify init_db caches per process and cleanly re-initializes if bus.db is deleted."""
    bus_dir = tmp_path / "bus_cache"
    repo = tmp_path / "repo"
    repo.mkdir()

    calls = 0
    orig_migrate = db._migrate_schema

    def _counting_migrate(conn):  # type: ignore[no-untyped-def]
        nonlocal calls
        calls += 1
        return orig_migrate(conn)

    monkeypatch.setattr(db, "_migrate_schema", _counting_migrate)

    db_path = db.init_db(bus_dir)
    assert calls == 1

    # Repeated calls and hot-path queries should hit the in-process cache
    db.init_db(bus_dir)
    db.list_tasks(limit=5, bus_dir=bus_dir)
    db.claim_next_task(bus_dir=bus_dir)
    assert calls == 1

    # If the DB file is removed externally, init_db must transparently recreate it
    db_path.unlink()
    db.enqueue_task(prompt="after recreate", cwd=str(repo), bus_dir=bus_dir)
    assert calls == 2
    assert len(db.list_tasks(limit=5, bus_dir=bus_dir)) == 1


def test_stream_json_command_and_trailing_metadata_event() -> None:
    """Verify worker requests stream-json and ignores trailing stats-only NDJSON events."""
    from agy_bus.worker import build_agy_command

    cmd = build_agy_command({"prompt": "hi", "mode": "plan", "use_sandbox": True}, "agy")
    assert "--output-format" in cmd and cmd[cmd.index("--output-format") + 1] == "stream-json"

    ndjson = "\n".join([
        json.dumps({"type": "init", "conversation_id": "conv-stream-42"}),
        json.dumps({"type": "message", "text": "Real assistant summary"}),
        json.dumps({"type": "done", "stats": {"tokens": 123}}),
    ])
    conv_id, summary = parse_agy_output(ndjson, "")
    assert conv_id == "conv-stream-42"
    assert summary == "Real assistant summary"


def test_plan_mode_skips_disable_slash_commands() -> None:
    """agy implements plan mode via slash expansion; the flag must not be sent in plan mode."""
    plan_cmd = build_agy_command(
        {"prompt": "review /src/app.py", "mode": "plan", "use_sandbox": True, "disable_slash_commands": True},
        "agy",
    )
    assert "--mode" in plan_cmd and "plan" in plan_cmd
    assert "--disable-slash-commands" not in plan_cmd

    edit_cmd = build_agy_command(
        {
            "prompt": "review /src/app.py",
            "mode": "accept-edits",
            "use_sandbox": True,
            "disable_slash_commands": True,
        },
        "agy",
    )
    assert "--disable-slash-commands" in edit_cmd


def test_parse_run_stats_prefers_step_usage_over_cumulative_result() -> None:
    stdout = "\n".join([
        json.dumps({"event": "init", "conversation_id": "conv-stats-1"}),
        json.dumps({
            "event": "step_update",
            "step_update": {
                "state": "DONE",
                "usage": {"input_tokens": 10, "output_tokens": 5, "cache_read_tokens": 3, "total_tokens": 18},
            },
        }),
        json.dumps({
            "event": "result",
            "result": {
                "status": "SUCCESS",
                "text": "Stats summary",
                "usage": {"input_tokens": 100, "output_tokens": 50, "cache_read_tokens": 20, "total_tokens": 170},
                "denied_actions": [{"action": "Write"}, {"action": "Write"}],
            },
        }),
    ])
    usage, denied = parse_run_stats(stdout)
    assert usage == {"input_tokens": 10, "output_tokens": 5, "cache_read_tokens": 3, "total_tokens": 18}
    assert denied == ["Write", "Write"]
    rendered = format_stream_line(stdout.splitlines()[-1])
    assert "denied_actions=Write" in rendered


def test_token_usage_and_denied_actions_in_task_status(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus_stats"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    enq = mcp_server.enqueue_task(prompt="fmt=stream_stats", cwd=str(repo), preset="code")
    assert enq["mode"] == "accept-edits"

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            task_timeout=10,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(bus_dir, [enq["task_id"]], {"done", "failed"})
        final = res[enq["task_id"]]
        assert final["status"] == "done"
        assert final["token_usage"] == {
            "input_tokens": 10,
            "output_tokens": 5,
            "cache_read_tokens": 3,
            "total_tokens": 18,
        }
        assert final["denied_actions"] == ["Write"]
        assert "WARNING" in (final["summary"] or "")
        assert "Write" in (final["summary"] or "")

        st = asyncio.run(mcp_server.get_task_status(enq["task_id"]))
        assert st["token_usage"] == final["token_usage"]
        assert st["denied_actions"] == ["Write"]
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_migrate_existing_db_adds_token_usage_columns(tmp_path: Path) -> None:
    """Opening a pre-existing bus.db without the new columns must migrate safely."""
    import sqlite3

    bus_dir = tmp_path / "bus_legacy"
    bus_dir.mkdir()
    (bus_dir / "logs").mkdir()
    db_path = bus_dir / "bus.db"
    conn = sqlite3.connect(str(db_path))
    try:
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
        conn.commit()
    finally:
        conn.close()

    repo = tmp_path / "repo"
    repo.mkdir()
    enq = db.enqueue_task(prompt="legacy migrate", cwd=str(repo), bus_dir=bus_dir)
    db.complete_task(
        enq["task_id"],
        "done",
        0,
        "ok",
        token_usage={"input_tokens": 1, "output_tokens": 2, "cache_read_tokens": 0, "total_tokens": 3},
        denied_actions=["Shell"],
        bus_dir=bus_dir,
    )
    got = db.get_task(enq["task_id"], bus_dir=bus_dir)
    assert got is not None
    assert got["token_usage"]["total_tokens"] == 3
    assert got["denied_actions"] == ["Shell"]


def test_default_gemini_model_and_quota_warnings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus_caps"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)
    db.write_capabilities(
        {
            "heartbeat_at": db.utc_now_iso(),
            "models": [
                {"id": "claude-opus", "label": "Claude"},
                {"id": "gemini-pro-orchestrator-neon", "label": "Orchestrator"},
                {"id": "gemini-4-hydrogen-high", "label": "Hydrogen High"},
                {"id": "gemini-4-hydrogen-medium", "label": "Hydrogen Medium"},
            ],
            "usage": [
                {"group": "Gemini Models", "metric": "Weekly Limit Remaining", "remaining": "18%", "reset_at": "2026-12-08T11:14:52Z"},
                {"group": "Gemini Models", "metric": "Five Hour Limit Remaining", "remaining": "98%"},
            ],
        },
        bus_dir=bus_dir,
    )

    assert mcp_server._select_default_gemini_model() == "gemini-4-hydrogen-medium"
    enq = mcp_server.enqueue_task(prompt="hello", cwd=str(repo))
    assert enq["model"] == "gemini-4-hydrogen-medium"

    explicit = mcp_server.enqueue_task(prompt="hello", cwd=str(repo), model="gemini-4-hydrogen-high")
    assert explicit["model"] == "gemini-4-hydrogen-high"
    assert "effort" not in explicit  # tier suffix still suppresses preset effort

    caps = mcp_server.get_agy_capabilities()
    assert caps["quota_low"] is True
    assert any("18%" in w for w in caps["quota_warnings"])
    assert all("98%" not in w for w in caps["quota_warnings"])


def test_importing_mcp_server_does_not_write_live_log(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus_import_log"
    env = os.environ.copy()
    env["AGY_BUS_DIR"] = str(bus_dir)
    proc = subprocess.run(
        [sys.executable, "-c", "from agy_bus import mcp_server"],
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0
    assert not (bus_dir / "logs" / "mcp_server.log").exists()

    mcp_server._configure_logging(attach_file=False)
    assert not (bus_dir / "logs" / "mcp_server.log").exists()
    # Point get_logs_dir at this tmp bus via env already set for this process? The current
    # process may have a different AGY_BUS_DIR. Configure via a child that calls main's hook.
    monkey_env = env.copy()
    script = (
        "from agy_bus import mcp_server; "
        "mcp_server._configure_logging(attach_file=True)"
    )
    subprocess.run([sys.executable, "-c", script], env=monkey_env, check=True)
    assert (bus_dir / "logs" / "mcp_server.log").is_file()


def test_run_host_command_and_disable_guard(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from agy_bus.worker import build_shell_command

    bus_dir = tmp_path / "bus_shell"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    monkeypatch.delenv("AGY_ALLOW_HOST_COMMANDS", raising=False)
    assert WorkerConfig.from_env().allow_host_commands is True
    monkeypatch.setenv("AGY_ALLOW_HOST_COMMANDS", "0")
    assert WorkerConfig.from_env().allow_host_commands is False

    with pytest.raises(PermissionError, match="AGY_ALLOW_HOST_COMMANDS"):
        build_shell_command({"prompt": "echo hi"}, allow_host_commands=False)

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            task_timeout=10,
            notify=False,
            allow_host_commands=True,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        ok_res = asyncio.run(
            mcp_server.run_host_command(
                command="echo host-ok-123",
                cwd=str(repo),
                wait_seconds=5,
            )
        )
        assert ok_res["status"] == "done"
        assert ok_res["exit_code"] == 0
        assert ok_res["kind"] == "shell"
        assert "host-ok-123" in ok_res["summary"]
        page = asyncio.run(mcp_server.read_task_output(ok_res["task_id"]))
        assert page["content"] == "1:0 host-ok-123\n"
        assert "token_usage" not in ok_res
        assert "conversation_id" not in ok_res

        fail_res = asyncio.run(
            mcp_server.run_host_command(
                command="echo boom >&2 && exit 3",
                cwd=str(repo),
                wait_seconds=5,
            )
        )
        assert fail_res["status"] == "failed"
        assert fail_res["exit_code"] == 3
        assert "boom" in fail_res["summary"]

        long_res = asyncio.run(mcp_server.run_host_command(
            "printf '%02000d\\n# tests 20\\n# pass 18\\n# fail 2\\nnot ok 5 - example\\n"
            "AssertionError: missing\\n%02000d' 0 0; exit 7", str(repo), wait_seconds=5,
        ))
        summary = long_res["summary"]
        assert long_res["exit_code"] == 7 and summary.startswith("Command exited with code 7.")
        assert len(summary) <= 1500
        for token in ("# fail 2", "not ok 5", "AssertionError: missing", "read_task_output"):
            assert token in summary
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_completion_wakes_full_worker(tmp_path: Path, mock_agy: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AGY_BUS_DIR", str(tmp_path))
    db.init_db()
    worker = AgyBusWorker(WorkerConfig(
        bus_dir=tmp_path, agy_bin=str(mock_agy), poll_interval=30, max_workers=1, notify=False,
    ))
    first, second = [db.enqueue_task(prompt=cmd, cwd=str(tmp_path), kind="shell")["task_id"]
                     for cmd in ("sleep 0.3", "printf done")]
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        result = asyncio.run(mcp_server.get_task_status(second, wait_seconds=5))
        assert result["summary"] == "done"
        assert db.get_task(first)["updated_at"] <= result["started_at"]
    finally:
        worker.stop()
        thread.join(timeout=2)
    assert not thread.is_alive()


def test_output_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AGY_BUS_DIR", str(tmp_path))
    db.init_db()
    task = db.enqueue_task(prompt="example", cwd=str(tmp_path), kind="shell")
    tid = task["task_id"]
    path = Path(task["log_path"])

    def read(**kwargs):
        return asyncio.run(mcp_server.read_task_output(tid, max_chars=256, **kwargs))

    assert asyncio.run(mcp_server.read_task_output("missing_task"))["error"] == "task_not_found"
    assert read()["error"] == "log_not_ready"
    header = f"=== agy-bus task: {tid} ===\ncommand: private\n--- STREAM OUTPUT ---\n"
    nested_footer = "\n--- RESULT ---\nfinished_at: 2026-12-19T00:00:00Z\nstatus: done\nexit_code: 0\n"
    body = "开始\n--- RESULT ---\nmatch\nmatch again\nend\n" + "汉字" * 400 + "needle [a-z].*\n"
    path.write_text(header + body + "partial", encoding="utf-8")

    # Search with overlapping context merge & nested separator preservation
    assert read(search="match", context_lines=1)["content"] == (
        "2:0 --- RESULT ---\n3:0 match\n4:0 match again\n5:0 end\n"
    )
    # Case-sensitive literal search (regex metacharacters treated literally) & long-line omission marker
    hit = read(search="needle [a-z].*", context_lines=0)
    assert "needle [a-z].*" in hit["content"]
    assert "...[omitted " in hit["content"]
    assert read(search="NEEDLE")["content"] == ""
    assert "next_cursor" not in read(search="NEEDLE")

    # Cursor validation and frozen live snapshot across appended lines
    page = read(start_line=6)
    assert read(cursor=page["next_cursor"])["error"] == "invalid_cursor"
    assert read(start_line=6, cursor="bad:cursor")["error"] == "invalid_cursor"
    with path.open("a", encoding="utf-8") as fh:
        fh.write(" complete\n")
    chunks = []
    while True:
        assert len(page["content"]) <= 256
        chunks.append(page["content"].split(" ", 1)[1])
        if not page["has_more"]:
            break
        page = read(start_line=6, cursor=page["next_cursor"])
    assert "".join(chunks) == "汉字" * 400 + "needle [a-z].*\n"
    assert read(start_line=7)["content"] == "7:0 partial complete\n"

    # Nested footer inside a live task must NOT be stripped
    with path.open("a", encoding="utf-8") as fh:
        fh.write(nested_footer)
    assert "--- RESULT ---" in read(start_line=8)["content"]

    # Terminal task strips only the real trailing Worker footer and keeps no-newline final line
    db.complete_task(tid, "done", 0, "ok", bus_dir=tmp_path)
    path.write_text(header + "line1\nno-newline" + nested_footer, encoding="utf-8")
    final_page = read()
    assert final_page["live"] is False
    assert final_page["content"] == "1:0 line1\n2:0 no-newline"
    assert final_page["has_more"] is False

    # Parameter validation
    for bad in (
        {"start_line": 0},
        {"start_line": 3, "end_line": 2},
        {"end_line": -1},
        {"search": "a\nb"},
        {"search": "x" * 257},
        {"context_lines": -1},
        {"context_lines": 11},
        {"max_chars": 100},
        {"max_chars": 9000},
    ):
        assert asyncio.run(mcp_server.read_task_output(tid, **bad))["error"] == "invalid_parameters"
    assert asyncio.run(mcp_server.read_task_output(""))["error"] == "invalid_parameters"

    # Concurrent reads do not add tasks
    async def _concurrent_reads():
        return await asyncio.gather(
            mcp_server.read_task_output(tid, start_line=1, end_line=1),
            mcp_server.read_task_output(tid, start_line=2, end_line=2),
        )

    c1, c2 = asyncio.run(_concurrent_reads())
    assert c1["content"] == "1:0 line1\n" and c2["content"] == "2:0 no-newline"
    assert len(db.list_tasks()) == 1

    # Symlink and deleted file rejection
    moved = path.rename(tmp_path / "moved")
    path.symlink_to(moved)
    assert read()["error"] == "log_unavailable"
    path.unlink()
    assert read()["error"] == "log_unavailable"


def test_read_output_scan_budget_and_shell_summary_edges(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from agy_bus import output

    monkeypatch.setenv("AGY_BUS_DIR", str(tmp_path))
    db.init_db()
    task = db.enqueue_task(prompt="scan", cwd=str(tmp_path), kind="shell")
    tid = task["task_id"]
    db.complete_task(tid, "done", 0, "ok", bus_dir=tmp_path)
    path = Path(task["log_path"])
    header = f"=== agy-bus task: {tid} ===\ncommand: scan\n--- STREAM OUTPUT ---\n"
    path.write_text(header + ("alpha line\n" * 60) + "TARGET_HIT\n", encoding="utf-8")

    # Force a small scan budget to verify empty scan pages return next_cursor instead of false miss
    monkeypatch.setattr(output, "SCAN_BYTES", 200)
    page = output.read_output(tid, 1, 0, "TARGET_HIT", 0, 500, "")
    assert page["content"] == "" and page["has_more"] is True and "next_cursor" in page
    seen_hit = False
    for _ in range(20):
        page = output.read_output(tid, 1, 0, "TARGET_HIT", 0, 500, page["next_cursor"])
        if "TARGET_HIT" in page["content"]:
            seen_hit = True
            break
        if not page["has_more"]:
            break
    assert seen_hit

    # Multi-round Node test / TAP counts must be grouped as separate blocks and never summed
    multi = (
        "\x1b[32mℹ tests 10\x1b[0m\nℹ pass 10\nℹ fail 0\n"
        + ("filler line\n" * 200)
        + "ℹ tests 20\nℹ pass 18\nℹ fail 2\n"
        "test at src/app.test.js:42:3\n✖ handles timeout\n✖ retries once\n"
        "AssertionError: expected 200\n"
    )
    summary = output.shell_summary(multi, "Command exited with code 1.", 1500)
    assert len(summary) <= 1500
    assert summary.startswith("Command exited with code 1.")
    assert "[block 1]" in summary and "[block 2]" in summary
    assert "ℹ tests 10" in summary and "ℹ tests 20" in summary and "ℹ fail 2" in summary
    assert "30" not in summary.split("\n")[2]  # never summed 10+20
    assert "test at src/app.test.js:42:3" in summary
    assert "read_task_output" in summary

    # Pathological huge single line & tight max_chars must never exceed max_chars
    single_line = "X" * 5000
    capped = output.shell_summary(single_line, "Command exited with code 2.", 300)
    assert len(capped) <= 300
    assert capped.startswith("Command exited with code 2.")


def test_adaptive_poll_delay_tiers(tmp_path: Path, mock_agy: Path) -> None:
    worker = AgyBusWorker(WorkerConfig(
        bus_dir=tmp_path, agy_bin=str(mock_agy), poll_interval=1.5, max_workers=2, notify=False,
    ))
    now = time.monotonic()
    # Idle / no activity yet -> max poll_interval
    assert worker._poll_delay() == 1.5
    worker._last_activity = now - 1.0
    assert worker._poll_delay() == 0.1
    worker._last_activity = now - 10.0
    assert worker._poll_delay() == 0.2
    worker._last_activity = now - 60.0
    assert worker._poll_delay() == 0.5
    worker._last_activity = now - 360.0
    assert worker._poll_delay() == 1.5

    # Respects shorter configured AGY_POLL_INTERVAL
    fast = AgyBusWorker(WorkerConfig(
        bus_dir=tmp_path, agy_bin=str(mock_agy), poll_interval=0.15, max_workers=2, notify=False,
    ))
    fast._last_activity = now - 10.0
    assert fast._poll_delay() == 0.15


def test_version_matches_pyproject() -> None:
    import tomllib

    root = Path(__file__).resolve().parents[1]
    data = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    assert package_version == data["project"]["version"]
    assert package_version == "0.3.0"
