"""Automated tests for agy-bus: SQLite WAL state, concurrency, mock agy worker, and stdio MCP."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from agy_bus import db, mcp_server
from agy_bus.worker import MAX_SUMMARY_CHARS, AgyBusWorker, WorkerConfig, parse_agy_output

MOCK_AGY_SCRIPT = r"""#!/usr/bin/env python3
import json
import os
import sys
import time
from pathlib import Path

args = sys.argv[1:]
if args == ["--version"]:
    print("agy 1.5.21-mock")
    sys.exit(0)
if args == ["models"]:
    print("gemini-2.5-pro\ngemini-2.5-flash")
    sys.exit(0)
if args == ["agents"]:
    print("default\ncoder\nreviewer")
    sys.exit(0)
if args == ["usage"]:
    print("quota: ok")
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
    print(json.dumps(payload))
elif fmt == "ndjson":
    print(json.dumps({"event": "start", "conversation_id": "conv-ndjson-002"}))
    print(json.dumps({"event": "progress", "message": "working..."}))
    print(json.dumps({"event": "final", "result": "NDJSON final summary"}))
elif fmt == "text":
    print("Plain text fallback output from mock agy")
elif fmt == "long":
    print(json.dumps({"conversation_id": "conv-long-003", "result": "A" * 3000}))
elif fmt == "stderr_fail":
    print("fatal mock error on stderr", file=sys.stderr)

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

    # Two tasks in repo_a (must serialize) + one task in repo_b (must run concurrently with repo_a)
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

    # Same cwd: a2 must start AFTER a1 ends
    assert records["a2"]["start"] >= records["a1"]["end"] - 0.01

    # Different cwd: a1 and b1 must overlap in time
    overlap_start = max(records["a1"]["start"], records["b1"]["start"])
    overlap_end = min(records["a1"]["end"], records["b1"]["end"])
    assert overlap_end > overlap_start


def test_timeout_and_nonzero_exit_marked_failed(tmp_path: Path, mock_agy: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "repo"
    repo.mkdir()

    t_timeout = db.enqueue_task(prompt="sleep=3 fmt=text", cwd=str(repo), bus_dir=bus_dir)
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


def test_cancel_task_and_recover_stale_tasks(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "repo"
    repo.mkdir()

    t1 = db.enqueue_task(prompt="pending task to cancel", cwd=str(repo), bus_dir=bus_dir)
    cancel_res = db.cancel_task(t1["task_id"], bus_dir=bus_dir)
    assert cancel_res["cancelled"] is True
    assert cancel_res["status"] == "cancelled"

    # Second cancel fails because it's no longer pending
    cancel_again = db.cancel_task(t1["task_id"], bus_dir=bus_dir)
    assert cancel_again["cancelled"] is False
    assert cancel_again["status"] == "cancelled"

    # Simulate a task left in 'running' state by a crashed worker
    t2 = db.enqueue_task(prompt="stale running task", cwd=str(repo), bus_dir=bus_dir)
    claimed = db.claim_next_task(busy_cwds=set(), bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == t2["task_id"]
    assert claimed["status"] == "running"

    # Cannot cancel a running task
    cancel_running = db.cancel_task(t2["task_id"], bus_dir=bus_dir)
    assert cancel_running["cancelled"] is False
    assert cancel_running["status"] == "running"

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

    # Write synthetic log file to verify include_log_tail toggle
    Path(enq["log_path"]).write_text("line1\nline2\nline3\n", encoding="utf-8")

    st_no_tail = mcp_server.get_task_status(enq["task_id"], include_log_tail=False)
    assert st_no_tail["found"] is True
    assert "log_tail" not in st_no_tail
    assert "hint" in st_no_tail

    st_tail = mcp_server.get_task_status(enq["task_id"], include_log_tail=True, tail_lines=2)
    assert st_tail["log_tail"] == "line2\nline3\n"

    listed = mcp_server.list_tasks(limit=5, status="pending")
    assert len(listed) == 1
    assert listed[0]["task_id"] == enq["task_id"]
    assert listed[0]["prompt_preview"] == "hello world task"

    cancelled = mcp_server.cancel_task(enq["task_id"])
    assert cancelled["cancelled"] is True


def test_parse_agy_output_plain_text_fallback() -> None:
    conv_id, summary = parse_agy_output("simple plain output", "")
    assert conv_id is None
    assert summary == "simple plain output"


def test_mcp_stdio_protocol_handshake(tmp_path: Path) -> None:
    """Verify stdio JSON-RPC initialize + tools/list returns all 5 tools with clean stdout."""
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
            "get_task_status",
            "list_tasks",
            "cancel_task",
            "get_agy_capabilities",
        }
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

    # Guard: skip_permissions must fail when Worker does not opt in
    with pytest.raises(PermissionError, match="AGY_ALLOW_SKIP_PERMISSIONS"):
        build_agy_command(task, str(mock_agy), allow_skip_permissions=False)

    # Allowed when Worker opts in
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

    # Mutual exclusivity check: conversation_id + continue_latest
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
        st = mcp_server.get_task_status(enq["task_id"], wait_seconds=5)
        assert st["status"] == "done"
        assert st["model"] == "gemini-2.5-pro"
        assert st["effort"] == "high"
        assert st["agent"] == "coder"
        assert st["continue_latest"] is True
        assert st["project"] == "proj-alpha"
        assert st["remote_agent"] is True

        caps = mcp_server.get_agy_capabilities()
        assert caps["worker_alive"] is True
        assert caps["agy_version"] == "agy 1.5.21-mock"
        assert "gemini-2.5-pro" in (caps["models_raw"] or "")
        assert "coder" in (caps["agents_raw"] or "")
        assert caps["allow_skip_permissions"] is True
    finally:
        worker.stop()
        thread.join(timeout=5)
