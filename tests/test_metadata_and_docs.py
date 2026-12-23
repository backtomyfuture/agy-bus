"""Automated consistency tests for package metadata, docs, SVG diagram, CI, and Dependabot."""

from __future__ import annotations

import asyncio
import json
import os
import re
import tomllib
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

try:
    import yaml  # type: ignore[import-untyped]
except ImportError:
    yaml = None

from agy_bus import __version__, db, mcp_server, output

REPO_ROOT = Path(__file__).resolve().parents[1]
DOC_FILES = (
    REPO_ROOT / "README.md",
    REPO_ROOT / "README.zh-CN.md",
    REPO_ROOT / "docs" / "workflow.md",
    REPO_ROOT / "SECURITY.md",
    REPO_ROOT / "CONTRIBUTING.md",
)
JSON_BLOCK_RE = re.compile(r"```json\s*\n(.*?)\n```", re.DOTALL)
FENCED_CODE_RE = re.compile(r"```.*?```", re.DOTALL)
INLINE_CODE_RE = re.compile(r"`[^`\n]+`")
HEADING_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*$", re.MULTILINE)
HTML_IMG_SRC_RE = re.compile(r'<img\b[^>]*\bsrc\s*=\s*["\']([^"\']+)["\']', re.IGNORECASE)
PAREN_TARGET_RE = re.compile(r"\]\(([^)\s]+)(?:\s+[\"'][^\"']*[\"'])?\)")
TASK_ID_SEC_RE = re.compile(r"^task_(\d{10})_[0-9a-f]{8}$")
SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")
ANNO_PAIR_RE = re.compile(r"(readOnly|destructive|idempotent|openWorld)\s*=\s*(true|false)")
TOOL_ROW_RE = re.compile(r"^\|\s*`([a-z_]+)`\s*\|[^|]*\|([^|]*)\|", re.MULTILINE)
IMPORTANT_BLOCK_RE = re.compile(r">\s*\[!IMPORTANT\](?:\n>.*)*")


def _extract_json_blocks(markdown_text: str) -> list[dict[str, Any]]:
    blocks: list[dict[str, Any]] = []
    for raw in JSON_BLOCK_RE.findall(markdown_text):
        parsed = json.loads(raw)
        assert isinstance(parsed, dict), f"Expected JSON object in doc example, got {type(parsed).__name__}"
        blocks.append(parsed)
    return blocks


def _strip_code(markdown_text: str) -> str:
    return FENCED_CODE_RE.sub("", markdown_text)


def _gfm_slugify(raw_heading: str) -> str:
    # Remove inline markdown links while preserving link text, then strip backticks/formatting.
    text = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", raw_heading)
    text = text.replace("`", "")
    text = text.strip().lower()
    out: list[str] = []
    for ch in text:
        if ch == " " or ch == "-":
            out.append("-")
        elif ch == "_" or ch.isalnum():
            out.append(ch)
        # Other punctuation (e.g. '&', '.', '?', '·', '→', '？') is dropped without collapsing spaces.
    return "".join(out)


def _heading_slugs(markdown_text: str) -> set[str]:
    stripped = _strip_code(markdown_text)
    slugs: set[str] = set()
    counts: dict[str, int] = {}
    for _hashes, title in HEADING_RE.findall(stripped):
        base = _gfm_slugify(title)
        if not base:
            continue
        idx = counts.get(base, 0)
        counts[base] = idx + 1
        slug = base if idx == 0 else f"{base}-{idx}"
        slugs.add(slug)
    return slugs


def _parse_tool_annotations_table(markdown_text: str) -> dict[str, dict[str, bool]]:
    parsed: dict[str, dict[str, bool]] = {}
    for tool_name, anno_cell in TOOL_ROW_RE.findall(markdown_text):
        pairs = {k: (v == "true") for k, v in ANNO_PAIR_RE.findall(anno_cell)}
        if pairs:
            parsed[tool_name] = pairs
    return parsed


def _check_yaml_no_tabs_and_basic_indent(text: str, path: Path) -> None:
    for lineno, line in enumerate(text.splitlines(), start=1):
        if "\t" in line:
            raise AssertionError(f"Tab character found in YAML file {path.name}:{lineno}")
        stripped = line.lstrip(" ")
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(line) - len(stripped)
        if indent % 2 != 0:
            raise AssertionError(f"Odd indentation ({indent}) in YAML file {path.name}:{lineno}")


def test_version_consistency_across_repo() -> None:
    pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] == __version__ == "2.1.0"
    dev_deps = " ".join(pyproject["dependency-groups"]["dev"])
    lint_deps = " ".join(pyproject["dependency-groups"]["lint"])
    assert "ruff" not in dev_deps, "ruff must stay in the optional lint group, not dev"
    assert "ruff" in lint_deps
    assert "pyyaml" in lint_deps

    server_meta = json.loads((REPO_ROOT / "server.json").read_text(encoding="utf-8"))
    assert server_meta["version"] == __version__

    readme_en = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    readme_zh = (REPO_ROOT / "README.zh-CN.md").read_text(encoding="utf-8")
    assert f"Version-v{__version__}-" in readme_en
    assert f"Version-v{__version__}-" in readme_zh
    assert f"agy-bus v{__version__} Architecture Diagram" in readme_en
    assert f"agy-bus v{__version__}" in readme_zh
    assert "Version-v2.0.2-" not in readme_en
    assert "Version-v2.0.2-" not in readme_zh
    assert "Version-v2.0.1-" not in readme_en
    assert "Version-v2.0.1-" not in readme_zh

    svg_text = (REPO_ROOT / "assets" / "architecture.svg").read_text(encoding="utf-8")
    assert f"v{__version__}" in svg_text
    assert "v2.0.2" not in svg_text
    assert "v2.0.1" not in svg_text

    changelog = (REPO_ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    assert f"## [{__version__}] - " in changelog


def test_server_json_schema_and_pypi_package() -> None:
    data = json.loads((REPO_ROOT / "server.json").read_text(encoding="utf-8"))
    for key in ("$schema", "name", "description", "version", "websiteUrl", "repository"):
        assert key in data and data[key], f"Missing required server.json key: {key}"
    package = data["packages"][0]
    assert package["registryType"] == "pypi"
    assert package["identifier"] == "agy-bus" and package["version"] == __version__
    assert package["packageArguments"] == [{"type": "positional", "value": "mcp"}]
    assert f"mcp-name: {data['name']}" in (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    assert isinstance(data["repository"], dict)
    assert data["repository"].get("source") == "github"
    assert data["repository"].get("url", "").startswith("https://github.com/")


def test_architecture_svg_valid_xml_and_layout_bounds() -> None:
    svg_path = REPO_ROOT / "assets" / "architecture.svg"
    svg_text = svg_path.read_text(encoding="utf-8")
    root = ET.fromstring(svg_text)
    assert root.tag.endswith("svg")
    assert f"v{__version__}" in svg_text
    assert "~4 KB" in svg_text
    assert "3.9 KB" not in svg_text
    assert "20s timeout safe · Git/GitHub friendly" in svg_text
    # Ensure host banner badge rect is wide enough for the full label text.
    rects = [el for el in root.iter() if el.tag.endswith("rect") and el.attrib.get("x") == "754" and el.attrib.get("y") == "81"]
    assert len(rects) == 1
    assert float(rects[0].attrib["width"]) >= 310.0


def test_readme_tool_annotations_match_runtime() -> None:
    tools = asyncio.run(mcp_server.mcp.list_tools())
    expected: dict[str, dict[str, bool]] = {}
    for tool in tools:
        assert tool.annotations is not None
        expected[tool.name] = {
            "readOnly": bool(tool.annotations.readOnlyHint),
            "destructive": bool(tool.annotations.destructiveHint),
            "idempotent": bool(tool.annotations.idempotentHint),
            "openWorld": bool(tool.annotations.openWorldHint),
        }
    for filename in ("README.md", "README.zh-CN.md"):
        text = (REPO_ROOT / filename).read_text(encoding="utf-8")
        documented = _parse_tool_annotations_table(text)
        assert set(documented.keys()) == set(expected.keys()), f"Tool mismatch in {filename}: {documented.keys()}"
        for name, exp_flags in expected.items():
            assert documented[name] == exp_flags, f"Annotation mismatch for {name} in {filename}: {documented[name]} != {exp_flags}"


def test_readme_json_examples_match_real_runtime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = tmp_path / "bus"
    work_dir = tmp_path / "proj"
    work_dir.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    # Real host_state.json -> real _get_host_info_sync response
    now_iso = db.utc_now_iso()
    db.write_host_state(
        {
            "worker_pid": os.getpid(),
            "worker_version": __version__,
            "heartbeat_at": now_iso,
            "shell": "/bin/zsh",
            "env_source": "login_shell",
            "env_degraded": False,
            "env_degraded_reason": None,
            "env_refreshed_at": now_iso,
            "active_tasks": 0,
            "default_task_timeout": 120,
            "queue_ttl": 300,
            "allow_host_commands": True,
            "degraded": False,
            "pending_completions": 0,
            "path": os.environ.get("PATH", "/usr/bin:/bin"),
        },
        bus_dir=bus_dir,
    )
    real_host_info, host_is_error = mcp_server._get_host_info_sync("", False)
    assert host_is_error is False

    # Real request_id_conflict raised by db.enqueue_command
    first_task, dedup = db.enqueue_command(
        command="echo first",
        cwd=str(work_dir),
        timeout_seconds=120,
        request_id="deploy-step-1",
        bus_dir=bus_dir,
    )
    assert dedup is False
    with pytest.raises(db.RequestIdConflictError) as conflict_exc_info:
        db.enqueue_command(
            command="echo second",
            cwd=str(work_dir),
            timeout_seconds=120,
            request_id="deploy-step-1",
            bus_dir=bus_dir,
        )
    conflict_err = conflict_exc_info.value

    # Real capped + truncated failed task via BoundedLogWriter + get_task_status
    capped_dir = tmp_path / "capped_proj"
    capped_dir.mkdir()
    capped_task, _ = db.enqueue_command(
        command="pytest",
        cwd=str(capped_dir),
        timeout_seconds=120,
        workspace_key=str(capped_dir),
        bus_dir=bus_dir,
    )
    capped_tid = capped_task["task_id"]
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == capped_tid
    log_path = db.derive_log_path(capped_tid, bus_dir)
    writer = output.BoundedLogWriter(
        task_id=capped_tid,
        log_path=log_path,
        cwd=str(capped_dir),
        workspace_key=str(capped_dir),
        command="pytest",
        max_log_bytes=2048,
    )
    for i in range(1, 200):
        line = "AssertionError: expected 200 got 500\n" if i == 12 else f"line {i}: verbose output padding padding\n"
        writer.write_bytes(line.encode("utf-8"))
    writer.finalize(status="failed", exit_code=1)
    summary, truncated, evidence = writer.build_summary("failed", 1, reason="Command exited with code 1.")
    assert truncated is True and writer.log_capped is True
    assert evidence is not None and isinstance(evidence.get("next_read"), dict)
    persist_state = db.complete_task(
        capped_tid,
        status="failed",
        exit_code=1,
        summary=summary,
        output_lines=writer.output_lines,
        log_bytes=writer.log_bytes,
        log_capped=writer.log_capped,
        readable_lines=writer.persisted_lines(),
        truncated=truncated,
        evidence=evidence,
        bus_dir=bus_dir,
    )
    assert persist_state == "committed"
    real_status_res = asyncio.run(mcp_server.get_task_status(task_id=capped_tid, wait_seconds=0))
    assert real_status_res.isError is False
    real_status = json.loads(real_status_res.content[0].text)

    for filename in ("README.md", "README.zh-CN.md"):
        text = (REPO_ROOT / filename).read_text(encoding="utf-8")
        assert "3.9 KB" not in text
        assert "login_probe" not in text
        assert "zero deadlock" not in text.lower()
        assert "零死锁" not in text
        assert "immune to macos" not in text.lower()
        assert "免疫 macos" not in text.lower()
        assert "Real structured response examples" not in text
        assert "真实结构化返回示例" not in text

        blocks = _extract_json_blocks(text)
        assert len(blocks) == 3, f"Expected 3 JSON examples in {filename}, found {len(blocks)}"
        run_ex, conflict_ex, host_ex = blocks

        # 1. Truncated & capped run_host_command failure matches real get_task_status keys/markers
        assert set(run_ex.keys()) == set(real_status.keys()), (
            f"run_host_command example keys drift in {filename}: "
            f"{set(run_ex.keys()) ^ set(real_status.keys())}"
        )
        m = TASK_ID_SEC_RE.fullmatch(run_ex["task_id"])
        assert m is not None, run_ex["task_id"]
        started_ts = int(datetime.fromisoformat(run_ex["started_at"]).astimezone(timezone.utc).timestamp())
        assert int(m.group(1)) == started_ts, (
            f"task_id epoch {m.group(1)} does not match started_at epoch {started_ts} in {filename}"
        )
        assert run_ex["log_capped"] is True
        assert run_ex["truncated"] is True
        for marker in ("[log capped at ", "[lines ", "...[truncated; use read_task_output]"):
            assert marker in real_status["summary"]
            assert marker in run_ex["summary"], f"Missing {marker!r} in {filename}"
        assert set(run_ex["next_read"].keys()) == set(real_status["next_read"].keys())
        assert run_ex["next_read"]["task_id"] == run_ex["task_id"]
        assert run_ex["next_read"]["end_line"] <= run_ex["readable_lines"]
        expected_hint = (
            f"Call read_task_output(task_id='{run_ex['task_id']}', "
            f"start_line={run_ex['next_read']['start_line']}, end_line={run_ex['next_read']['end_line']})."
        )
        assert run_ex["hint"] == expected_hint

        # 2. request_id_conflict matches real RequestIdConflictError template
        assert set(conflict_ex.keys()) == {"error", "existing_task_id", "message"}
        assert conflict_ex["error"] == "request_id_conflict"
        assert TASK_ID_SEC_RE.fullmatch(conflict_ex["existing_task_id"])
        norm_real_msg = str(conflict_err).replace(first_task["task_id"], "<TASK_ID>")
        norm_doc_msg = conflict_ex["message"].replace(conflict_ex["existing_task_id"], "<TASK_ID>")
        assert norm_doc_msg == norm_real_msg, f"Conflict message drift in {filename}: {norm_doc_msg!r} != {norm_real_msg!r}"

        # 3. get_host_info matches real _get_host_info_sync keys exactly
        assert set(host_ex.keys()) == set(real_host_info.keys()), (
            f"get_host_info example keys drift in {filename}: "
            f"{set(host_ex.keys()) ^ set(real_host_info.keys())}"
        )
        assert host_ex["bridge_version"] == __version__
        assert host_ex["worker_version"] == __version__
        assert host_ex["env_source"] == "login_shell"
        assert host_ex["allow_host_commands"] is True
        assert "env_degraded" not in host_ex
        assert "degraded" not in host_ex
        assert "pending_completions" not in host_ex


def test_upfront_security_disclosure_before_install_curl() -> None:
    checks = {
        "README.md": ("Connected Folders", "secrets", "AGY_BUS_DIR", "destructiveHint"),
        "README.zh-CN.md": ("Connected Folders", "密钥", "AGY_BUS_DIR", "destructiveHint"),
    }
    for filename, keywords in checks.items():
        text = (REPO_ROOT / filename).read_text(encoding="utf-8")
        curl_pos = text.find("curl -fsSL")
        assert curl_pos > 0, f"Missing curl install command in {filename}"
        prefix = text[:curl_pos]
        matches = list(IMPORTANT_BLOCK_RE.finditer(prefix))
        assert matches, f"Missing > [!IMPORTANT] disclosure block before curl command in {filename}"
        disclosure = matches[-1].group(0)
        for kw in keywords:
            assert kw in disclosure, f"Upfront disclosure in {filename} missing {kw!r}"


def test_local_links_images_and_anchors_exist() -> None:
    doc_slugs = {doc: _heading_slugs(doc.read_text(encoding="utf-8")) for doc in DOC_FILES}
    for doc_path in DOC_FILES:
        stripped = _strip_code(doc_path.read_text(encoding="utf-8"))
        # Check HTML <img src="..."> targets.
        for src in HTML_IMG_SRC_RE.findall(stripped):
            target = src.strip()
            if not target or SCHEME_RE.match(target):
                continue
            resolved = (doc_path.parent / target.split("#", 1)[0]).resolve()
            assert resolved.exists(), f"Broken HTML img src in {doc_path.name}: {src} -> {resolved}"

        # Strip inline code before scanning Markdown link/image targets (captures nested badge links too).
        no_inline = INLINE_CODE_RE.sub("", stripped)
        for raw_target in PAREN_TARGET_RE.findall(no_inline):
            target = raw_target.strip()
            if not target or SCHEME_RE.match(target):
                continue
            if target.startswith("#"):
                anchor = target[1:].lower()
                assert anchor in doc_slugs[doc_path], (
                    f"Broken intra-doc anchor in {doc_path.name}: {target!r}; "
                    f"available={sorted(doc_slugs[doc_path])}"
                )
                continue
            rel_part, _, frag = target.partition("#")
            resolved = (doc_path.parent / rel_part).resolve()
            assert resolved.exists(), f"Broken relative link in {doc_path.name}: {raw_target} -> {resolved}"
            if frag and resolved in doc_slugs:
                assert frag.lower() in doc_slugs[resolved], (
                    f"Broken cross-doc anchor in {doc_path.name}: {raw_target!r}"
                )


def test_ci_and_dependabot_structure() -> None:
    ci_path = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    dep_path = REPO_ROOT / ".github" / "dependabot.yml"
    ci_text = ci_path.read_text(encoding="utf-8")
    dep_text = dep_path.read_text(encoding="utf-8")

    _check_yaml_no_tabs_and_basic_indent(ci_text, ci_path)
    _check_yaml_no_tabs_and_basic_indent(dep_text, dep_path)

    if yaml is not None:
        ci = yaml.safe_load(ci_text)
        assert ci["permissions"]["contents"] == "read"
        test_job = ci["jobs"]["test"]
        matrix = test_job["strategy"]["matrix"]
        assert set(matrix["os"]) == {"macos-latest", "ubuntu-latest"}
        assert list(matrix["python-version"]) == ["3.11", "3.12", "3.13"]
        step_runs = "\n".join(str(step.get("run", "")) for step in test_job["steps"])
        for required in (
            "uv lock --check",
            "uv sync --frozen --group lint",
            "uv run --frozen --group lint python -m compileall -q src tests",
            "uv run --frozen --group lint ruff check src tests",
            "bash -n install.sh",
            "uv run --frozen --group lint pytest -v",
        ):
            assert required in step_runs, f"Missing {required!r} in ci.yml test steps"

        compat_job = ci["jobs"]["compat-deps"]
        includes = compat_job["strategy"]["matrix"]["include"]
        pairs = {(item["mcp_spec"], item["pydantic_spec"]) for item in includes}
        assert ("mcp==1.30.0", "pydantic==2.11.0") in pairs
        assert ("mcp>=1.30.0,<2.0.0", "pydantic>=2.11.0,<3.0.0") in pairs

        dep = yaml.safe_load(dep_text)
        assert dep["version"] == 2
        updates = {(u["package-ecosystem"], u["directory"], u["schedule"]["interval"]) for u in dep["updates"]}
        assert ("uv", "/", "weekly") in updates
        assert ("github-actions", "/", "weekly") in updates
    else:
        assert "permissions:" in ci_text
        assert "contents: read" in ci_text
        for required in (
            "macos-latest",
            "ubuntu-latest",
            '"3.11"',
            '"3.12"',
            '"3.13"',
            "uv lock --check",
            "uv sync --frozen --group lint",
            "uv run --frozen --group lint ruff check src tests",
            "uv run --frozen --group lint pytest -v",
            "bash -n install.sh",
            "compat-deps:",
            "mcp==1.30.0",
            "pydantic==2.11.0",
            "mcp>=1.30.0,<2.0.0",
            "pydantic>=2.11.0,<3.0.0",
        ):
            assert required in ci_text, f"Missing {required!r} in ci.yml"
        assert "version: 2" in dep_text
        assert "uv" in dep_text and "github-actions" in dep_text and "weekly" in dep_text
