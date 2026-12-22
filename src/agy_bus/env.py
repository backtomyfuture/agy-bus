"""Three-tier deterministic host environment, workspace root, and path guard utilities."""

from __future__ import annotations

import logging
import os
import select
import shutil
import signal
import stat
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Mapping, Sequence

logger = logging.getLogger("agy_bus.env")

DEFAULT_BASE_PATH: tuple[str, ...] = (
    "/opt/homebrew/bin",
    "/opt/homebrew/sbin",
    "/usr/local/bin",
    "/usr/local/sbin",
    str(Path.home() / ".local/bin"),
    str(Path.home() / ".bun/bin"),
    str(Path.home() / ".cargo/bin"),
    "/usr/bin",
    "/bin",
    "/usr/sbin",
    "/sbin",
)

SYSTEM_PATH_DIRS: frozenset[str] = frozenset({"/usr/bin", "/bin", "/usr/sbin", "/sbin"})

POLLUTING_ENV_VARS: tuple[str, ...] = ("BASH_ENV", "ENV", "CDPATH", "PROMPT_COMMAND")

ENV_WHITELIST: tuple[str, ...] = (
    "PATH",
    "HOMEBREW_PREFIX",
    "HOMEBREW_CELLAR",
    "HOMEBREW_REPOSITORY",
    "BUN_INSTALL",
    "PNPM_HOME",
    "NVM_DIR",
    "PYENV_ROOT",
    "GOPATH",
    "CARGO_HOME",
    "RUSTUP_HOME",
    "UV_CACHE_DIR",
    "VOLTA_HOME",
    "ASDF_DATA_DIR",
)

DEFAULT_DIAGNOSTIC_TOOLS: tuple[str, ...] = ("git", "gh", "node", "npm", "python3", "uv")


def get_login_shell() -> str:
    """Return a validated absolute executable login shell, defaulting to /bin/zsh or /bin/sh."""
    candidate = os.environ.get("SHELL", "").strip()
    if (
        candidate
        and os.path.isabs(candidate)
        and Path(candidate).is_file()
        and os.access(candidate, os.X_OK)
    ):
        return candidate
    if Path("/bin/zsh").is_file() and os.access("/bin/zsh", os.X_OK):
        return "/bin/zsh"
    return "/bin/sh"


def _build_probe_script(start_marker: str, end_marker: str) -> str:
    """Build a POSIX-safe script emitting only ENV_WHITELIST variables between sentinels."""
    lines = [f"printf '\\n%s\\n' '{start_marker}'"]
    for key in ENV_WHITELIST:
        lines.append(f'if [ "${{{key}+x}}" = "x" ]; then printf \'{key}\\0%s\\0\' "${key}"; fi')
    lines.append(f"printf '%s\\n' '{end_marker}'")
    return "\n".join(lines)


def probe_login_shell_env(
    timeout: float = 2.0,
    shell: str | None = None,
    max_output_bytes: int = 65536,
) -> tuple[dict[str, str], bool, str | None]:
    """Probe whitelisted environment variables from the user's login shell.

    Uses unique sentinel markers so login banners or stdout noise are ignored.
    Never raises; returns ({}, True, reason) on any timeout, error, or overflow.
    """
    shell_bin = shell or get_login_shell()
    token = uuid.uuid4().hex
    start_marker = f"__AGY_BUS_ENV_START_{token}__"
    end_marker = f"__AGY_BUS_ENV_END_{token}__"
    script = _build_probe_script(start_marker, end_marker)
    start_bytes = (start_marker + "\n").encode("ascii")
    end_bytes = end_marker.encode("ascii")
    safe_timeout = max(0.05, float(timeout))
    safe_max_bytes = max(256, int(max_output_bytes))

    proc: subprocess.Popen[bytes] | None = None
    fd: int | None = None
    saw_end_marker = False
    try:
        proc = subprocess.Popen(
            [shell_bin, "-lc", script],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        assert proc.stdout is not None
        fd = proc.stdout.fileno()
        buf = bytearray()
        deadline = time.monotonic() + safe_timeout

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return {}, True, "timeout"
            ready, _, _ = select.select([fd], [], [], remaining)
            if not ready:
                return {}, True, "timeout"
            chunk = os.read(fd, 8192)
            if not chunk:
                break
            buf.extend(chunk)
            if len(buf) > safe_max_bytes:
                return {}, True, "output_limit_exceeded"
            s_idx = buf.find(start_bytes)
            if s_idx >= 0 and buf.find(end_bytes, s_idx + len(start_bytes)) >= 0:
                saw_end_marker = True
                break

        if not saw_end_marker:
            remaining = max(0.05, deadline - time.monotonic())
            try:
                rc = proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                return {}, True, "timeout"
            if rc != 0:
                return {}, True, f"exit_code_{rc}"

        raw = bytes(buf)
        start_idx = raw.find(start_bytes)
        if start_idx < 0:
            return {}, True, "missing_sentinels"
        body_start = start_idx + len(start_bytes)
        end_idx = raw.find(end_bytes, body_start)
        if end_idx < 0:
            return {}, True, "missing_sentinels"

        payload = raw[body_start:end_idx]
        if not payload:
            return {}, False, None
        if not payload.endswith(b"\x00"):
            return {}, True, "malformed_payload"

        tokens = payload.split(b"\x00")[:-1]
        if len(tokens) % 2 != 0:
            return {}, True, "malformed_payload"

        whitelist = frozenset(ENV_WHITELIST)
        result: dict[str, str] = {}
        for idx in range(0, len(tokens), 2):
            key = tokens[idx].decode("utf-8", errors="strict")
            if key not in whitelist:
                return {}, True, "unexpected_env_key"
            val = tokens[idx + 1].decode("utf-8", errors="replace")
            result[key] = val
        return result, False, None
    except UnicodeDecodeError:
        return {}, True, "invalid_encoding"
    except OSError as exc:
        return {}, True, f"os_error: {exc}"
    except Exception as exc:
        return {}, True, f"probe_error: {exc}"
    finally:
        if proc is not None:
            # Always kill the entire process group before reaping so login-script
            # grandchildren cannot leak or hold stdout open.
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            except OSError:
                try:
                    proc.kill()
                except OSError:
                    pass
            if proc.stdout is not None:
                try:
                    proc.stdout.close()
                except OSError:
                    pass
            try:
                proc.wait(timeout=0.5)
            except (subprocess.TimeoutExpired, OSError):
                pass


def _dedupe_path_entries(entries: Sequence[str]) -> str:
    seen: set[str] = set()
    non_system: list[str] = []
    system: list[str] = []
    for entry in entries:
        if not entry or entry in seen:
            continue
        seen.add(entry)
        if entry in SYSTEM_PATH_DIRS:
            system.append(entry)
        else:
            non_system.append(entry)
    return os.pathsep.join([*non_system, *system])


def build_execution_env(
    base_env: Mapping[str, str] | None = None,
    probed_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Construct the clean L1+L2 execution environment for host shell commands."""
    env = dict(os.environ if base_env is None else base_env)
    for var in POLLUTING_ENV_VARS:
        env.pop(var, None)

    whitelist = frozenset(ENV_WHITELIST)
    probed_path = ""
    if probed_env:
        for key, value in probed_env.items():
            if key not in whitelist or not isinstance(value, str):
                continue
            if key == "PATH":
                probed_path = value
            else:
                env[key] = value

    base_parts = [p for p in env.get("PATH", "").split(os.pathsep) if p]
    probed_parts = [p for p in probed_path.split(os.pathsep) if p]
    if probed_parts:
        combined = [*probed_parts, *DEFAULT_BASE_PATH, *base_parts]
    else:
        custom_base = [p for p in base_parts if p not in SYSTEM_PATH_DIRS]
        system_base = [p for p in base_parts if p in SYSTEM_PATH_DIRS]
        combined = [*custom_base, *DEFAULT_BASE_PATH, *system_base]

    env["PATH"] = _dedupe_path_entries(combined)
    return env


def resolve_bash_bin() -> str:
    """Return /bin/bash when present, falling back to PATH bash or /bin/sh."""
    if Path("/bin/bash").exists():
        return "/bin/bash"
    return shutil.which("bash") or "/bin/sh"


def build_shell_command(command: str) -> list[str]:
    """Build a non-login bash command invocation immune to macOS path_helper."""
    return [resolve_bash_bin(), "-c", command]


def parse_allowed_roots(raw: str | None) -> list[str]:
    """Parse colon-separated absolute AGY_ALLOWED_ROOTS into deduplicated real paths.

    Fails closed (raises ValueError) when AGY_ALLOWED_ROOTS is non-empty but contains
    no valid absolute directory entries, so typos never silently lift the restriction.
    """
    if raw is None or not raw.strip():
        return []
    seen: set[str] = set()
    roots: list[str] = []
    for item in raw.split(os.pathsep):
        cleaned = item.strip()
        if not cleaned:
            continue
        expanded = os.path.expanduser(cleaned)
        if not os.path.isabs(expanded):
            logger.warning("Ignoring relative AGY_ALLOWED_ROOTS entry: %r", cleaned)
            continue
        real = os.path.realpath(expanded)
        if real not in seen:
            seen.add(real)
            roots.append(real)
    if not roots:
        raise ValueError(
            "AGY_ALLOWED_ROOTS was set but contained no valid absolute paths; refusing to run unrestricted."
        )
    return roots


def is_cwd_allowed(cwd: str, allowed_roots: Sequence[str]) -> bool:
    """Check whether realpath(cwd) sits inside one of allowed_roots via commonpath."""
    if not allowed_roots:
        return True
    real_cwd = os.path.realpath(os.path.expanduser(cwd))
    for root in allowed_roots:
        if not isinstance(root, str) or not root.strip():
            continue
        expanded_root = os.path.expanduser(root.strip())
        if not os.path.isabs(expanded_root):
            continue
        real_root = os.path.realpath(expanded_root)
        try:
            if os.path.commonpath([real_cwd, real_root]) == real_root:
                return True
        except ValueError:
            continue
    return False


_GIT_OVERRIDE_VARS = (
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_COMMON_DIR",
    "GIT_INDEX_FILE",
    "GIT_CEILING_DIRECTORIES",
)


@dataclass(frozen=True)
class WorkspaceProbeResult:
    """Structured result of resolving a cwd's Git worktree root."""

    workspace_key: str
    status: Literal["git_root", "not_git", "probe_failed"]
    reason: str | None = None


def paths_overlap(path_a: str, path_b: str) -> bool:
    """Return True if normalized paths are identical or one is an ancestor of the other."""
    try:
        a = os.path.realpath(os.path.expanduser(path_a.strip()))
        b = os.path.realpath(os.path.expanduser(path_b.strip()))
    except (OSError, ValueError):
        return path_a.strip() == path_b.strip()
    try:
        if os.path.commonpath([a, b]) in (a, b):
            return True
    except ValueError:
        return a == b
    if sys.platform == "darwin":
        # On case-insensitive APFS, `REPO` and `repo/sub` differ textually while sharing
        # an ancestor inode. Walk existing ancestors of the deeper path with a step bound.
        pa = Path(a)
        pb = Path(b)
        shorter, longer = (pa, pb) if len(pa.parts) <= len(pb.parts) else (pb, pa)
        try:
            os.stat(shorter)
        except (OSError, ValueError):
            return False
        cur = longer
        for _ in range(128):
            try:
                if os.path.samefile(shorter, cur):
                    return True
            except (OSError, ValueError):
                pass
            parent = cur.parent
            if parent == cur:
                break
            cur = parent
    return False


def probe_workspace_key(cwd: str, env_path: str | None = None) -> WorkspaceProbeResult:
    """Probe the Git worktree root for cwd and classify probe failures explicitly."""
    raw_cwd = os.path.expanduser(cwd.strip())
    fallback = raw_cwd
    try:
        canonical = os.path.realpath(raw_cwd)
        fallback = canonical
        try:
            is_dir = stat.S_ISDIR(os.stat(canonical).st_mode)
        except (FileNotFoundError, NotADirectoryError):
            is_dir = False
    except (OSError, ValueError) as exc:
        return WorkspaceProbeResult(
            workspace_key=fallback,
            status="probe_failed",
            reason=f"cwd stat error: {exc}",
        )
    if not is_dir:
        return WorkspaceProbeResult(workspace_key=canonical, status="not_git")
    git_bin = shutil.which("git", path=env_path) if env_path else shutil.which("git")
    if not git_bin:
        return WorkspaceProbeResult(
            workspace_key=canonical,
            status="probe_failed",
            reason="git binary not found",
        )
    git_env = dict(os.environ)
    for var in _GIT_OVERRIDE_VARS:
        git_env.pop(var, None)
    git_env.pop("LANGUAGE", None)
    git_env["LC_ALL"] = "C"
    try:
        proc = subprocess.run(
            [git_bin, "-C", canonical, "rev-parse", "--show-toplevel"],
            env=git_env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=1.5,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return WorkspaceProbeResult(
            workspace_key=canonical,
            status="probe_failed",
            reason="git rev-parse timed out",
        )
    except OSError as exc:
        return WorkspaceProbeResult(
            workspace_key=canonical,
            status="probe_failed",
            reason=f"git execution failed: {exc}",
        )
    except Exception as exc:
        return WorkspaceProbeResult(
            workspace_key=canonical,
            status="probe_failed",
            reason=f"git probe error: {exc}",
        )

    if proc.returncode == 0:
        top = (proc.stdout or "").rstrip("\r\n")
        if top:
            return WorkspaceProbeResult(workspace_key=os.path.realpath(top), status="git_root")
        return WorkspaceProbeResult(
            workspace_key=canonical,
            status="probe_failed",
            reason="git rev-parse returned empty output",
        )

    stderr_text = (proc.stderr or "").strip()
    if proc.returncode == 128 and "not a git repository" in stderr_text.lower():
        return WorkspaceProbeResult(workspace_key=canonical, status="not_git")

    reason = stderr_text or f"git exited with code {proc.returncode}"
    return WorkspaceProbeResult(
        workspace_key=canonical,
        status="probe_failed",
        reason=reason,
    )


def resolve_workspace_key(cwd: str, env_path: str | None = None) -> str:
    """Return Git worktree root for cwd (distinct per worktree), falling back to canonical cwd."""
    return probe_workspace_key(cwd, env_path=env_path).workspace_key


def resolve_tools(
    tools: Sequence[str] = DEFAULT_DIAGNOSTIC_TOOLS,
    env_path: str | None = None,
) -> dict[str, str | None]:
    """Resolve diagnostic tool paths via pure shutil.which (zero subprocesses)."""
    search_path = env_path if env_path else None
    return {name: shutil.which(name, path=search_path) for name in tools}
