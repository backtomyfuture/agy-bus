"""Tests for agy_bus.env: three-tier shell environment, path guards, worktrees, and pure which."""

from __future__ import annotations

import os
import stat
import subprocess
from pathlib import Path

import pytest

from agy_bus import env


def _make_exec_script(path: Path, body: str) -> Path:
    path.write_text(body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return path


def test_build_shell_command_uses_non_login_bash_no_pipefail() -> None:
    cmd = env.build_shell_command("echo ok")
    assert cmd[1] == "-c"
    assert cmd[2] == "echo ok"
    assert "-lc" not in cmd
    assert "pipefail" not in " ".join(cmd)
    if Path("/bin/bash").exists():
        assert cmd[0] == "/bin/bash"


def test_get_login_shell_validates_executable(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    bad = tmp_path / "not_exec"
    bad.write_text("#!/bin/sh\n", encoding="utf-8")
    monkeypatch.setenv("SHELL", str(bad))
    assert env.get_login_shell() in ("/bin/zsh", "/bin/sh")

    monkeypatch.setenv("SHELL", "relative/zsh")
    assert env.get_login_shell() in ("/bin/zsh", "/bin/sh")

    good = _make_exec_script(tmp_path / "custom_sh", "#!/bin/sh\nexec /bin/sh \"$@\"\n")
    monkeypatch.setenv("SHELL", str(good))
    assert env.get_login_shell() == str(good)


def test_probe_login_shell_env_ignores_banner_and_excludes_secrets(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_shell = _make_exec_script(
        tmp_path / "fake_shell.sh",
        """#!/bin/sh
echo "Welcome noisy login banner without newline" | tr -d '\\n'
echo ""
echo "More banner text"
export HOMEBREW_PREFIX="/opt/homebrew-test"
export MY_SECRET_TOKEN="super-secret-value"
export CARGO_HOME="/tmp/cargo-test"
if [ "$1" = "-lc" ]; then
  eval "$2"
fi
""",
    )
    probed, degraded, reason = env.probe_login_shell_env(timeout=2.0, shell=str(fake_shell))
    assert not degraded
    assert reason is None
    assert probed["HOMEBREW_PREFIX"] == "/opt/homebrew-test"
    assert probed["CARGO_HOME"] == "/tmp/cargo-test"
    assert "MY_SECRET_TOKEN" not in probed
    assert set(probed).issubset(set(env.ENV_WHITELIST))


@pytest.mark.parametrize("real_shell", [s for s in ("/bin/zsh", "/bin/bash") if Path(s).exists()])
def test_probe_login_shell_env_real_shells(real_shell: str) -> None:
    probed, degraded, reason = env.probe_login_shell_env(timeout=2.0, shell=real_shell)
    assert not degraded, reason
    assert "PATH" in probed
    assert set(probed).issubset(set(env.ENV_WHITELIST))


def test_probe_login_shell_env_timeout_degrades_gracefully(tmp_path: Path) -> None:
    slow_shell = _make_exec_script(
        tmp_path / "slow_shell.sh",
        "#!/bin/sh\nsleep 5\n",
    )
    probed, degraded, reason = env.probe_login_shell_env(timeout=0.15, shell=str(slow_shell))
    assert probed == {}
    assert degraded is True
    assert reason == "timeout"


def test_probe_login_shell_env_failure_and_missing_sentinels(tmp_path: Path) -> None:
    fail_shell = _make_exec_script(tmp_path / "fail_shell.sh", "#!/bin/sh\nexit 7\n")
    probed, degraded, reason = env.probe_login_shell_env(timeout=1.0, shell=str(fail_shell))
    assert (probed, degraded, reason) == ({}, True, "exit_code_7")

    quiet_shell = _make_exec_script(tmp_path / "quiet_shell.sh", "#!/bin/sh\necho 'no markers'\nexit 0\n")
    probed, degraded, reason = env.probe_login_shell_env(timeout=1.0, shell=str(quiet_shell))
    assert (probed, degraded, reason) == ({}, True, "missing_sentinels")


def test_probe_login_shell_env_overflow_degrades(tmp_path: Path) -> None:
    noisy_shell = _make_exec_script(
        tmp_path / "noisy_shell.sh",
        "#!/bin/sh\nhead -c 20000 /dev/zero | tr '\\0' 'A'\n",
    )
    probed, degraded, reason = env.probe_login_shell_env(
        timeout=1.5,
        shell=str(noisy_shell),
        max_output_bytes=512,
    )
    assert probed == {}
    assert degraded is True
    assert reason == "output_limit_exceeded"


def test_probe_login_shell_env_stops_at_end_marker_and_kills_grandchild(tmp_path: Path) -> None:
    gc_pid_file = tmp_path / "probe_gc.pid"
    shell_with_bg = _make_exec_script(
        tmp_path / "bg_shell.sh",
        f"""#!/bin/sh
export HOMEBREW_PREFIX="/opt/hb-bg"
sleep 30 &
echo $! > "{gc_pid_file}"
if [ "$1" = "-lc" ]; then
  eval "$2"
fi
""",
    )
    import time

    t0 = time.monotonic()
    probed, degraded, reason = env.probe_login_shell_env(timeout=3.0, shell=str(shell_with_bg))
    elapsed = time.monotonic() - t0
    assert not degraded, reason
    assert probed["HOMEBREW_PREFIX"] == "/opt/hb-bg"
    assert elapsed < 1.0, f"Probe waited on background grandchild for {elapsed:.2f}s"
    if gc_pid_file.exists():
        gc_pid = int(gc_pid_file.read_text().strip())
        time.sleep(0.05)
        with pytest.raises(ProcessLookupError):
            os.kill(gc_pid, 0)


def test_build_execution_env_strips_polluters_and_orders_path() -> None:
    base = {
        "PATH": "/tmp/fakebin:/usr/bin:/bin",
        "BASH_ENV": "/evil.sh",
        "ENV": "/evil2.sh",
        "CDPATH": "/tmp",
        "PROMPT_COMMAND": "echo evil",
        "KEEP_ME": "yes",
    }
    degraded_env = env.build_execution_env(base_env=base, probed_env=None)
    for var in env.POLLUTING_ENV_VARS:
        assert var not in degraded_env
    assert degraded_env["KEEP_ME"] == "yes"
    parts = degraded_env["PATH"].split(os.pathsep)
    assert parts[0] == "/tmp/fakebin"
    assert parts.index("/opt/homebrew/bin") < parts.index("/usr/bin")

    # Probed PATH beats DEFAULT_BASE_PATH beats base PATH, secrets ignored,
    # and pure system dirs always trail Homebrew even if probe put /usr/bin first (P2-6).
    merged = env.build_execution_env(
        base_env={"PATH": "/usr/bin:/bin:/custom/base"},
        probed_env={
            "PATH": "/usr/bin:/bin:/probed/bin",
            "HOMEBREW_PREFIX": "/opt/homebrew",
            "NOT_ALLOWED": "nope",
        },
    )
    mparts = merged["PATH"].split(os.pathsep)
    assert mparts[0] == "/probed/bin"
    assert mparts.index("/opt/homebrew/bin") < mparts.index("/custom/base")
    assert mparts.index("/opt/homebrew/bin") < mparts.index("/usr/bin")
    assert mparts.index("/custom/base") < mparts.index("/usr/bin")
    assert merged["HOMEBREW_PREFIX"] == "/opt/homebrew"
    assert "NOT_ALLOWED" not in merged
    assert len(mparts) == len(set(mparts))


def test_allowed_roots_uses_commonpath_and_realpath(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    sub = repo / "frontend"
    evil = tmp_path / "repo-evil"
    sym = tmp_path / "repo-link"
    sub.mkdir(parents=True)
    evil.mkdir()
    sym.symlink_to(evil)

    # P2-8: relative entries are ignored rather than resolved against Worker cwd.
    roots = env.parse_allowed_roots(f"relative/root:{repo}:{repo}")
    assert roots == [os.path.realpath(repo)]
    assert env.is_cwd_allowed(str(repo), roots) is True
    assert env.is_cwd_allowed(str(sub), roots) is True
    assert env.is_cwd_allowed(str(evil), roots) is False
    assert env.is_cwd_allowed(str(sym), roots) is False
    assert env.is_cwd_allowed(str(evil), []) is True
    assert env.is_cwd_allowed(str(evil), ["relative/root"]) is False
    # F3: fail closed if AGY_ALLOWED_ROOTS is non-empty and contains only relative entries or separators.
    with pytest.raises(ValueError, match="no valid absolute paths"):
        env.parse_allowed_roots("relative/only:another/rel")
    for sep_only in (":", "::", " : : "):
        with pytest.raises(ValueError, match="no valid absolute paths"):
            env.parse_allowed_roots(sep_only)
    for empty_val in (None, "", "   "):
        assert env.parse_allowed_roots(empty_val) == []


def test_resolve_workspace_key_git_subdir_and_worktree(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = tmp_path / "main-repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
    (repo / "README.md").write_text("hi\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True)

    sub = repo / "packages" / "app"
    sub.mkdir(parents=True)
    wt = tmp_path / "wt-branch"
    subprocess.run(["git", "-C", str(repo), "worktree", "add", "-q", "-b", "feat", str(wt)], check=True)

    plain = tmp_path / "plain"
    plain.mkdir()

    # Poison GIT_DIR/GIT_WORK_TREE must be scrubbed when resolving workspace_key.
    monkeypatch.setenv("GIT_DIR", str(repo / ".git"))
    monkeypatch.setenv("GIT_WORK_TREE", str(repo))

    k_repo = env.resolve_workspace_key(str(repo))
    k_sub = env.resolve_workspace_key(str(sub))
    k_wt = env.resolve_workspace_key(str(wt))
    k_plain = env.resolve_workspace_key(str(plain))

    assert k_repo == k_sub == os.path.realpath(repo)
    assert k_wt == os.path.realpath(wt)
    assert k_wt != k_repo
    assert k_plain == os.path.realpath(plain)


def test_resolve_tools_is_pure_which(monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(*_args, **_kwargs):
        raise AssertionError("resolve_tools must not spawn subprocesses")

    monkeypatch.setattr(subprocess, "Popen", _boom)
    monkeypatch.setattr(subprocess, "run", _boom)
    tools = env.resolve_tools()
    assert set(tools) == set(env.DEFAULT_DIAGNOSTIC_TOOLS)
