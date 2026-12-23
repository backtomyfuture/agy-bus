"""Tests for agy_bus.env: three-tier shell environment, path guards, worktrees, and pure which."""

from __future__ import annotations

import os
import stat
import subprocess
import sys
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
    # Hosted runners can take several seconds to start a real login shell.
    probed, degraded, reason = env.probe_login_shell_env(timeout=10.0, shell=real_shell)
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


def test_probe_workspace_key_statuses_and_failures(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Real git repo + subdir + linked worktree -> git_root
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
    (repo / "README.md").write_text("hi\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True)
    sub = repo / "sub"
    sub.mkdir()
    wt = tmp_path / "wt"
    subprocess.run(["git", "-C", str(repo), "worktree", "add", "-q", "-b", "wt-b", str(wt)], check=True)

    res_repo = env.probe_workspace_key(str(repo))
    res_sub = env.probe_workspace_key(str(sub))
    res_wt = env.probe_workspace_key(str(wt))
    assert res_repo == env.WorkspaceProbeResult(workspace_key=os.path.realpath(repo), status="git_root")
    assert res_sub == env.WorkspaceProbeResult(workspace_key=os.path.realpath(repo), status="git_root")
    assert res_wt == env.WorkspaceProbeResult(workspace_key=os.path.realpath(wt), status="git_root")

    # Real non-git dir (exit 128 "not a git repository") -> not_git
    plain = tmp_path / "plain"
    plain.mkdir()
    res_plain = env.probe_workspace_key(str(plain))
    assert res_plain == env.WorkspaceProbeResult(workspace_key=os.path.realpath(plain), status="not_git")

    # Nonexistent dir -> not_git (let execution report missing cwd naturally)
    missing = tmp_path / "does-not-exist"
    res_missing = env.probe_workspace_key(str(missing))
    assert res_missing == env.WorkspaceProbeResult(workspace_key=os.path.realpath(missing), status="not_git")

    # Missing git binary -> probe_failed
    monkeypatch.setattr(env.shutil, "which", lambda *_a, **_kw: None)
    res_no_git = env.probe_workspace_key(str(plain))
    assert res_no_git.status == "probe_failed"
    assert res_no_git.workspace_key == os.path.realpath(plain)
    assert res_no_git.reason == "git binary not found"

    # Restore real which for stubbed subprocess.run tests
    monkeypatch.setattr(env.shutil, "which", lambda *_a, **_kw: "/usr/bin/git")

    # Timeout -> probe_failed
    def _timeout(*_a, **_kw):
        raise subprocess.TimeoutExpired(cmd=["git"], timeout=1.5)

    monkeypatch.setattr(subprocess, "run", _timeout)
    res_to = env.probe_workspace_key(str(plain))
    assert res_to.status == "probe_failed"
    assert res_to.workspace_key == os.path.realpath(plain)
    assert res_to.reason and "timed out" in res_to.reason

    # Exit 128 without "not a git repository" (e.g., dubious ownership / corrupt .git) -> probe_failed
    def _dubious(*_a, **_kw):
        return subprocess.CompletedProcess(
            args=["git"],
            returncode=128,
            stdout="",
            stderr="fatal: detected dubious ownership in repository at '/x'\n",
        )

    monkeypatch.setattr(subprocess, "run", _dubious)
    res_dub = env.probe_workspace_key(str(plain))
    assert res_dub.status == "probe_failed"
    assert res_dub.workspace_key == os.path.realpath(plain)
    assert res_dub.reason and "dubious ownership" in res_dub.reason

    # Exit 128 "NOT A GIT REPOSITORY" (case-insensitive) -> not_git
    def _not_git_upper(*_a, **_kw):
        return subprocess.CompletedProcess(
            args=["git"],
            returncode=128,
            stdout="",
            stderr="fatal: NOT A GIT REPOSITORY (or any of the parent directories): .git\n",
        )

    monkeypatch.setattr(subprocess, "run", _not_git_upper)
    res_ng = env.probe_workspace_key(str(plain))
    assert res_ng == env.WorkspaceProbeResult(workspace_key=os.path.realpath(plain), status="not_git")

    # Exit 0 with empty stdout -> probe_failed
    def _empty_ok(*_a, **_kw):
        return subprocess.CompletedProcess(args=["git"], returncode=0, stdout="\n", stderr="")

    monkeypatch.setattr(subprocess, "run", _empty_ok)
    res_empty = env.probe_workspace_key(str(plain))
    assert res_empty.status == "probe_failed"
    assert res_empty.reason and "empty output" in res_empty.reason

    # Exit 0 preserves trailing space in directory name via rstrip("\r\n")
    spaced = tmp_path / "repo-space "
    spaced.mkdir()

    def _spaced_ok(*_a, **_kw):
        return subprocess.CompletedProcess(args=["git"], returncode=0, stdout=f"{spaced}\r\n", stderr="")

    monkeypatch.setattr(subprocess, "run", _spaced_ok)
    res_spaced = env.probe_workspace_key(str(plain))
    assert res_spaced == env.WorkspaceProbeResult(workspace_key=os.path.realpath(spaced), status="git_root")

    # Other non-zero exit code -> probe_failed
    def _exit_2(*_a, **_kw):
        return subprocess.CompletedProcess(args=["git"], returncode=2, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", _exit_2)
    res_e2 = env.probe_workspace_key(str(plain))
    assert res_e2.status == "probe_failed"
    assert res_e2.reason == "git exited with code 2"

    # OSError launching git -> probe_failed
    def _oserr(*_a, **_kw):
        raise OSError("permission denied")

    monkeypatch.setattr(subprocess, "run", _oserr)
    res_os = env.probe_workspace_key(str(plain))
    assert res_os.status == "probe_failed"
    assert res_os.reason and "permission denied" in res_os.reason


def test_paths_overlap_cases(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = tmp_path / "repo"
    sub = repo / "sub"
    repo2 = tmp_path / "repo2"
    sibling = tmp_path / "other"
    sym = tmp_path / "repo-link"
    sub.mkdir(parents=True)
    repo2.mkdir()
    sibling.mkdir()
    sym.symlink_to(repo)

    assert env.paths_overlap(str(repo), str(repo)) is True
    assert env.paths_overlap(f"{repo}/", str(repo)) is True
    assert env.paths_overlap(str(sym), str(sub)) is True
    assert env.paths_overlap(str(repo), str(sub)) is True
    assert env.paths_overlap(str(sub), str(repo)) is True
    # Prefix trap: /repo and /repo2 must NOT overlap
    assert env.paths_overlap(str(repo), str(repo2)) is False
    assert env.paths_overlap(str(repo), str(sibling)) is False

    # Cross-drive/invalid ValueError fallback compares canonical equality only
    def _raise_val(_paths):
        raise ValueError("Paths don't have the same drive")

    monkeypatch.setattr(os.path, "commonpath", _raise_val)
    assert env.paths_overlap(str(repo), str(sym)) is True
    assert env.paths_overlap(str(repo), str(sub)) is False


def test_probe_workspace_key_pins_c_locale_and_strips_ceiling_dirs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """H2: Non-English locales must not mask 'not a git repository', and UTF-8 Chinese paths resolve cleanly."""
    zh_repo = tmp_path / "中文仓库"
    zh_sub = zh_repo / "子目录"
    zh_sub.mkdir(parents=True)
    subprocess.run(["git", "init", "-q", str(zh_repo)], check=True)
    zh_plain = tmp_path / "普通目录"
    zh_plain.mkdir()

    monkeypatch.setenv("LANG", "zh_CN.UTF-8")
    monkeypatch.setenv("LC_ALL", "zh_CN.UTF-8")
    monkeypatch.setenv("LANGUAGE", "fr")
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(zh_repo))

    res_plain = env.probe_workspace_key(str(zh_plain))
    res_repo = env.probe_workspace_key(str(zh_repo))
    res_sub = env.probe_workspace_key(str(zh_sub))

    assert res_plain == env.WorkspaceProbeResult(workspace_key=os.path.realpath(zh_plain), status="not_git")
    assert res_repo == env.WorkspaceProbeResult(workspace_key=os.path.realpath(zh_repo), status="git_root")
    assert res_sub == env.WorkspaceProbeResult(workspace_key=os.path.realpath(zh_repo), status="git_root")


def test_probe_workspace_key_and_paths_overlap_handle_unstatable_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """M1 + Py3.14: Unstatable cwd (0000 parent / ENAMETOOLONG) returns probe_failed via os.stat, not Path.is_dir."""
    # Even if Path.is_dir swallows OSError (Python 3.14+ behavior), probe_workspace_key must still fail closed.
    monkeypatch.setattr(Path, "is_dir", lambda _self: False)

    missing = tmp_path / "genuinely-missing"
    res_missing = env.probe_workspace_key(str(missing))
    assert res_missing == env.WorkspaceProbeResult(workspace_key=os.path.realpath(missing), status="not_git")

    long_path = str(tmp_path / ("a" * 300))
    res_long = env.probe_workspace_key(long_path)
    assert res_long.status == "probe_failed"
    assert res_long.reason and "cwd stat error" in res_long.reason
    assert env.paths_overlap(long_path, str(tmp_path)) is True
    assert env.paths_overlap("bad\x00a", "bad\x00b") is False
    assert env.paths_overlap("bad\x00a", "bad\x00a") is True

    if os.geteuid() != 0:
        locked = tmp_path / "locked_parent"
        locked.mkdir()
        inner = locked / "inner"
        inner.mkdir()
        os.chmod(locked, 0o000)
        try:
            res_locked = env.probe_workspace_key(str(inner))
            assert res_locked.status == "probe_failed"
            assert res_locked.reason and "cwd stat error" in res_locked.reason
            # paths_overlap still compares cleanly without crashing
            assert env.paths_overlap(str(inner), str(locked)) is True
        finally:
            os.chmod(locked, 0o700)


@pytest.mark.skipif(sys.platform != "darwin", reason="APFS case-insensitivity check is macOS-specific")
def test_paths_overlap_apfs_case_alias(tmp_path: Path) -> None:
    """L2: On case-insensitive APFS, REPO and repo/sub must be treated as overlapping."""
    repo = tmp_path / "repo"
    sub = repo / "sub"
    sib_a = repo / "a"
    sib_b = repo / "b"
    sub.mkdir(parents=True)
    sib_a.mkdir()
    sib_b.mkdir()

    repo_upper = tmp_path / "REPO"
    if not repo_upper.exists() or not os.path.samefile(repo, repo_upper):
        pytest.skip("filesystem is case-sensitive")

    assert env.paths_overlap(str(repo_upper), str(sub)) is True
    assert env.paths_overlap(str(repo_upper / "sub"), str(repo)) is True
    assert env.paths_overlap(str(repo_upper / "a"), str(sib_b)) is False
