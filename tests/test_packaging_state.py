from __future__ import annotations

import plistlib
from pathlib import Path

import pytest

from agy_bus import cli, db


def test_data_directory_legacy_selection_and_conflict(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("AGY_BUS_DIR", raising=False)
    root = tmp_path / "source"
    (root / "src" / "agy_bus").mkdir(parents=True)
    (root / "pyproject.toml").touch()
    monkeypatch.setattr(db, "SOURCE_ROOT", root)
    monkeypatch.setattr(db, "DEFAULT_BUS_DIR", root / ".agy_bus")
    new = tmp_path / ".local/state/agy-bus"
    assert db.get_bus_dir() == new
    legacy = root / ".agy_bus"
    legacy.mkdir()
    (legacy / "bus.db").touch()
    assert db.get_bus_dir() == legacy
    new.mkdir(parents=True)
    (new / "bus.db").touch()
    with pytest.raises(OSError, match="Multiple agy-bus databases"):
        db.get_bus_dir()
    monkeypatch.setenv("AGY_BUS_DIR", str(legacy))
    assert db.get_bus_dir() == legacy.resolve()


def test_service_plist_uses_same_bus_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus = tmp_path / "custom bus"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus))
    rendered, _ = cli._render_plist(tmp_path)
    data = plistlib.loads(rendered.encode())
    assert data["EnvironmentVariables"]["AGY_BUS_DIR"] == str(bus)
    assert data["StandardOutPath"] == str(bus / "logs" / "worker.launchd.stdout.log")


def test_zero_timeout_inherits_and_idempotency_remains_distinct(tmp_path: Path) -> None:
    db.init_db(tmp_path)
    task, duplicate = db.enqueue_command("echo ok", str(tmp_path), timeout_seconds=0, request_id="same", bus_dir=tmp_path)
    assert not duplicate and task["timeout_seconds"] == 0
    _, duplicate = db.enqueue_command("echo ok", str(tmp_path), timeout_seconds=0, request_id="same", bus_dir=tmp_path)
    assert duplicate
    with pytest.raises(db.RequestIdConflictError):
        db.enqueue_command("echo ok", str(tmp_path), timeout_seconds=120, request_id="same", bus_dir=tmp_path)


def test_packaged_service_rejects_existing_different_bus(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("AGY_BUS_DIR", raising=False)
    package = tmp_path / "site-packages" / "agy_bus"
    package.mkdir(parents=True)
    monkeypatch.setattr(cli, "__file__", str(package / "cli.py"))
    old_bus = tmp_path / "old-data"
    old_plist = tmp_path / "old.plist"
    old_plist.write_bytes(plistlib.dumps({"WorkingDirectory": "/old", "EnvironmentVariables": {"AGY_BUS_DIR": str(old_bus)}}))
    with pytest.raises(OSError, match="set AGY_BUS_DIR"):
        cli._render_plist(tmp_path, existing_plist_path=old_plist)
