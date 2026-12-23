"""Verify a built wheel in a fresh environment without touching the user's state."""
from __future__ import annotations

import json
import os
import plistlib
import subprocess
import tempfile
import tomllib
from pathlib import Path


def main() -> None:
    root_dir = Path(__file__).resolve().parents[1]
    version = tomllib.loads((root_dir / "pyproject.toml").read_text())["project"]["version"]
    wheels = list((root_dir / "dist").glob(f"agy_bus-{version}-*.whl"))
    if len(wheels) != 1:
        raise RuntimeError(f"Expected one wheel, found {len(wheels)}")
    with tempfile.TemporaryDirectory(prefix="agy-bus-wheel-") as temp:
        root = Path(temp)
        home = root / "home"
        home.mkdir()
        venv = root / "venv"
        subprocess.run(["uv", "venv", str(venv)], check=True)
        python = venv / "bin" / "python"
        subprocess.run(["uv", "pip", "install", "--python", str(python), str(wheels[0])], check=True)
        env = os.environ.copy()
        env.update({"HOME": str(home), "AGY_PLIST_PATH": str(root / "worker.plist")})
        env.pop("AGY_BUS_DIR", None)
        env.pop("PYTHONPATH", None)
        binary = venv / "bin"
        for entry in ("agy-bus", "agy-bus-mcp", "agy-bus-worker"):
            assert (binary / entry).is_file(), entry
        subprocess.run([str(binary / "agy-bus"), "install-service", "--no-load"], cwd=root, env=env, check=True)
        config = plistlib.loads((root / "worker.plist").read_bytes())
        bus_dir = home / ".local" / "state" / "agy-bus"
        arguments = config["ProgramArguments"]
        expected_worker = binary / "agy-bus-worker"
        assert len(arguments) == 1 and Path(arguments[0]).samefile(expected_worker), (
            f"Worker mismatch: actual={arguments!r}, expected={str(expected_worker)!r}"
        )
        actual_bus = Path(config["EnvironmentVariables"]["AGY_BUS_DIR"])
        assert actual_bus.resolve() == bus_dir.resolve(), f"Bus mismatch: actual={actual_bus}, expected={bus_dir}"
        subprocess.run([str(python), "-c", "from agy_bus import db; db.init_db()"], cwd=root, env=env, check=True)
        result = subprocess.run([str(binary / "agy-bus"), "doctor", "--read-only", "--json"], cwd=root, env=env, check=True, capture_output=True, text=True)
        actual_doctor_bus = Path(json.loads(result.stdout)["bus_dir"])
        assert actual_doctor_bus.resolve() == bus_dir.resolve(), (
            f"Doctor bus mismatch: actual={actual_doctor_bus}, expected={bus_dir}"
        )
        print("Wheel installation and shared state verified")


if __name__ == "__main__":
    main()
