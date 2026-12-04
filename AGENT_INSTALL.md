# `agy-bus` Agent-First Setup Guide (Gemini Desktop App)

This document is written exclusively for **Gemini Desktop App (Task Mode)** helping a user install, configure, and verify **`agy-bus`**.

Follow Steps 0 → 4 in order. Keep responses concise and never guess paths or skip verification.

---

## Step 0: Detect OS & Respect Sandbox Boundary

Before taking any action, determine the user's **Operating System**: `macOS` (`Darwin`), `Linux`, or `Windows`.

> [!CAUTION]
> **NEVER run `install.sh` / `install.ps1` inside Gemini Desktop App's isolated Task Mode sandbox `$HOME`.**
> `agy-bus` relies on a host-side background Worker (`agy-bus-worker`) that runs outside the MCP sandbox with the user's real `$HOME`, `PATH`, Git/SSH keys, Keychain, and `agy` login session. Installing inside the isolated sandbox `$HOME` breaks host service registration and hides the MCP binary from Gemini Desktop App.

Always use this parallel setup workflow:
1. Ask the user to open their **host Terminal** (or PowerShell on Windows) and run the 1-line installer and `agy-bus doctor --json` check for their OS (Step 1).
2. **In parallel**, immediately execute **Step 2** (auto-importing `skills/agy-bus-orchestrator/SKILL.md`) while the user runs the host installer.

---

## Step 1: Run Host Installer & Verify with `doctor --json`

### macOS & Linux

```bash
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash
```

Then run the machine-readable health check:

```bash
~/.agy-bus/.venv/bin/agy-bus doctor --json
```

### Windows (PowerShell)

```powershell
irm https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.ps1 | iex
```

Then run the machine-readable health check:

```powershell
& "$env:USERPROFILE\.agy-bus\.venv\Scripts\agy-bus.exe" doctor --json
```

### Expected `doctor --json` Checks

Confirm the JSON output satisfies:
- `"ok": true`
- `"agy_ok": true` (and `"agy_version"` is populated; if `false`, tell the user to install and sign in to `agy` CLI in their host terminal)
- `"db_ok": true`
- `"worker_alive": true` (if `false`, run `agy-bus restart` or inspect `.agy_bus/logs/`)
- Note `"mcp_command"` for Step 3 (`~/.agy-bus/.venv/bin/agy-bus-mcp` on macOS/Linux, `%USERPROFILE%\.agy-bus\.venv\Scripts\agy-bus-mcp.exe` on Windows).

---

## Step 2: Auto-Import Orchestrator Skill (Zero Manual Upload)

Use Gemini Desktop App's built-in skill import / save-skill capability to save **`agy-bus-orchestrator`** directly into the user's Skills library from `skills/agy-bus-orchestrator/SKILL.md` (no manual file upload needed):

- Raw GitHub URL (available immediately in parallel with Step 1): `https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/skills/agy-bus-orchestrator/SKILL.md`
- Local source (available on the host after Step 1): `~/.agy-bus/skills/agy-bus-orchestrator/SKILL.md` (Windows: `%USERPROFILE%\.agy-bus\skills\agy-bus-orchestrator\SKILL.md`)

---

## Step 3: Configure Local MCP in Gemini Desktop App

Once Step 1 finishes and `agy-bus doctor --json` reports `"ok": true`, tell the user to open **Gemini Desktop App → Task Mode → Connected Apps → Local MCP** and enter these 4 fields (the installer has already copied the `mcp_command` path to the system clipboard):

| Field | Value |
| :--- | :--- |
| **Name** | `agy-bus` |
| **Description** | `Local async task bus for agy CLI` |
| **Command** | `~/.agy-bus/.venv/bin/agy-bus-mcp` *(macOS/Linux, already copied to clipboard)*<br>`%USERPROFILE%\.agy-bus\.venv\Scripts\agy-bus-mcp.exe` *(Windows, already copied to clipboard)* |
| **Allow full file access** | **Checked** *(or add `~/.agy-bus` to Connected Folders)* |

> **Note**: If Gemini Desktop App hangs on "Next" or does not show the new tools immediately, ask the user to fully quit (`Cmd + Q` / system tray quit) and relaunch Gemini Desktop App.

---

## Step 4: End-to-End Verification

Once the `agy-bus` MCP server is connected in Gemini Desktop App, run these three checks:

1. **Check Worker & Capabilities**:
   Call `get_agy_capabilities()` and verify:
   - `worker_alive` is `true`
   - `agy_version` is non-empty
   - `models` / `agents` / `usage` lists are populated

2. **Dispatch a Fast Read-Only Smoke Test**:
   Call `enqueue_task` with `preset="plan"` against a small local workspace (e.g., `~/.agy-bus` or the user's target repo):
   ```json
   {
     "prompt": "Read-only smoke test: list the top-level files in this directory and reply with a 1-sentence summary.",
     "cwd": "<ABS_PATH_TO_REPO_OR_~/.agy-bus>",
     "preset": "plan"
   }
   ```

3. **Wait & Verify Result**:
   Call `get_task_status(task_id="<RETURNED_TASK_ID>", wait_seconds=12)` and confirm:
   - `status == "done"`
   - `exit_code == 0`
   - `summary` contains the short directory summary and `conversation_id` is returned.

If `status` is still `pending`, run `~/.agy-bus/.venv/bin/agy-bus doctor --json` and `~/.agy-bus/.venv/bin/agy-bus logs` on the host to inspect Worker logs.
