#!/usr/bin/env bash
set -euo pipefail

REPO_URL="https://github.com/backtomyfuture/agy-bus.git"
TARBALL_URL="https://github.com/backtomyfuture/agy-bus/archive/refs/heads/main.tar.gz"
UV_INSTALL_URL="https://astral.sh/uv/install.sh"

export PATH="$HOME/.local/bin:$HOME/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

OS_NAME="$(uname -s)"
case "$OS_NAME" in
  Darwin|Linux) ;;
  *)
    echo "❌ Unsupported OS: $OS_NAME (use install.ps1 on Windows)" >&2
    exit 1
    ;;
esac

PLIST_LABEL="com.local.agy-bus.worker"
LAUNCH_AGENTS_DIR="$HOME/Library/LaunchAgents"
LAUNCH_PLIST="$LAUNCH_AGENTS_DIR/$PLIST_LABEL.plist"

SYSTEMD_USER_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
SYSTEMD_SERVICE_NAME="agy-bus-worker.service"
SYSTEMD_UNIT="$SYSTEMD_USER_DIR/$SYSTEMD_SERVICE_NAME"

usage() {
  cat <<'EOF'
Usage / 用法:
  install.sh [options]
  curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- [options]

Options / 选项:
  --dir <path>                 Install directory (default: $HOME/.agy-bus, or env AGY_BUS_INSTALL_DIR)
  --no-service                 Skip installing/starting background service (LaunchAgent / systemd --user)
  --service                    Install and start background service (enabled by default)
  --no-skill                   Skip syncing ~/.gemini/skills/agy-bus-orchestrator/SKILL.md
  --allow-skip-permissions     Set AGY_ALLOW_SKIP_PERMISSIONS=1 in the background service environment
  --uninstall, --uninstall-service
                               Stop and remove the background service
  -h, --help                   Show this help message
EOF
}

find_bin() {
  local name="$1"
  if command -v "$name" >/dev/null 2>&1; then
    command -v "$name"
    return 0
  fi
  for p in \
    "$HOME/.local/bin/$name" \
    "$HOME/.cargo/bin/$name" \
    "/opt/homebrew/bin/$name" \
    "/usr/local/bin/$name"; do
    if [[ -x "$p" ]]; then
      echo "$p"
      return 0
    fi
  done
  return 1
}

download_to_stdout() {
  local url="$1"
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL "$url"
  elif command -v wget >/dev/null 2>&1; then
    wget -qO- "$url"
  else
    echo "❌ Neither curl nor wget is available to download $url" >&2
    return 1
  fi
}

bootstrap_uv() {
  local found
  found="$(find_bin uv || true)"
  if [[ -n "$found" ]]; then
    echo "$found"
    return 0
  fi

  echo "==> uv not found; bootstrapping standalone uv (will also provision Python 3.11+)..." >&2
  if command -v curl >/dev/null 2>&1; then
    curl -LsSf "$UV_INSTALL_URL" | sh >&2
  elif command -v wget >/dev/null 2>&1; then
    wget -qO- "$UV_INSTALL_URL" | sh >&2
  else
    echo "❌ Failed to bootstrap uv: neither curl nor wget found." >&2
    return 1
  fi

  export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
  found="$(find_bin uv || true)"
  if [[ -z "$found" ]]; then
    echo "❌ uv installation finished, but uv binary could not be located in PATH." >&2
    return 1
  fi
  echo "$found"
}

resolve_abs_path() {
  local p="$1"
  if [[ "$p" == "~"* ]]; then
    p="${p/#\~/$HOME}"
  fi
  if [[ -d "$p" ]]; then
    (cd "$p" && pwd)
  else
    local parent base
    parent="$(dirname "$p")"
    base="$(basename "$p")"
    mkdir -p "$parent"
    echo "$(cd "$parent" && pwd)/$base"
  fi
}

copy_to_clipboard() {
  local text="$1"
  if [[ "$OS_NAME" == "Darwin" ]] && command -v pbcopy >/dev/null 2>&1; then
    if printf "%s" "$text" | pbcopy 2>/dev/null; then
      echo "（已复制到剪贴板 / copied to clipboard via pbcopy）"
      return 0
    fi
  elif [[ "$OS_NAME" == "Linux" ]]; then
    if [[ -n "${WAYLAND_DISPLAY:-}" ]] && command -v wl-copy >/dev/null 2>&1; then
      if printf "%s" "$text" | wl-copy 2>/dev/null; then
        echo "（已复制到剪贴板 / copied to clipboard via wl-copy）"
        return 0
      fi
    fi
    if [[ -n "${DISPLAY:-}" ]] && command -v xclip >/dev/null 2>&1; then
      if printf "%s" "$text" | xclip -selection clipboard 2>/dev/null; then
        echo "（已复制到剪贴板 / copied to clipboard via xclip）"
        return 0
      fi
    fi
    if [[ -n "${DISPLAY:-}" ]] && command -v xsel >/dev/null 2>&1; then
      if printf "%s" "$text" | xsel --clipboard --input 2>/dev/null; then
        echo "（已复制到剪贴板 / copied to clipboard via xsel）"
        return 0
      fi
    fi
    # Fallback when WAYLAND_DISPLAY/DISPLAY check isn't set but tool works
    for clip_cmd in "wl-copy" "xclip -selection clipboard" "xsel --clipboard --input"; do
      local bin_name="${clip_cmd%% *}"
      if command -v "$bin_name" >/dev/null 2>&1; then
        if printf "%s" "$text" | $clip_cmd 2>/dev/null; then
          echo "（已复制到剪贴板 / copied to clipboard via $bin_name）"
          return 0
        fi
      fi
    done
  fi
  return 0
}

INSTALL_DIR="${AGY_BUS_INSTALL_DIR:-}"
INSTALL_SERVICE=1
INSTALL_SKILL=1
UNINSTALL_SERVICE=0
ALLOW_SKIP_PERMISSIONS=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dir)
      if [[ $# -lt 2 || -z "${2:-}" ]]; then
        echo "❌ --dir requires a path argument" >&2
        usage >&2
        exit 1
      fi
      INSTALL_DIR="$2"
      shift 2
      ;;
    --dir=*)
      INSTALL_DIR="${1#--dir=}"
      if [[ -z "$INSTALL_DIR" ]]; then
        echo "❌ --dir requires a path argument" >&2
        usage >&2
        exit 1
      fi
      shift
      ;;
    --service)
      INSTALL_SERVICE=1
      shift
      ;;
    --no-service)
      INSTALL_SERVICE=0
      shift
      ;;
    --no-skill)
      INSTALL_SKILL=0
      shift
      ;;
    --allow-skip-permissions)
      ALLOW_SKIP_PERMISSIONS=1
      shift
      ;;
    --uninstall|--uninstall-service)
      UNINSTALL_SERVICE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "❌ Unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ "$UNINSTALL_SERVICE" -eq 1 ]]; then
  if [[ "$OS_NAME" == "Darwin" ]]; then
    if [[ -f "$LAUNCH_PLIST" ]]; then
      launchctl unload -w "$LAUNCH_PLIST" 2>/dev/null || true
      rm -f "$LAUNCH_PLIST"
      echo "✅ Removed macOS LaunchAgent service: $LAUNCH_PLIST"
    else
      echo "ℹ️  No installed LaunchAgent service found: $LAUNCH_PLIST"
    fi
  else
    if command -v systemctl >/dev/null 2>&1; then
      systemctl --user disable --now "$SYSTEMD_SERVICE_NAME" 2>/dev/null || true
    fi
    if [[ -f "$SYSTEMD_UNIT" ]]; then
      rm -f "$SYSTEMD_UNIT"
      if command -v systemctl >/dev/null 2>&1; then
        systemctl --user daemon-reload 2>/dev/null || true
      fi
      echo "✅ Removed Linux systemd user service: $SYSTEMD_UNIT"
    else
      echo "ℹ️  No installed systemd user service found: $SYSTEMD_UNIT"
    fi
  fi
  exit 0
fi

UV_BIN="$(bootstrap_uv)"

AGY_BIN="$(find_bin agy || true)"
if [[ -z "$AGY_BIN" ]]; then
  echo "⚠️  agy CLI not found in PATH. Install and sign in to agy before running tasks."
  if [[ "$OS_NAME" == "Darwin" ]]; then
    AGY_BIN="/opt/homebrew/bin/agy"
  else
    AGY_BIN="$HOME/.local/bin/agy"
  fi
fi

SCRIPT_SOURCE="${BASH_SOURCE[0]:-}"
SCRIPT_DIR=""
if [[ -n "$SCRIPT_SOURCE" && -f "$SCRIPT_SOURCE" ]]; then
  SCRIPT_DIR="$(cd "$(dirname "$SCRIPT_SOURCE")" && pwd)"
fi

NEED_FETCH=0
if [[ -n "$INSTALL_DIR" ]]; then
  PROJECT_DIR="$(resolve_abs_path "$INSTALL_DIR")"
  if [[ -z "$SCRIPT_DIR" || ! -f "$SCRIPT_DIR/pyproject.toml" || "$PROJECT_DIR" != "$SCRIPT_DIR" ]]; then
    NEED_FETCH=1
  fi
elif [[ -n "$SCRIPT_DIR" && -f "$SCRIPT_DIR/pyproject.toml" ]]; then
  PROJECT_DIR="$SCRIPT_DIR"
else
  PROJECT_DIR="$(resolve_abs_path "$HOME/.agy-bus")"
  NEED_FETCH=1
fi

if [[ "$NEED_FETCH" -eq 1 ]]; then
  echo "==> [1/3] Fetching agy-bus source into $PROJECT_DIR..."
  GIT_BIN="$(find_bin git || true)"
  if [[ -d "$PROJECT_DIR/.git" && -n "$GIT_BIN" ]]; then
    "$GIT_BIN" -C "$PROJECT_DIR" pull --ff-only
  elif [[ -f "$PROJECT_DIR/pyproject.toml" ]]; then
    download_to_stdout "$TARBALL_URL" | tar -xz -C "$PROJECT_DIR" --strip-components=1
  elif [[ -n "$GIT_BIN" ]]; then
    "$GIT_BIN" clone --depth 1 "$REPO_URL" "$PROJECT_DIR"
  else
    mkdir -p "$PROJECT_DIR"
    download_to_stdout "$TARBALL_URL" | tar -xz -C "$PROJECT_DIR" --strip-components=1
  fi
  STEP_SYNC="2/3"
  STEP_TEST="3/3"
else
  STEP_SYNC="1/2"
  STEP_TEST="2/2"
fi

echo "==> [$STEP_SYNC] Syncing dependencies and virtual environment with uv..."
"$UV_BIN" --directory "$PROJECT_DIR" sync

echo "==> [$STEP_TEST] Running offline test suite..."
"$UV_BIN" --directory "$PROJECT_DIR" run --offline pytest -q

mkdir -p "$PROJECT_DIR/.agy_bus/logs"

MCP_CMD="$PROJECT_DIR/.venv/bin/agy-bus-mcp"
WORKER_CMD="$PROJECT_DIR/.venv/bin/agy-bus-worker"
CLI_CMD="$PROJECT_DIR/.venv/bin/agy-bus"
SERVICE_STATE="skipped"

if [[ "$OS_NAME" == "Darwin" ]]; then
  PLIST_TEMPLATE="$PROJECT_DIR/scripts/com.local.agy-bus.worker.plist.example"
  PLIST_LOCAL="$PROJECT_DIR/scripts/com.local.agy-bus.worker.plist"
  sed \
    -e "s|__PROJECT_DIR__|$PROJECT_DIR|g" \
    -e "s|__AGY_BIN__|$AGY_BIN|g" \
    "$PLIST_TEMPLATE" > "$PLIST_LOCAL"

  if [[ "$ALLOW_SKIP_PERMISSIONS" -eq 1 ]]; then
    awk '
      /<key>AGY_NOTIFY<\/key>/ { print; getline; print; print "        <key>AGY_ALLOW_SKIP_PERMISSIONS</key>"; print "        <string>1</string>"; next }
      { print }
    ' "$PLIST_LOCAL" > "$PLIST_LOCAL.tmp" && mv "$PLIST_LOCAL.tmp" "$PLIST_LOCAL"
  fi

  if [[ "$INSTALL_SERVICE" -eq 1 ]]; then
    mkdir -p "$LAUNCH_AGENTS_DIR"
    launchctl unload -w "$LAUNCH_PLIST" 2>/dev/null || true
    cp "$PLIST_LOCAL" "$LAUNCH_PLIST"
    launchctl load -w "$LAUNCH_PLIST"
    SERVICE_STATE="active-macos"
  fi
else
  if [[ "$INSTALL_SERVICE" -eq 1 ]]; then
    mkdir -p "$SYSTEMD_USER_DIR"
    {
      cat <<EOF
[Unit]
Description=agy-bus Background Worker
After=network.target

[Service]
Type=simple
WorkingDirectory=$PROJECT_DIR
Environment="PATH=$HOME/.local/bin:$HOME/.cargo/bin:/usr/local/bin:/usr/bin:/bin"
Environment="AGY_BUS_DIR=$PROJECT_DIR/.agy_bus"
Environment="AGY_BIN=$AGY_BIN"
Environment="AGY_POLL_INTERVAL=1.5"
Environment="AGY_MAX_WORKERS=2"
Environment="AGY_TASK_TIMEOUT=1800"
Environment="AGY_NOTIFY=1"
EOF
      if [[ "$ALLOW_SKIP_PERMISSIONS" -eq 1 ]]; then
        echo 'Environment="AGY_ALLOW_SKIP_PERMISSIONS=1"'
      fi
      cat <<EOF
ExecStart=$WORKER_CMD
Restart=on-failure
RestartSec=3
StandardOutput=append:$PROJECT_DIR/.agy_bus/logs/worker.systemd.stdout.log
StandardError=append:$PROJECT_DIR/.agy_bus/logs/worker.systemd.stderr.log

[Install]
WantedBy=default.target
EOF
    } > "$SYSTEMD_UNIT"

    if command -v systemctl >/dev/null 2>&1 && systemctl --user daemon-reload >/dev/null 2>&1; then
      if systemctl --user enable --now "$SYSTEMD_SERVICE_NAME" >/dev/null 2>&1; then
        SERVICE_STATE="active-linux"
      else
        SERVICE_STATE="linux-systemd-fallback"
        echo "⚠️  Written $SYSTEMD_UNIT, but 'systemctl --user enable --now' failed (no user D-Bus session?)."
        echo "   You can run the worker manually in the background or foreground: $WORKER_CMD"
      fi
    else
      SERVICE_STATE="linux-systemd-fallback"
      echo "⚠️  Written $SYSTEMD_UNIT, but 'systemctl --user' is unavailable in this session."
      echo "   In a headless container/WSL without systemd user session, start the worker directly:"
      echo "   nohup $WORKER_CMD > $PROJECT_DIR/.agy_bus/logs/worker.stdout.log 2>&1 &"
    fi
  fi
fi

# Expose `agy-bus` in ~/.local/bin for direct CLI usage
LOCAL_BIN="$HOME/.local/bin"
mkdir -p "$LOCAL_BIN"
ln -sf "$CLI_CMD" "$LOCAL_BIN/agy-bus"

# Sync orchestrator Skill into ~/.gemini/skills/agy-bus-orchestrator by default
SKILL_SRC="$PROJECT_DIR/skills/agy-bus-orchestrator/SKILL.md"
SKILL_DST="$HOME/.gemini/skills/agy-bus-orchestrator/SKILL.md"
SKILL_NOTE="skipped"
if [[ "$INSTALL_SKILL" -eq 1 && -f "$SKILL_SRC" ]]; then
  mkdir -p "$(dirname "$SKILL_DST")"
  cp "$SKILL_SRC" "$SKILL_DST"
  SKILL_NOTE="synced ($SKILL_DST)"
fi

COPIED_NOTE="$(copy_to_clipboard "$MCP_CMD")"

echo ""
case "$SERVICE_STATE" in
  active-macos)
    echo "✅ agy-bus installed and macOS LaunchAgent Worker is running! (dir: ${PROJECT_DIR})"
    ;;
  active-linux)
    echo "✅ agy-bus installed and Linux systemd --user Worker is running! (dir: ${PROJECT_DIR})"
    ;;
  linux-systemd-fallback)
    echo "✅ agy-bus installed (systemd --user service written to ${SYSTEMD_UNIT}, start Worker manually if needed; dir: ${PROJECT_DIR})"
    ;;
  *)
    echo "✅ agy-bus installed (background service skipped; dir: ${PROJECT_DIR})"
    ;;
esac
echo "   CLI symlink: ${LOCAL_BIN}/agy-bus | Orchestrator Skill: ${SKILL_NOTE}"

cat <<EOF

Next Step — Add Local MCP in Gemini Desktop (Task Mode → Connected Apps → Local MCP):
  - Name:                   agy-bus
  - Description:            Local async task bus for agy CLI
  - Command:                ${MCP_CMD} ${COPIED_NOTE}
  - Allow full file access: Checked (or add ${PROJECT_DIR} to Connected Folders)

Diagnostics & Management:
  - Health check:           agy-bus doctor   (or ${CLI_CMD} doctor)
  - Queue status:           agy-bus status
  - View logs:              agy-bus logs [task_id]
  - Restart / Update:       agy-bus restart  |  agy-bus update
  - Prune old logs:         agy-bus clean
  - Uninstall service:      ${PROJECT_DIR}/install.sh --uninstall
EOF
