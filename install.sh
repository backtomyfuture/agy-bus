#!/usr/bin/env bash
set -euo pipefail
unset CDPATH

REPO_URL="${AGY_BUS_REPO_URL:-https://github.com/backtomyfuture/agy-bus.git}"
TARBALL_URL="${AGY_BUS_TARBALL_URL:-https://github.com/backtomyfuture/agy-bus/archive/refs/heads/main.tar.gz}"
UV_INSTALL_URL="https://astral.sh/uv/install.sh"

export PATH="$HOME/.local/bin:$HOME/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

OS_NAME="$(uname -s)"
if [[ "$OS_NAME" != "Darwin" ]]; then
  echo "❌ agy-bus currently supports macOS only." >&2
  exit 1
fi

PLIST_LABEL="com.local.agy-bus.worker"
LAUNCH_AGENTS_DIR="$HOME/Library/LaunchAgents"
LAUNCH_PLIST="$LAUNCH_AGENTS_DIR/$PLIST_LABEL.plist"

usage() {
  cat <<'EOF'
Usage / 用法:
  install.sh [options]
  curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- [options]

Options / 选项:
  --dir <path>                 Install directory (default: $HOME/.agy-bus, or env AGY_BUS_INSTALL_DIR)
  --no-service                 Skip installing, writing, and starting macOS LaunchAgent service
  --service                    Install and start macOS LaunchAgent service (enabled by default)
  --test                       Run the full pytest suite inside the install directory after syncing
  --uninstall, --uninstall-service
                               Stop and remove the macOS LaunchAgent service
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
  if [[ "$p" == "~" || "$p" == "~/"* ]]; then
    p="${p/#\~/$HOME}"
  fi
  if [[ -d "$p" ]]; then
    (cd -- "$p" && pwd) || return 1
  else
    local parent base parent_abs
    parent="$(dirname -- "$p")" || return 1
    base="$(basename -- "$p")" || return 1
    mkdir -p -- "$parent" || return 1
    parent_abs="$(cd -- "$parent" && pwd)" || return 1
    if [[ "$parent_abs" == "/" ]]; then
      printf '/%s\n' "$base"
    else
      printf '%s/%s\n' "$parent_abs" "$base"
    fi
  fi
}

is_agy_bus_project_dir() {
  local dir="$1"
  [[ -d "$dir" && -f "$dir/pyproject.toml" && -f "$dir/src/agy_bus/__init__.py" ]] || return 1
  awk '
    /^[[:space:]]*\[project\][[:space:]]*$/ { in_project=1; next }
    /^[[:space:]]*\[/ { in_project=0 }
    in_project && /^[[:space:]]*name[[:space:]]*=[[:space:]]*"agy-bus"[[:space:]]*$/ { found=1; exit 0 }
    END { exit(found ? 0 : 1) }
  ' "$dir/pyproject.toml"
}

normalize_git_url() {
  local url="$1"
  url="${url%/}"
  url="${url%.git}"
  printf '%s' "$url"
}

is_expected_repo_url() {
  local origin_url="$1"
  local norm_origin norm_repo origin_lower
  norm_origin="$(normalize_git_url "$origin_url")"
  norm_repo="$(normalize_git_url "$REPO_URL")"
  if [[ -n "$norm_repo" && "$norm_origin" == "$norm_repo" ]]; then
    return 0
  fi
  origin_lower="$(printf '%s' "$norm_origin" | tr '[:upper:]' '[:lower:]')"
  case "$origin_lower" in
    https://github.com/backtomyfuture/agy-bus|\
    git@github.com:backtomyfuture/agy-bus|\
    ssh://git@github.com/backtomyfuture/agy-bus)
      return 0
      ;;
  esac
  return 1
}

_TARBALL_STAGE_DIR=""
cleanup_tarball_stage() {
  if [[ -n "${_TARBALL_STAGE_DIR:-}" && -d "$_TARBALL_STAGE_DIR" ]]; then
    rm -rf "$_TARBALL_STAGE_DIR"
  fi
  _TARBALL_STAGE_DIR=""
}

install_from_tarball() {
  local target_dir="$1"
  local entry name name_lower dest
  _TARBALL_STAGE_DIR="$(mktemp -d "${TMPDIR:-/tmp}/agy-bus-stage.XXXXXX")"
  trap cleanup_tarball_stage EXIT

  download_to_stdout "$TARBALL_URL" | tar -xz -C "$_TARBALL_STAGE_DIR" --strip-components=1

  if ! is_agy_bus_project_dir "$_TARBALL_STAGE_DIR"; then
    echo "❌ Downloaded tarball from $TARBALL_URL is not a valid agy-bus project archive." >&2
    exit 1
  fi

  mkdir -p -- "$target_dir"
  while IFS= read -r -d '' entry; do
    name="$(basename -- "$entry")"
    name_lower="$(printf '%s' "$name" | tr '[:upper:]' '[:lower:]')"
    case "$name_lower" in
      .agy_bus|.venv|.git)
        continue
        ;;
    esac
    dest="$target_dir/$name"
    if [[ -L "$dest" || ( -e "$dest" && ! -d "$dest" ) ]]; then
      rm -f -- "$dest"
    fi
    cp -R -- "$entry" "$target_dir/"
  done < <(find "$_TARBALL_STAGE_DIR" -mindepth 1 -maxdepth 1 -print0)

  cleanup_tarball_stage
  trap - EXIT
}

copy_to_clipboard() {
  local text="$1"
  if [[ "${AGY_SKIP_CLIPBOARD:-0}" == "1" ]]; then
    return 0
  fi
  if command -v pbcopy >/dev/null 2>&1; then
    if printf "%s" "$text" | pbcopy 2>/dev/null; then
      echo "（已复制到剪贴板 / copied to clipboard via pbcopy）"
      return 0
    fi
  fi
  return 0
}

INSTALL_DIR="${AGY_BUS_INSTALL_DIR:-}"
INSTALL_SERVICE=1
RUN_TESTS=0
UNINSTALL_SERVICE=0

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
    --test)
      RUN_TESTS=1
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
  if [[ -f "$LAUNCH_PLIST" ]]; then
    launchctl unload -w "$LAUNCH_PLIST" 2>/dev/null || true
    rm -f "$LAUNCH_PLIST"
    echo "✅ Removed macOS LaunchAgent service: $LAUNCH_PLIST"
  else
    echo "ℹ️  No installed LaunchAgent service found: $LAUNCH_PLIST"
  fi
  exit 0
fi

if [[ "$INSTALL_DIR" == *$'\n'* ]]; then
  echo "❌ --dir path must not contain newlines." >&2
  exit 1
fi

SCRIPT_SOURCE="${BASH_SOURCE[0]:-}"
SCRIPT_DIR=""
if [[ -n "$SCRIPT_SOURCE" && -f "$SCRIPT_SOURCE" ]]; then
  SCRIPT_DIR="$(cd -- "$(dirname -- "$SCRIPT_SOURCE")" && pwd)"
fi

NEED_FETCH=0
if [[ -n "$INSTALL_DIR" ]]; then
  PROJECT_DIR="$(resolve_abs_path "$INSTALL_DIR")"
  if [[ -z "$SCRIPT_DIR" ]] || ! is_agy_bus_project_dir "$SCRIPT_DIR" || [[ "$PROJECT_DIR" != "$SCRIPT_DIR" ]]; then
    NEED_FETCH=1
  fi
elif [[ -n "$SCRIPT_DIR" ]] && is_agy_bus_project_dir "$SCRIPT_DIR"; then
  PROJECT_DIR="$SCRIPT_DIR"
else
  PROJECT_DIR="$(resolve_abs_path "$HOME/.agy-bus")"
  NEED_FETCH=1
fi

if [[ "$NEED_FETCH" -eq 1 ]]; then
  if [[ -e "$PROJECT_DIR" || -L "$PROJECT_DIR" ]]; then
    if [[ ! -d "$PROJECT_DIR" ]]; then
      echo "❌ Refusing to install into non-directory path: $PROJECT_DIR" >&2
      exit 1
    fi
    if ! first_entry="$(find -H "$PROJECT_DIR" -mindepth 1 -maxdepth 1 -print -quit 2>/dev/null)"; then
      echo "❌ Failed to inspect target directory (permission denied or unreadable): $PROJECT_DIR" >&2
      exit 1
    fi
    if [[ -n "$first_entry" ]] && ! is_agy_bus_project_dir "$PROJECT_DIR"; then
      echo "❌ Refusing to overwrite unrecognized non-empty directory: $PROJECT_DIR" >&2
      echo "   Expected an empty directory or an existing agy-bus checkout (pyproject.toml with name = \"agy-bus\" and src/agy_bus/__init__.py)." >&2
      exit 1
    fi
  fi
fi

UV_BIN="$(bootstrap_uv)"

if [[ "$NEED_FETCH" -eq 1 ]]; then
  echo "==> [1/3] Fetching agy-bus source into $PROJECT_DIR..."
  if [[ -n "${AGY_BUS_GIT_BIN+x}" ]]; then
    GIT_BIN="$AGY_BUS_GIT_BIN"
  else
    GIT_BIN="$(find_bin git || true)"
  fi
  if is_agy_bus_project_dir "$PROJECT_DIR" && [[ -e "$PROJECT_DIR/.git" ]] && [[ -n "$GIT_BIN" ]]; then
    git_toplevel="$("$GIT_BIN" -C "$PROJECT_DIR" rev-parse --show-toplevel 2>/dev/null || true)"
    if [[ -z "$git_toplevel" || ! -d "$git_toplevel" ]]; then
      echo "❌ Invalid git repository at $PROJECT_DIR; refusing to run git pull." >&2
      exit 1
    fi
    proj_real="$(cd -- "$PROJECT_DIR" && pwd -P)"
    toplevel_real="$(cd -- "$git_toplevel" && pwd -P)"
    if [[ ! "$proj_real" -ef "$toplevel_real" ]]; then
      echo "❌ Refusing to pull mismatched git repository root ($toplevel_real != $proj_real)." >&2
      exit 1
    fi
    branch_ref="$("$GIT_BIN" -C "$PROJECT_DIR" symbolic-ref --quiet HEAD 2>/dev/null || true)"
    if [[ -z "$branch_ref" || "$branch_ref" != refs/heads/* ]]; then
      echo "❌ $PROJECT_DIR is in detached HEAD state. Switch to a branch before updating." >&2
      exit 1
    fi
    branch_name="${branch_ref#refs/heads/}"
    remote_name="$("$GIT_BIN" -C "$PROJECT_DIR" config --get "branch.${branch_name}.remote" 2>/dev/null || true)"
    if [[ -z "$remote_name" ]]; then
      if "$GIT_BIN" -C "$PROJECT_DIR" remote get-url origin >/dev/null 2>&1; then
        remote_name="origin"
      fi
    fi
    if [[ -z "$remote_name" ]]; then
      echo "❌ No valid pull remote configured for branch '$branch_name' in $PROJECT_DIR (and no 'origin' remote found)." >&2
      exit 1
    fi
    remote_urls="$("$GIT_BIN" -C "$PROJECT_DIR" remote get-url --all -- "$remote_name" 2>/dev/null || true)"
    if [[ -z "$remote_urls" ]]; then
      echo "❌ Remote '$remote_name' has no fetch URLs configured in $PROJECT_DIR." >&2
      exit 1
    fi
    while IFS= read -r fetch_url; do
      if [[ -z "$fetch_url" ]] || ! is_expected_repo_url "$fetch_url"; then
        echo "❌ Refusing to pull unexpected fetch URL '$fetch_url' for remote '$remote_name' in $PROJECT_DIR (expected agy-bus or $REPO_URL)." >&2
        exit 1
      fi
    done <<< "$remote_urls"
    "$GIT_BIN" -C "$PROJECT_DIR" pull --ff-only
  elif is_agy_bus_project_dir "$PROJECT_DIR"; then
    install_from_tarball "$PROJECT_DIR"
  elif [[ -n "$GIT_BIN" ]]; then
    "$GIT_BIN" clone --depth 1 "$REPO_URL" "$PROJECT_DIR"
  else
    install_from_tarball "$PROJECT_DIR"
  fi
  STEP_SYNC="2/3"
  STEP_TEST="3/3"
else
  STEP_SYNC="1/2"
  STEP_TEST="2/2"
fi

echo "==> [$STEP_SYNC] Syncing dependencies and virtual environment with uv..."
"$UV_BIN" --directory "$PROJECT_DIR" sync

if [[ "$RUN_TESTS" -eq 1 ]]; then
  echo "==> [$STEP_TEST] Running pytest suite in $PROJECT_DIR..."
  (
    cd "$PROJECT_DIR"
    "$PROJECT_DIR/.venv/bin/pytest" -q tests/
  )
else
  echo "==> [$STEP_TEST] Running quick installation self-check..."
  (
    cd "$PROJECT_DIR"
    "$PROJECT_DIR/.venv/bin/python" -c '
import sqlite3, tempfile
from pathlib import Path
import agy_bus, agy_bus.cli, agy_bus.db, agy_bus.env, agy_bus.mcp_server, agy_bus.output, agy_bus.worker
with tempfile.TemporaryDirectory(prefix="agy_bus_selfcheck_") as td:
    db_path = agy_bus.db.init_db(Path(td) / "bus")
    assert db_path.is_file()
    with sqlite3.connect(str(db_path)) as conn:
        mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
        assert str(mode).lower() == "wal"
print(f"Self-check OK: agy-bus {agy_bus.__version__}")
'
  )
  for bin_name in agy-bus agy-bus-mcp agy-bus-worker; do
    if [[ ! -x "$PROJECT_DIR/.venv/bin/$bin_name" ]]; then
      echo "❌ Missing executable entry point: $PROJECT_DIR/.venv/bin/$bin_name" >&2
      exit 1
    fi
  done
fi

mkdir -p -m 700 "$PROJECT_DIR/.agy_bus" "$PROJECT_DIR/.agy_bus/logs"

MCP_CMD="$PROJECT_DIR/.venv/bin/agy-bus-mcp"
CLI_CMD="$PROJECT_DIR/.venv/bin/agy-bus"
SERVICE_STATE="skipped"

if [[ "$INSTALL_SERVICE" -eq 1 ]]; then
  "$CLI_CMD" install-service --dir "$PROJECT_DIR"
  SERVICE_STATE="active-macos"
else
  echo "==> Skipping macOS LaunchAgent installation (--no-service)."
fi

# Expose `agy-bus` in ~/.local/bin for direct CLI usage
LOCAL_BIN="$HOME/.local/bin"
mkdir -p "$LOCAL_BIN"
ln -sf "$CLI_CMD" "$LOCAL_BIN/agy-bus"

COPIED_NOTE="$(copy_to_clipboard "$MCP_CMD")"

echo ""
case "$SERVICE_STATE" in
  active-macos)
    echo "✅ agy-bus · Host Command MCP v2.0 installed and LaunchAgent Worker is running! (dir: ${PROJECT_DIR})"
    ;;
  *)
    echo "✅ agy-bus · Host Command MCP v2.0 installed (LaunchAgent skipped; dir: ${PROJECT_DIR})"
    echo "   Install service later: ${CLI_CMD} install-service --dir ${PROJECT_DIR}"
    ;;
esac
echo "   CLI symlink: ${LOCAL_BIN}/agy-bus"
echo "   No agy CLI required."

cat <<EOF

Step 2 — Add Local MCP in Gemini Desktop App (Task Mode → Connected Apps → Local MCP):
  - Name:                   agy-bus
  - Command:                ${MCP_CMD} ${COPIED_NOTE}
  - Allow full file access: Checked (or add ${PROJECT_DIR} to Connected Folders)
  - Description:            (printed above by install-service; also shown by \`agy-bus doctor\`)

Diagnostics & Management:
  - Health check:           agy-bus doctor   (or ${CLI_CMD} doctor)
  - Queue status:           agy-bus status [--cwd <dir>]
  - Refresh host env:       agy-bus refresh-env
  - View logs:              agy-bus logs [task_id]
  - Restart / Update:       agy-bus restart  |  agy-bus update
  - Prune old logs:         agy-bus clean
  - Uninstall service:      ${PROJECT_DIR}/install.sh --uninstall
EOF
