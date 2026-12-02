#!/usr/bin/env bash
set -euo pipefail

REPO_URL="https://github.com/backtomyfuture/agy-bus.git"
TARBALL_URL="https://github.com/backtomyfuture/agy-bus/archive/refs/heads/main.tar.gz"
export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"

PLIST_LABEL="com.local.agy-bus.worker"
LAUNCH_AGENTS_DIR="$HOME/Library/LaunchAgents"
LAUNCH_PLIST="$LAUNCH_AGENTS_DIR/$PLIST_LABEL.plist"

usage() {
  cat <<'EOF'
用法:
  install.sh [选项]
  curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- [选项]

选项:
  --dir <path>                 指定安装目录（默认：$HOME/.agy-bus，或环境变量 AGY_BUS_INSTALL_DIR）
  --no-service                 仅安装依赖与测试，不安装/启动 macOS LaunchAgent 后台服务
  --service                    安装并启动 macOS LaunchAgent 后台服务（默认已开启，保留兼容）
  --uninstall, --uninstall-service
                               停止并移除 macOS LaunchAgent 后台服务
  -h, --help                   显示本帮助信息
EOF
}

find_bin() {
  local name="$1"
  if command -v "$name" >/dev/null 2>&1; then
    command -v "$name"
    return 0
  fi
  for p in "/opt/homebrew/bin/$name" "/usr/local/bin/$name" "$HOME/.local/bin/$name"; do
    if [[ -x "$p" ]]; then
      echo "$p"
      return 0
    fi
  done
  return 1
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

INSTALL_DIR="${AGY_BUS_INSTALL_DIR:-}"
INSTALL_SERVICE=1
UNINSTALL_SERVICE=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dir)
      if [[ $# -lt 2 || -z "${2:-}" ]]; then
        echo "❌ --dir 需要提供路径参数" >&2
        usage >&2
        exit 1
      fi
      INSTALL_DIR="$2"
      shift 2
      ;;
    --dir=*)
      INSTALL_DIR="${1#--dir=}"
      if [[ -z "$INSTALL_DIR" ]]; then
        echo "❌ --dir 需要提供路径参数" >&2
        usage >&2
        exit 1
      fi
      shift
      ;;
    --service)
      shift
      ;;
    --no-service)
      INSTALL_SERVICE=0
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
      echo "❌ 未知参数：$1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ "$UNINSTALL_SERVICE" -eq 1 ]]; then
  if [[ -f "$LAUNCH_PLIST" ]]; then
    launchctl unload -w "$LAUNCH_PLIST" 2>/dev/null || true
    rm -f "$LAUNCH_PLIST"
    echo "✅ 已卸载后台常驻服务：$LAUNCH_PLIST"
  else
    echo "ℹ️  未找到已安装的后台服务：$LAUNCH_PLIST"
  fi
  exit 0
fi

UV_BIN="$(find_bin uv || true)"
if [[ -z "$UV_BIN" ]]; then
  echo "❌ 未检测到 uv，请先安装：brew install uv" >&2
  exit 1
fi

AGY_BIN="$(find_bin agy || true)"
if [[ -z "$AGY_BIN" ]]; then
  echo "⚠️  未在 PATH 中检测到 agy，启动 Worker 前请先安装并登录 agy。"
  AGY_BIN="/opt/homebrew/bin/agy"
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
  echo "==> [1/3] 获取 agy-bus 源码到 $PROJECT_DIR..."
  GIT_BIN="$(find_bin git || true)"
  if [[ -d "$PROJECT_DIR/.git" && -n "$GIT_BIN" ]]; then
    "$GIT_BIN" -C "$PROJECT_DIR" pull --ff-only
  elif [[ -f "$PROJECT_DIR/pyproject.toml" ]]; then
    curl -fsSL "$TARBALL_URL" | tar -xz -C "$PROJECT_DIR" --strip-components=1
  elif [[ -n "$GIT_BIN" ]]; then
    "$GIT_BIN" clone --depth 1 "$REPO_URL" "$PROJECT_DIR"
  else
    mkdir -p "$PROJECT_DIR"
    curl -fsSL "$TARBALL_URL" | tar -xz -C "$PROJECT_DIR" --strip-components=1
  fi
  STEP_SYNC="2/3"
  STEP_TEST="3/3"
else
  STEP_SYNC="1/2"
  STEP_TEST="2/2"
fi

echo "==> [$STEP_SYNC] 安装依赖并构建虚拟环境..."
"$UV_BIN" --directory "$PROJECT_DIR" sync

echo "==> [$STEP_TEST] 运行自检测试..."
"$UV_BIN" --directory "$PROJECT_DIR" run --offline pytest -q

mkdir -p "$PROJECT_DIR/.agy_bus/logs"
PLIST_TEMPLATE="$PROJECT_DIR/scripts/com.local.agy-bus.worker.plist.example"
PLIST_LOCAL="$PROJECT_DIR/scripts/com.local.agy-bus.worker.plist"
sed \
  -e "s|__PROJECT_DIR__|$PROJECT_DIR|g" \
  -e "s|__AGY_BIN__|$AGY_BIN|g" \
  "$PLIST_TEMPLATE" > "$PLIST_LOCAL"

MCP_CMD="$PROJECT_DIR/.venv/bin/agy-bus-mcp"
WORKER_CMD="$PROJECT_DIR/.venv/bin/agy-bus-worker"

if [[ "$INSTALL_SERVICE" -eq 1 ]]; then
  mkdir -p "$LAUNCH_AGENTS_DIR"
  launchctl unload -w "$LAUNCH_PLIST" 2>/dev/null || true
  cp "$PLIST_LOCAL" "$LAUNCH_PLIST"
  launchctl load -w "$LAUNCH_PLIST"
fi

COPIED_NOTE=""
if command -v pbcopy >/dev/null 2>&1; then
  printf "%s" "$MCP_CMD" | pbcopy && COPIED_NOTE="（已自动复制到剪贴板，直接 Cmd+V 即可）"
fi

if [[ "$INSTALL_SERVICE" -eq 1 ]]; then
  cat <<EOF

✅ agy-bus 安装完成，后台常驻 Worker 服务已在运行！（目录：${PROJECT_DIR}，开机自启）

仅剩最后 1 步：打开 Gemini 桌面客户端（Task 模式 → Connected Apps → Local MCP）
  - Name:                   agy-bus
  - Description:            Local async task bus for agy CLI
  - Command:                ${MCP_CMD} ${COPIED_NOTE}
  - Allow full file access: 勾选（如不希望开启全盘文件访问，也可将 ${PROJECT_DIR} 添加到 Connected Folders）

如需卸载后台服务：${PROJECT_DIR}/install.sh --uninstall
EOF
else
  cat <<EOF

✅ agy-bus 安装完成（已跳过后台服务，目录：${PROJECT_DIR}）

仅剩最后 1 步：打开 Gemini 桌面客户端（Task 模式 → Connected Apps → Local MCP）
  - Name:                   agy-bus
  - Description:            Local async task bus for agy CLI
  - Command:                ${MCP_CMD} ${COPIED_NOTE}
  - Allow full file access: 勾选（如不希望开启全盘文件访问，也可将 ${PROJECT_DIR} 添加到 Connected Folders）

前台试跑 Worker：${WORKER_CMD}
如需安装并启动后台服务：${PROJECT_DIR}/install.sh
EOF
fi
