#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"

PLIST_LABEL="com.local.agy-bus.worker"
LAUNCH_AGENTS_DIR="$HOME/Library/LaunchAgents"
LAUNCH_PLIST="$LAUNCH_AGENTS_DIR/$PLIST_LABEL.plist"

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

if [[ "${1:-}" == "--uninstall-service" ]]; then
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

echo "==> [1/2] 安装依赖并构建虚拟环境..."
"$UV_BIN" --directory "$PROJECT_DIR" sync

echo "==> [2/2] 运行自检测试..."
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

if [[ "${1:-}" == "--service" ]]; then
  mkdir -p "$LAUNCH_AGENTS_DIR"
  launchctl unload -w "$LAUNCH_PLIST" 2>/dev/null || true
  cp "$PLIST_LOCAL" "$LAUNCH_PLIST"
  launchctl load -w "$LAUNCH_PLIST"
  echo "✅ 后台常驻 Worker 服务已启动（开机自启）：$LAUNCH_PLIST"
fi

COPIED_NOTE=""
if command -v pbcopy >/dev/null 2>&1; then
  printf "%s" "$MCP_CMD" | pbcopy && COPIED_NOTE="（已自动复制到剪贴板，直接 Cmd+V 即可）"
fi

cat <<EOF

✅ agy-bus 安装完成！

第 1 步：打开 Gemini 桌面客户端（Task 模式 → Connected Apps → Local MCP）
  - Name:                   agy-bus
  - Description:            Local async task bus for agy CLI
  - Command:                $MCP_CMD $COPIED_NOTE
  - Allow full file access: 保持不勾选

第 2 步：启动后台 Worker（二选一）
  - 前台试跑：  $WORKER_CMD
  - 后台常驻：  ./install.sh --service
  - 卸载常驻：  ./install.sh --uninstall-service
EOF
