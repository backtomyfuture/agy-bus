#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"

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

UV_BIN="$(find_bin uv || true)"
if [[ -z "$UV_BIN" ]]; then
  echo "❌ 未检测到 uv，请先安装：brew install uv 或 https://docs.astral.sh/uv/" >&2
  exit 1
fi

AGY_BIN="$(find_bin agy || true)"
if [[ -z "$AGY_BIN" ]]; then
  echo "⚠️  未在 PATH 中检测到 agy，后续运行 Worker 前请安装 agy 或设置 AGY_BIN 环境变量。"
  AGY_BIN="/opt/homebrew/bin/agy"
fi

echo "==> [1/3] 安装依赖并创建虚拟环境..."
"$UV_BIN" --directory "$PROJECT_DIR" sync

echo "==> [2/3] 运行自检测试..."
"$UV_BIN" --directory "$PROJECT_DIR" run --offline pytest -q

echo "==> [3/3] 生成本机 LaunchAgent 配置..."
mkdir -p "$PROJECT_DIR/.agy_bus/logs"
PLIST_TEMPLATE="$PROJECT_DIR/scripts/com.local.agy-bus.worker.plist.example"
PLIST_OUT="$PROJECT_DIR/scripts/com.local.agy-bus.worker.plist"
sed \
  -e "s|__PROJECT_DIR__|$PROJECT_DIR|g" \
  -e "s|__AGY_BIN__|$AGY_BIN|g" \
  "$PLIST_TEMPLATE" > "$PLIST_OUT"

MCP_CMD="$PROJECT_DIR/.venv/bin/agy-bus-mcp"
WORKER_CMD="$PROJECT_DIR/.venv/bin/agy-bus-worker"

cat <<EOF

✅ agy-bus 初始化完成！

1) 在 Gemini 桌面客户端（Task 模式 → Connected Apps → Local MCP）填入：
   - Name:        agy-bus
   - Description: Local async task bus for agy CLI
   - Command:     $MCP_CMD
   - Allow full file access: 保持不勾选（确保本项目位于已连接文件夹内即可）

2) 在常规终端启动后台 Worker（继承完整 PATH / Git / SSH / 钥匙串登录态）：
   $WORKER_CMD

3) （可选）配置 macOS 开机自启 LaunchAgent：
   mkdir -p ~/Library/LaunchAgents
   cp "$PLIST_OUT" ~/Library/LaunchAgents/com.local.agy-bus.worker.plist
   launchctl load -w ~/Library/LaunchAgents/com.local.agy-bus.worker.plist

4) （可选）在 agy 侧同步挂载 MCP 实现双向共享状态：
   "$AGY_BIN" mcp add agy-bus -- "$MCP_CMD"
EOF
