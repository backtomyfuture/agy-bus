# agy-bus

一个轻量级本地异步任务总线（**Stdio MCP Server + 后台并发 Worker**），用于在 macOS 上把 **Gemini 桌面客户端（Task 模式）** 与终端 **`agy` CLI** 解耦串联：

- **Gemini 客户端** 负责需求拆解、架构规划、派单与代码审查；
- **后台 `agy` Worker** 负责重度编码、多仓库并发执行与批量任务；
- **零全盘权限**：MCP Server 只读写位于已连接文件夹内的 SQLite（WAL）与日志，无需给 Gemini 客户端勾选 `Allow full file access`。

## 架构设计

```text
Gemini Desktop (Local MCP Sandbox)
        │  enqueue_task / get_task_status / list_tasks / cancel_task
        ▼
  agy-bus-mcp  ──(read/write)──▶  .agy_bus/bus.db (SQLite WAL) + .agy_bus/logs/
                                         ▲
                                         │  atomic claim (per-cwd mutex)
                                         │
  agy-bus-worker (常规终端 / LaunchAgent，继承完整 PATH / Git / SSH / Keychain)
        │
        ▼  subprocess: agy -p ... --output-format json --mode ... [--sandbox] [--conversation ...]
     agy CLI
```

### 核心特性
- **同目录串行互斥，不同目录并发**：`claim_next_task()` 通过 `BEGIN IMMEDIATE` 原子抢占任务，跳过正在执行的 `cwd`，避免两个 `agy` 同时修改同一 Git 仓库。
- **传引用不传全文**：MCP 默认只返回任务状态、退出码、会话 ID、`<= 1500` 字精简摘要和日志文件路径，避免长输出撑爆客户端上下文。
- **异常自动恢复**：Worker 启动时自动将异常中断遗留的 `running` 任务标记为 `failed`。
- **兼容 `agy` 多种输出**：自动解析单行 JSON、多行 NDJSON 与纯文本降级，提取 `conversation_id` 供续接会话。

## 3 步快速开始

### 前置依赖
- macOS + Python 3.11+
- [`uv`](https://docs.astral.sh/uv/)（`brew install uv`）
- 已登录的 [`agy` CLI](https://antigravity.google)（已在 `agy 1.5.21` 实测验证）

### 第 1 步：克隆到 Gemini 已连接文件夹并一键初始化

> **重要**：请把仓库克隆到你在 Gemini 客户端中已授权的 **Connected Folder** 内（这样无需开启全盘文件访问权限）。

```bash
cd <你的-Gemini-已连接文件夹>
git clone https://github.com/backtomyfuture/agy-bus.git
cd agy-bus
chmod +x scripts/setup.sh
./scripts/setup.sh
```

`scripts/setup.sh` 会自动安装依赖、运行自检测试、生成本机 LaunchAgent 配置，并打印可直接复制的绝对路径。

### 第 2 步：在 Gemini 桌面客户端添加 Local MCP

打开 Gemini 客户端 **Task 模式 → Connected Apps → Local MCP**，填入脚本打印的信息：

- **Name**：`agy-bus`
- **Description**：`Local async task bus for agy CLI`
- **Command**：`<项目绝对路径>/.venv/bin/agy-bus-mcp`
- **Allow full file access**：**保持不勾选**

> **为什么不填 `uv run`？** 在未勾选 `Allow full file access` 的沙箱中，`uv` 会尝试访问 `~/.cache/uv` 而被拦截；直接指向 `.venv/bin/agy-bus-mcp` 可免去 `uv` 依赖且毫秒级握手。

### 第 3 步：在常规终端启动后台 Worker

```bash
<项目绝对路径>/.venv/bin/agy-bus-worker
```

如需开机自动后台运行，按 `setup.sh` 输出的提示加载生成的 `LaunchAgent` 即可：

```bash
mkdir -p ~/Library/LaunchAgents
cp scripts/com.local.agy-bus.worker.plist ~/Library/LaunchAgents/
launchctl load -w ~/Library/LaunchAgents/com.local.agy-bus.worker.plist
```

## MCP 工具列表

| 工具 | 说明 |
| --- | --- |
| `enqueue_task(prompt, cwd, mode="accept-edits", use_sandbox=True, conversation_id="")` | 校验路径并入队，毫秒级返回 `task_id`、`status`、`log_path` |
| `get_task_status(task_id, include_log_tail=False, tail_lines=40)` | 查询状态、退出码、精简摘要、会话 ID 与日志路径；按需附带日志末尾 |
| `list_tasks(limit=10, status="")` | 列出最近任务概览（含截取后的 prompt 预览） |
| `cancel_task(task_id)` | 取消尚处于 `pending` 状态的任务 |

## 常用环境变量（Worker 侧）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `AGY_BUS_DIR` | `<项目目录>/.agy_bus` | SQLite 数据库与日志目录 |
| `AGY_BIN` | 自动探测（`which agy`） | `agy` CLI 可执行文件路径 |
| `AGY_POLL_INTERVAL` | `1.5` | 队列轮询间隔（秒） |
| `AGY_MAX_WORKERS` | `2` | 最大并发执行线程数 |
| `AGY_TASK_TIMEOUT` | `1800` | 单任务超时时间（秒） |
| `AGY_NOTIFY` | `1` | 完成后发送 macOS 原生通知（`0` 关闭） |

## 可选：在 `agy` 侧挂载 `agy-bus`（双向共享状态）

```bash
agy mcp add agy-bus -- <项目绝对路径>/.venv/bin/agy-bus-mcp
```

## 常见问题排查

- **Gemini 客户端点 Next 一直卡住**：先彻底退出客户端（`Cmd + Q`）再重启以重置本地 MCP 管理器；同时确保项目使用的是 `pyproject.toml` 中锁定的 `mcp>=1.6.0,<2.0.0`（稳定版 `FastMCP`）。
- **Worker 执行报错 `authentication required`**：请确认 Worker 是在常规 macOS 终端或 LaunchAgent 中启动，并且已在该终端执行过 `agy` 完成登录。
- **运行自动化测试**：
  ```bash
  uv run --offline pytest -v
  ```

## License

[MIT](./LICENSE)
