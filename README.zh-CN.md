<div align="center">

<img src="assets/banner.jpg" alt="agy-bus — 面向 macOS Gemini Desktop 的宿主机命令执行 MCP" width="100%" />

<br /><br />

# agy-bus · Host Command MCP

**专为 macOS Gemini Desktop（Task 模式）打造的可靠、可恢复、低上下文开销的宿主机命令执行引擎**

**无需安装 `agy` CLI。**

[![Version](https://img.shields.io/badge/Version-v2.0.3-0EA5E9?style=flat-square)](./CHANGELOG.md)
[![CI](https://img.shields.io/github/actions/workflow/status/backtomyfuture/agy-bus/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/backtomyfuture/agy-bus/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![MCP Stdio](https://img.shields.io/badge/MCP-Stdio%20%C2%B7%206%20Tools-818CF8?style=flat-square)](https://modelcontextprotocol.io/)
[![Platform](https://img.shields.io/badge/Platform-macOS-34D399?style=flat-square)](#快速开始)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg?style=flat-square)](./LICENSE)
[![agy-bus MCP server](https://glama.ai/mcp/servers/backtomyfuture/agy-bus/badges/score.svg)](https://glama.ai/mcp/servers/backtomyfuture/agy-bus)

[English](./README.md) · **简体中文**

[为什么需要？](#为什么需要-agy-bus) · [系统架构](#系统架构) · [快速开始](#快速开始) · [MCP 工具](#mcp-工具列表) · [安全边界](#安全与信任边界) · [CLI 与配置](#cli-与环境变量) · [v0.3 升级指南](#v03--v20-升级与迁移)

</div>

---

## 为什么需要 `agy-bus`？

Gemini Desktop 的 Task 模式非常擅长原生读写本地代码，也能与官方 Git / GitHub MCP 配合。但当它需要**执行真实宿主机命令**——比如 `pytest`、`npm test`、`uv`、`gh`、构建脚本，或者依赖本机 Homebrew `PATH`、真实网络、SSH Agent 与钥匙串时，内置沙箱执行会频繁撞墙。

| 能力维度 | 内置 `client:run_command` | 普通 Stdio Shell MCP | **`agy-bus` v2.0** |
| :--- | :--- | :--- | :--- |
| **真实宿主机 `PATH`、网络、SSH 与钥匙串** | 沙箱受限 | 受限于 MCP 沙箱 | **独立 macOS LaunchAgent Worker 原生执行** |
| **扛住 Gemini 20s MCP 硬超时与重连** | 随调用中断 | stdio 退出即杀子进程 | **生命周期完全解耦 + SQLite WAL 持久恢复** |
| **通过 `/bin/bash -c` 避开 macOS `path_helper` `PATH` 倒挂** | 不适用 | 常见 `bash -lc` 导致倒挂 | **三层确定性环境 + 非登录 `/bin/bash -c`** |
| **多 Git Worktree 并发互斥安全** | 无 | 无 | **同 Git 工作树根严格串行，跨工作树自动并行** |
| **断连重试幂等保护** | 无 | 无 | **支持 `request_id` 去重 + 载荷冲突校验** |
| **大输出内存与管道保护** | 粗暴截断 | 易 OOM 或管道死锁 | **10 MiB 落盘上限 + 有界内存持续排空管道（避免管道缓冲阻塞）** |
| **高信噪比失败诊断** | 原始输出 | 原始输出 | **去 ANSI 连续错误证据窗口 + 精确 `next_read` 行号** |
| **MCP Schema 上下文占用** | 内置 | 参差不齐 | **仅 6 工具、0 Resource，`tools/list` 约 4 KB** |

> [!NOTE]
> **为什么彻底移除 `agy` CLI 后仍沿用 `agy-bus` 名称？**
> v2.0 已 100% 移除了所有 `agy` CLI 编排逻辑，**无需安装 `agy`**。为了保障老用户平滑升级与 MCP Registry 连续性，包名（`agy_bus`）、CLI 入口（`agy-bus` / `agy-bus-mcp` / `agy-bus-worker`）、默认目录（`~/.agy-bus`）、LaunchAgent 标签（`com.local.agy-bus.worker`）和 Registry ID（`io.github.backtomyfuture/agy-bus`）均保持不变。

---

## 系统架构

<img src="assets/architecture.svg" alt="agy-bus v2.0.3 系统架构图" width="100%" />

### 核心工程设计

1. **轻量 Bridge 与单实例 Worker 解耦** — `agy-bus-mcp` 是极简 stdio FastMCP 桥接层，**零子进程派生**，仅读写 `.agy_bus/`。宿主机由单实例 macOS `LaunchAgent`（`agy-bus-worker`，`fcntl.flock` 进程锁保护）全权负责命令执行、POSIX 进程组清理（`SIGTERM → SIGKILL`；不覆盖显式调用 `setsid` 脱离进程组的后代进程）与崩溃恢复（未完成任务标为 `interrupted`，绝不悄悄重跑未知副作用命令）。
2. **针对 Gemini Desktop 实测 20 秒硬超时精准校准** — 实机压测证实 Gemini Desktop 对 Local MCP 单次工具调用存在 `20.0s` 硬超时（`CLIENT_TIMEOUT`）并会强杀 stdio 进程。`run_host_command` 默认同步等待 `15s`、上限钳制在 `AGY_MAX_WAIT_SECONDS=17`（其他 MCP 客户端可上调至 `120s`），在触发客户端超时前稳妥返回，耗时任务继续在后台运行并通过 `get_task_status` / `list_tasks` 无缝接续。
3. **三层确定性宿主机环境模型** — 统一使用 `/bin/bash -c` 执行（绝不用 `-lc`，避免 macOS `/etc/profile` 中 `path_helper` 把 `/usr/bin` 顶到 Homebrew 前面），固定 `stdin=DEVNULL` 且不强行注入 `set -o pipefail`（确保 `... | head` 仍按标准 Bash 语义返回 `0`）：
   - **L1（确定性基础层）**：优先合并 Apple Silicon / Intel Homebrew、`~/.local/bin`、`~/.bun/bin`、`~/.cargo/bin` 并确保排在 `/usr/bin` 之前；剥离 `BASH_ENV`、`ENV`、`CDPATH`、`PROMPT_COMMAND`。
   - **L2（有界登录 Shell 探测层）**：Worker 启动时用 2 秒超时 + 唯一哨兵探针，仅按白名单导入工具链变量（`PATH`、`HOMEBREW_*`、`BUN_INSTALL`、`PNPM_HOME`、`NVM_DIR`、`PYENV_ROOT`、`GOPATH`、`CARGO_HOME`、`RUSTUP_HOME`、`UV_CACHE_DIR`、`VOLTA_HOME`、`ASDF_DATA_DIR`），绝不抓取任意密钥或 Token；失败时优雅降级至 L1，随时可用 `agy-bus refresh-env` 刷新。
   - **L3（项目上下文层）**：在规范化后的 `cwd` 中执行，天然兼容项目内 `.venv`、`node_modules/.bin` 与 `uv run`。

---

## 快速开始

> [!IMPORTANT]
> **安装前请确认以下安全边界与持久化说明：**
> 1. **宿主机用户权限**：Connected Folders **不会**沙箱化 LaunchAgent Worker。Worker 继承启动环境，并以本机当前用户权限及真实 `PATH`、网络、SSH 与钥匙串执行经批准的命令。
> 2. **禁止在命令参数中传递明文密钥 / Token**：命令、输出与元数据会持久化在 `.agy_bus/bus.db` 和 `.agy_bus/logs/task_*.log`（默认 `0700`/`0600`，保留 14 天且至少 50 条）。若存在 v2.0 前遗留的 `0644` 日志，`agy-bus doctor` 会检出并给出软链安全的修复命令。
> 3. **共享 `AGY_BUS_DIR` 信任边界**：本机任何可写 `AGY_BUS_DIR` 的进程均可向 Worker 入队命令。
> 4. **诚实的工具注解**：`run_host_command` 标注为 `destructiveHint=true, openWorldHint=true`，`cancel_task` 标注为 `destructiveHint=true`。

### 1. 一行命令安装并启动 macOS LaunchAgent Worker

```bash
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash
```

安装脚本会自动按需准备 `uv` 与 Python 3.11+、克隆并同步 `~/.agy-bus/.venv`、运行快速自检（加 `--test` 可运行完整 `pytest` 套件）、渲染并加载 `~/Library/LaunchAgents/com.local.agy-bus.worker.plist`（指定 `--no-service` 时完全跳过）、软链 `~/.local/bin/agy-bus`，同时将 `~/.agy-bus/.venv/bin/agy-bus-mcp` 复制到剪贴板。

<details>
<summary>安装选项与本地源码安装</summary>

```bash
# 自定义安装目录、跳过 LaunchAgent、运行完整测试或卸载
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- --dir ~/tools/agy-bus
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- --no-service
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- --test
curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- --uninstall

# 或从本地源码安装
git clone https://github.com/backtomyfuture/agy-bus.git ~/.agy-bus
cd ~/.agy-bus && uv sync && .venv/bin/agy-bus install-service
```

</details>

### 2. 在 Gemini Desktop 中添加 `agy-bus`

打开 **Gemini Desktop → 设置 → Connected Apps → Local MCP → 添加**：

| 配置项 | 填写内容 |
| :--- | :--- |
| **Name** | `agy-bus` |
| **Command** | `~/.agy-bus/.venv/bin/agy-bus-mcp` *（已自动复制到剪贴板）* |
| **Allow full file access** | 勾选 *（或仅将 `~/.agy-bus` 加入 Connected Folders）* |

将以下推荐文本粘贴至 **Description**（执行 `agy-bus doctor` 或 `agy-bus install-service` 时也会打印）：

```text
Host macOS shell command runner for tests, builds, linters, package managers (npm/node/pytest/uv), gh CLI, and host-side scripts that need real host PATH, network, or credentials.
Rules:
- Use run_host_command for host shell execution instead of retrying sandboxed client:run_command when host toolchains, network, or auth are needed.
- Keep using Gemini's native file tools for reading/editing local files, and keep using enabled official MCPs (e.g. Git MCP, GitHub MCP) for operations they cover.
- When command output is truncated or fails, call read_task_output using the returned next_read range instead of re-running the command with grep/tail.
- If a command may have been interrupted by an MCP reconnect, call list_tasks(cwd=...) before re-running commands with side effects.
```

### 3. 自检验证

```bash
agy-bus doctor
```

确认输出全部正常（`worker_alive`、主版本兼容、Homebrew 工具路径、`0700`/`0600` 私有权限、无 plist 漂移）。

<details>
<summary>双模式协作工作流与官方 Git MCP 共存建议</summary>

- **普通对话模式 + GitHub MCP**：适合处理 Issue、PR Review、发布讨论与远程合并。
- **Task 模式 + Connected Folders + `agy-bus`**：适合原生读写本地文件，并用真实宿主机环境跑测试、构建和 CLI 工具。
- **与官方 Git MCP 共存**：默认 Description 尊重已启用的官方 MCP。如果你更习惯通过 `run_host_command` 一条龙执行复合 `git` 命令（如 `git add && git commit && git push`、`--amend`、`--force-with-lease`），可在 Gemini Desktop 设置中按需关闭内置 **Git** MCP。详见 [`docs/workflow.md`](./docs/workflow.md)。

</details>

---

## MCP 工具列表

`agy-bus-mcp` **仅 6 工具、0 Resource，`tools/list` 约 4 KB**（无冗余 `outputSchema`）：

| 工具名 | 参数签名 | 注解 | 用途 |
| :--- | :--- | :--- | :--- |
| `run_host_command` | `command`, `cwd`, `timeout_seconds=120`, `wait_seconds=-1`, `request_id=""` | `readOnly=false`, `destructive=true`, `idempotent=false`, `openWorld=true` | 入队并短暂等待（`-1` → `15s`，含入队在内的端到端预算钳制在 `AGY_MAX_WAIT_SECONDS=17`）；支持 `request_id` 幂等（任务保留期内有效，默认 14 天且至少 50 条）与载荷冲突拦截。 |
| `get_task_status` | `task_id`, `wait_seconds=0` | `readOnly=true`, `destructive=false`, `idempotent=true`, `openWorld=false` | 非阻塞异步等待（`50ms → 100ms → 250ms`），返回状态、`exit_code`、去 ANSI 有界 `summary`、`next_read` 与 `hint`。 |
| `read_task_output` | `task_id`, `start_line=0`, `end_line=0`, `search=""`, `context_lines=3`, `max_chars=4000`, `cursor=""` | `readOnly=true`, `destructive=false`, `idempotent=true`, `openWorld=false` | 读取 1-based 行切片或字面搜索匹配，支持游标确定性分页（含实时无换行 `partial` 读取）；截断失败任务传 `start_line=0` 自动定位错误证据窗口。 |
| `cancel_task` | `task_id` | `readOnly=false`, `destructive=true`, `idempotent=true`, `openWorld=false` | 立即取消 `pending` 任务，或终止 `running` 任务的 POSIX 进程组（`SIGTERM → SIGKILL`；不覆盖显式调用 `setsid` 脱离进程组的后代进程）。 |
| `list_tasks` | `limit=10`, `status=""`, `cwd=""`, `workspace=""` | `readOnly=true`, `destructive=false`, `idempotent=true`, `openWorld=false` | 按 `status`、精确 `cwd` 或已解析的 `workspace_key` 根查询最近任务，用于 MCP 重连或超时后的恢复核对。`workspace` 仅精确匹配已落库的 `workspace_key`，尚未被 Worker 解析的 `pending` 任务及缺少 `workspace_key` 的 v0.3 历史任务不会命中 `workspace=...`；精确目录过滤请继续使用 `cwd=...`。 |
| `get_host_info` | `cwd=""`, `include_path=false` | `readOnly=true`, `destructive=false`, `idempotent=true`, `openWorld=false` | 零子进程实时诊断：Worker 存活与心跳、主版本兼容性、`bus_dir`、`allow_host_commands`、`env_source`、`cwd_allowed` 与纯 `shutil.which` 工具路径解析（`git`/`gh`/`node`/`npm`/`python3`/`uv`）。 |

**MCP `isError` 错误契约：**
- **参数校验与入队前错误返回 `isError=true`**：`invalid_parameters`、入队前 `db_busy`、`request_id_conflict`、`task_not_found`、`invalid_cursor`、`log_unavailable`。
- **入队后轮询遇错返回 `isError=false`**：返回含 `accepted=true`、`task_id`、`status="unknown"`、`poll_error` 的提示对象，要求继续轮询 `get_task_status` 而**不要**重跑命令。
- **命令执行结果返回 `isError=false`**：Shell 非零退出（`failed`）、`timed_out`、`cancelled`、`interrupted` 均作为正常任务状态返回。

<details>
<summary>工具返回内容示例（JSON 文本）</summary>

**1. 截断且达落盘上限的失败任务返回精确 `next_read` 坐标（`run_host_command`，`isError=false`）**

```json
{
  "found": true,
  "task_id": "task_1797915523_0907fd7a",
  "status": "failed",
  "cwd": "/Users/you/project",
  "created_at": "2026-12-22T04:58:43.119+00:00",
  "updated_at": "2026-12-22T04:58:43.281+00:00",
  "workspace_key": "/Users/you/project",
  "exit_code": 1,
  "elapsed_seconds": 0.1,
  "output_lines": 215,
  "log_bytes": 10485760,
  "log_capped": true,
  "readable_lines": 170,
  "truncated": true,
  "summary": "[log capped at 10485760 bytes; 170 readable lines on disk]\nCommand exited with code 1.\n[lines 117-130]\n...\nAssertionError: expected 200 got 500\n...\n...[truncated; use read_task_output]\n...",
  "next_read": {
    "task_id": "task_1797915523_0907fd7a",
    "start_line": 107,
    "end_line": 170
  },
  "log_path": "/Users/you/.agy-bus/.agy_bus/logs/task_1797915523_0907fd7a.log",
  "started_at": "2026-12-22T04:58:43.171+00:00",
  "hint": "Call read_task_output(task_id='task_1797915523_0907fd7a', start_line=107, end_line=170)."
}
```

**2. `request_id` 载荷不一致冲突拦截（`run_host_command`，以 MCP `isError=true` 返回）**

```json
{
  "error": "request_id_conflict",
  "existing_task_id": "task_1797856852_4f777510",
  "message": "request_id 'deploy-step-1' already used with different command/cwd/timeout (existing task_id=task_1797856852_4f777510)"
}
```

**3. 宿主机实时健康诊断（`get_host_info`，`isError=false`）**

```json
{
  "worker_alive": true,
  "bridge_version": "2.0.3",
  "version_compatible": true,
  "bus_dir": "/Users/you/.agy-bus/.agy_bus",
  "max_wait_seconds": 17,
  "default_wait_seconds": 15,
  "tools": {
    "git": "/opt/homebrew/bin/git",
    "gh": "/opt/homebrew/bin/gh",
    "node": "/opt/homebrew/bin/node",
    "npm": "/opt/homebrew/bin/npm",
    "python3": "/opt/homebrew/bin/python3",
    "uv": "/Users/you/.local/bin/uv"
  },
  "allow_host_commands": true,
  "worker_version": "2.0.3",
  "worker_pid": 57990,
  "heartbeat_age_seconds": 4.2,
  "shell": "/bin/zsh",
  "env_source": "login_shell",
  "env_refreshed_at": "2026-12-22T04:58:43.103+00:00",
  "active_tasks": 0,
  "default_task_timeout": 120,
  "queue_ttl": 300
}
```

*未激活（`false`、`0` 或空）时省略的字段：`degraded`、`pending_completions`、`last_persistence_error`、`env_degraded`、`env_degraded_reason`、`quarantined_workspaces`、`allowed_roots`、`allowed_roots_invalid`、`cwd_quarantined`、`tools_unknown`、`cwd_allowed_unknown`，以及 `path`（仅 `include_path=true` 时返回）。传入 `cwd` 且 Worker 在线、`allowed_roots` 有效时，`cwd_allowed` 会显式返回布尔值 `true` 或 `false`（否则返回 `cwd_allowed_unknown: true`）。*

</details>

---

## 安全与信任边界

> [!IMPORTANT]
> **Connected Folders 不会沙箱化 LaunchAgent Worker。**
> `agy-bus-mcp` 严守 Gemini Local MCP 沙箱仅访问 `.agy_bus/`，但后台 `LaunchAgent` Worker 会以当前 macOS 用户权限执行所有经批准的 `run_host_command`（继承真实 `PATH`、网络、SSH 与钥匙串）。请仅在可信工作区启用 `agy-bus`。

- **拒绝虚假安全感（无命令正则黑名单）**：字符串正则拦截极易绕过且误伤正常命令，`agy-bus` 专注明确授权边界、严格文件卫生与可靠进程管控。
- **可选 `AGY_ALLOWED_ROOTS` 目录护栏**：冒号分隔的绝对路径白名单，执行前通过 `os.path.realpath` + `os.path.commonpath` 校验（若配置了非空值但全部无效/相对路径则默认 fail-closed 拒跑）。它用于防止跑错目录，而非操作系统级沙箱。
- **私有权限与软链/FIFO 防御**：`.agy_bus/` 与 `logs/` 强制 `0700`；`bus.db`、`host_state.json`、`worker.lock`、`refresh_env.request`、`mcp_server.log` 与任务日志强制 `0600`。日志路径严格按正则 `^task_\d+_[0-9a-f]{8}$` 推导，并通过 `O_NOFOLLOW | O_NONBLOCK` + `S_ISREG` 校验打开；v2.0 前遗留的 `0644` 日志会由 `agy-bus doctor` 检出并给出软链安全的修复命令。
- **共享 `AGY_BUS_DIR` 与命令持久化**：本机任何可写 `AGY_BUS_DIR` 的进程均可向 Worker 入队命令。请勿在命令参数中传递明文密钥或 Token——命令、输出与元数据会保存在 `bus.db` 和 `logs/task_*.log` 中（保留 14 天且至少 50 条）。
- **紧急总开关**：在 Worker 环境中设置 `AGY_ALLOW_HOST_COMMANDS=0` 即可立即禁止执行命令，无需卸载。

完整威胁模型与漏洞披露说明见 [`SECURITY.md`](./SECURITY.md)。

---

## CLI 与环境变量

### CLI 常用命令

```bash
agy-bus doctor [--json] [--strict] [--read-only]  # 就绪检查：Python、库权限、遗留任务、Worker、工具、服务日志、plist 漂移
agy-bus status [--cwd DIR] [--workspace DIR]  # 查看 Worker 状态与最近任务
agy-bus logs [task_id]      # 跟踪 Worker/MCP 日志或查看指定任务日志
agy-bus install-service     # 渲染（自动保留用户自定义环境变量）并加载 v2.0 LaunchAgent plist
agy-bus refresh-env         # 通知运行中的 Worker 重新探测白名单登录 Shell 环境
agy-bus unlock [DIR|--all]  # 确认孤儿进程退出/无害后手动解除工作区隔离
agy-bus restart             # 重载 LaunchAgent Worker
agy-bus update              # 拉取代码、同步依赖、检查遗留状态并刷新 LaunchAgent
agy-bus clean [--dry-run] [--service-logs] [--service-log-max-bytes N]  # 清理历史终态任务并原地截断服务日志
agy-bus worker | mcp        # 前台运行 Worker 或 stdio MCP 服务
```

> 截断服务日志前请停止所有日志写入进程，否则并发写入可能丢失；可先使用 `--dry-run` 预览。

### 环境变量参考

| 变量名 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `AGY_BUS_DIR` | `~/.local/state/agy-bus` | 运行时状态目录（`bus.db`、`host_state.json`、`worker.lock`、`logs/`） |
| `AGY_POLL_INTERVAL` | `0.5` | 空闲轮询上限秒数（活跃期自适应 `0.05 → 0.1 → 0.25 → 0.5s`） |
| `AGY_MAX_WORKERS` | `2` | 跨不同 Git 工作树根的最大并发任务数（某任务 Git 探测失败时对其父子目录保守串行） |
| `AGY_MAX_WORKSPACE_PROBES_PER_TICK` | `16` | 单轮轮询最多探测 Git 工作树根的唯一待处理 `cwd` 数量（`>= 1`），超出部分延后至下一短轮询周期 |
| `AGY_TASK_TIMEOUT` | `120` | 仅当任务记录缺少显式超时时生效的 Worker 侧回退值（整数 `>= 1` 秒，无 3600 上限）。MCP `run_host_command` 省略 `timeout_seconds` 时固定使用 `120s`（显式传参范围 `0..3600` 秒，`0` 继承 Worker 设置）；若迁移自 v0.3 的 plist 保留了 `AGY_TASK_TIMEOUT=1800`，`agy-bus doctor` 会给出非阻断提示而非静默篡改 |
| `AGY_QUEUE_TTL` | `300` | 排队最大存活秒数，超时自动取消 |
| `AGY_HEARTBEAT_INTERVAL` | `20.0` | Worker 刷新 `host_state.json` 心跳间隔秒数（`>= 1.0`） |
| `AGY_RETENTION_DAYS` | `14` | 自动清理终态任务与日志的保留天数（`>= 0`） |
| `AGY_RETENTION_MIN` | `50` | 自动清理时至少保留的最新任务条数（`>= 0`） |
| `AGY_MAX_LOG_BYTES` | `10485760` | 单任务正文落盘上限（10 MiB），超限后持续排空管道防死锁 |
| `AGY_DEFAULT_WAIT_SECONDS` | `15` | `wait_seconds=-1` 时的默认同步等待秒数 |
| `AGY_MAX_WAIT_SECONDS` | `17` | 含入队在内的端到端同步等待上限（`15..120`；默认 `17s` 避开 Gemini Desktop `20s` 硬超时） |
| `AGY_MCP_DB_BUSY_TIMEOUT_MS` | `2000` | MCP Bridge 的 SQLite 锁等待上限（`100..5000` 毫秒），超时返回可恢复的 `db_busy` |
| `AGY_NOTIFY` | `1` | 是否启用 macOS 通知中心提醒（`0` 关闭） |
| `AGY_NOTIFY_MIN_SECONDS` | `25` | 仅当命令实际运行 `>= 25s` 时弹通知，降低短命令打扰 |
| `AGY_ALLOW_HOST_COMMANDS` | `1` | 设为 `0` 时 Worker 拒绝执行任何命令 |
| `AGY_ALLOWED_ROOTS` | `""` | 可选冒号分隔绝对路径目录护栏 |
| `AGY_SKIP_SHELL_PROBE` | `0` | 设为 `1` 时跳过 L2 登录 Shell 探测，仅使用 L1 基础环境 |

---

## v0.3 → v2.0 升级与迁移

> [!WARNING]
> **破坏性大版本升级**：v2.0 彻底移除了所有 `agy` CLI 编排能力（`enqueue_task`、`get_agy_capabilities`、`agy://capabilities`、预设、模型/Agent/配额与 `agy-bus-orchestrator` Skill）。
>
> **Gemini Desktop 必做操作**：Gemini Desktop 会在本地 CoreData 中持久缓存自定义 Local MCP 的工具列表，且不支持原地编辑服务配置。升级后请务必到 **Gemini Desktop → 设置 → Connected Apps → Local MCP** 中**删除旧的 `agy-bus` 并重新新增**，同时粘贴上文新的 **Description**，使 v2.0 的 6 工具 Schema 生效。

1. **阶段 1 — 更新源码与 `.venv`**：
   - **Git 克隆安装**：执行 `git -C ~/.agy-bus pull --ff-only && uv --directory ~/.agy-bus sync`（或 `agy-bus update`）。
   - **Tarball 安装或一键升级**：重跑 `curl -fsSL https://raw.githubusercontent.com/backtomyfuture/agy-bus/main/install.sh | bash -s -- --dir ~/.agy-bus`（注：tarball 安装下 `agy-bus update` 显式失败并指引重跑安装器是 **`v2.0.2+`** 的行为；旧版 `v0.3–v2.0.1` 会打印 `Skipping git pull` 并跳过源码拉取）。
2. **阶段 2 — 刷新 LaunchAgent 并体检**：运行 `~/.agy-bus/.venv/bin/agy-bus install-service` 并用 `agy-bus doctor` 验证。旧配置中的自定义环境变量（如 `AGY_ALLOWED_ROOTS`、`AGY_TASK_TIMEOUT`）会被自动保留，废弃的 `AGY_BIN` / `AGY_ALLOW_SKIP_PERMISSIONS` 会自动清理（若保留了 `AGY_TASK_TIMEOUT=1800`，`doctor` 仅输出非阻断提示）。
3. **刷新 Gemini Desktop CoreData 缓存**：在 **Gemini Desktop → 设置 → Connected Apps → Local MCP** 中**删除旧的 `agy-bus` 并重新新增**，同时粘贴上文新的 **Description**。*（从 `v2.0.0`/`v2.0.1` 升级到 `v2.0.2` 后，如需 Gemini Desktop 刷新更新后的 `ToolAnnotations`，同样建议删后重加。）*
4. **历史库无损兼容**：旧版 `bus.db` 中的任务记录可继续只读查看（`list_tasks`、`read_task_output`）；若存在遗留 `pending` 的非 shell 任务（`kind='agy'`），Worker 会安全拒跑并标 `failed`（`exit_code: -4`），绝不送入 Bash；无 `queue_expires_at` 的遗留 `pending` `shell` 任务会在迁移时取消（`exit_code: -15`）。
5. **清理旧 Skill（若曾导入）**：执行 `rm -rf ~/.gemini/skills/agy-bus-orchestrator`。
6. **回滚方案**：若仍需 v0.3 的 `agy` CLI 编排，可切换至冻结标签 [`v0.3.0-legacy`](https://github.com/backtomyfuture/agy-bus/tree/v0.3.0-legacy)。

---

## 开发、贡献与协议

```bash
git clone https://github.com/backtomyfuture/agy-bus.git
cd agy-bus
uv sync --frozen
uv run pytest -v
```

CI 会在 `macos-latest` 与 `ubuntu-latest` 的 Python 3.11 / 3.12 / 3.13 矩阵上自动运行 `uv lock --check`、`compileall`、`ruff check`、`bash -n install.sh` 与完整 `pytest`，并包含覆盖最低依赖下限（`mcp==1.30.0`、`pydantic==2.11.0`）和最新兼容区间的 `compat-deps` 矩阵任务。

- 参与贡献请阅读 [`CONTRIBUTING.md`](./CONTRIBUTING.md)。
- 日常运维、故障恢复与排障请阅读 [`docs/workflow.md`](./docs/workflow.md)。
- 版本变更历史见 [`CHANGELOG.md`](./CHANGELOG.md)。

## License

基于 [MIT License](./LICENSE) 开源。
