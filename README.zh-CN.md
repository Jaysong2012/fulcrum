# ⚡ Fulcrum

[English](README.md) · 简体中文

> “给我一个支点，我就能撬动地球。”

Fulcrum 是**三层分立的单工作站超级 Agent 工作台内核**：**Layer 1 通道与 0-Token 快速面**承载 Web、微信、飞书及自定义渠道的即时态势面板（`/board`、`/team`、`/done`、`/projects`）、`#N` 秒批与消息撤回急停；**Layer 2 多实例 `LeaderPool` + 同群公开滑窗**支持多项目（`owner:project:<id>`）/多主题/多渠道并发分片编排与物理隔离；**Layer 3 读写分级动态 `WorkerPool` + 一等项目多仓隔离 + `TopicCoordinator` + `required_checks` 熔断 + L1/L2/L3 硬护栏**在总并发与写配额双闸门内按需拉起并验收本机多类编程 CLI（**Claude Code**、**OpenAI Codex**、**Google Gemini CLI** 或自定义 `AgentCliAdapter` 插件），跨多仓联合改码时默认自动为每个可写 Git 仓库建立独立隔离 Worktree。你只需交代目标、可用资料与保留决定的边界，助理即可自主分派、协调、验收并把结果送回原对话。

例如，你可以说：“比较这三份供应商报价，周一前到货最重要，给我一段采购建议。下单前问我。”如果只有一家能按期到货，助理直接给出建议。如果按期到货会超出你的预算，它会列出差价和交期，请你取舍。你明确禁止的操作，助理必须停止。

用微信或飞书私聊已绑定的助理，就能交代目标，在原对话收到需要你决定的问题、回复签批并接收结果。工作由你的电脑执行。本机 Web 驾驶舱提供引导配置、助理对话、执行记录和动态多 CLI 实例监控。

[![MIT 许可证](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/Python-3.9%2B-blue.svg)](pyproject.toml)
[![Platform](https://img.shields.io/badge/Platform-macOS%20%7C%20Linux%20%7C%20WSL2-brightgreen.svg)](docs/QUICKSTART.zh-CN.md)

![Fulcrum 三层态势驾驶舱](docs/assets/cockpit-instances.png)

<details>
<summary>📸 更多控制台截图（助理对话 · 异构 Worker 与三权分立 · L2 决策收件箱 · 自动化与黑板）</summary>

![助理对话与 0-Token 态势板](docs/assets/cockpit-chat.png)
![异构动态 Worker 与角色裁决流](docs/assets/cockpit-workers.png)
![L2 例外驱动决策收件箱](docs/assets/cockpit-decisions.png)
![自动化、四态事项与 Topic 协调锁](docs/assets/cockpit-ops.png)

</details>

## 快速开始（[👉 3 分钟朋友上手速查卡](docs/QUICKSTART.zh-CN.md)）

> **支持平台**：**macOS / Linux / Windows WSL2**（暂不支持原生 Windows）。核心内核仅依赖 Python 3.9+ 标准库，直接提供 Web 驾驶舱与终端 `fulcrum chat`，无需前端构建。

### 方式一：一键安装并后台常驻（推荐，`uv` 或 `pipx`）

```sh
# 使用 uv（推荐，如需微信/飞书绑定带上 [all]；纯核心可去掉 [all]）
uv tool install "fulcrum-os[all] @ git+https://github.com/Jaysong2012/fulcrum.git"

# 或使用 pipx：
# pipx install "fulcrum-os[all] @ git+https://github.com/Jaysong2012/fulcrum.git"

# 安装并启动开机自动运行的系统后台服务（macOS launchd / Linux systemd --user）
fulcrum service install

# 随时终端对话（自动连上后台服务）
fulcrum chat
```

### 方式二：从源码直接运行

```sh
mkdir -p ~/workspace && cd ~/workspace
git clone https://github.com/Jaysong2012/fulcrum.git
cd fulcrum
python3 -m fulcrum serve
```

Web 只监听本机回环地址，默认 `127.0.0.1:7788`。首次配置和日常对话都可以在本机浏览器完成；设置 `adapters.web.auth_token` 可为本机访问增加 Bearer 鉴权。远程测试时，可在自己的电脑上执行 `ssh -N -L 127.0.0.1:7788:127.0.0.1:7788 用户@服务器`，再打开下方地址。旧配置若监听了外部网卡，请将 `adapters.web.host` 改为 `127.0.0.1` 或 `::1` 后重启。

1. 打开 **http://127.0.0.1:7788**。新实例初始化及在「设置」触发「重新检测本机 CLI」时，默认在隔离空临时目录中并发探活 Claude Code 与 Codex（每个 CLI 最长等待 30 秒，可能计入原账号用量）。验证通过的 CLI 直接沿用已有登录态、连接地址和默认模型；多引擎同时可用时以 `execution.default_agent`（默认 `claude`，并回退到可用引擎）作为默认执行器，任意任务或角色预设都可动态选用其他已注册 CLI（`claude`、`codex`、`gemini` 或自定义插件）。如需对全量已注册 CLI（含 Gemini CLI 与自定义插件）执行实时探活，可使用 `fulcrum agents probe`、`/agents probe` 或 Web **动态实例 → 探活全部 CLI**（`AgentCliRegistry.probe_all()`）。
2. 如果检测未通过，可在运行 Fulcrum 的系统账号下完成 CLI 登录，然后在「设置」点击 **重新检测本机 CLI**。如需为 Claude Code 或 Codex 配置托管网关，填写 **Base URL、API Key、模型名** 并勾选 `Messages`（Claude Code）和/或 `Responses`（Codex），再点 **保存并准备环境**。内核会复用已安装的 CLI，缺失时通过 npm 安装。默认配置为个人助理（`fleet.chief`）、最大并发动态实例 `execution.max_concurrent_workers: 3`、`full_auto` 权限与 `~/workspace`。
3. 就绪后直接进入 **助理对话**。发消息交代目标即可，待决问题与最终交付回到同一对话；侧栏 **执行记录** 查看委托批次与报告，**动态实例** 实时监控和操控运行中的多 CLI 实例。

试用时可以问「请读 fulcrum 仓库的 README，告诉我这个项目做什么、怎么启动」。上述检出位置在默认工作区内；其他位置的 Git 仓库可直接提供绝对路径，内核会自动建立隔离工作树。

远程试用建议在 `tmux` 中保持服务运行。若本机 7788 端口被占用，将 SSH 本地转发端口改为 7789 并访问 `http://127.0.0.1:7789`。网关只选 `Responses` 时，填写 Codex 可直接追加 `/responses` 的前缀（通常以 `/v1` 结尾）；若两个协议使用不同前缀或模型名，分别添加两个单协议网关即可。

---

## 最小配置与旧配置自动迁移

CLI 按 `--config`、`FULCRUM_CONFIG`、已有的 `./config.json`、`~/.fulcrum/config.json` 顺序解析配置文件。Fulcrum 以 `0600` 权限落盘并保留网关密钥的 `${ENV_VAR}` 占位符。完整示例见 [config.example.json](config.example.json)。

```json
{
  "node_name": "local-workstation",
  "workspace_root": "~/workspace",
  "agents": {
    "claude": { "enabled": true, "bin": "claude", "default_model": "", "gateway_protocols": ["messages"] },
    "codex":  { "enabled": true, "bin": "codex",  "default_model": "", "gateway_protocols": ["responses"] },
    "gemini": { "enabled": true, "bin": "gemini", "default_model": "", "gateway_protocols": [] }
  },
  "execution": {
    "max_concurrent_workers": 3,
    "max_write_workers": 3,
    "default_agent": "claude",
    "idle_warm_sec": 300,
    "auto_release": true,
    "detached_workers": true,
    "worker_idle_timeout_sec": 900,
    "worker_max_wall_sec": 3600,
    "multi_identity_enabled": false,
    "max_active_leaders": 6,
    "leader_idle_sec": 300,
    "leader_per_channel": false,
    "waterline": {
      "hot_compact_tokens": 160000,
      "hot_rollover_tokens": 260000,
      "cache_hot_window_sec": 270,
      "cold_idle_sec": 2700,
      "overnight_idle_sec": 14400
    }
  },
  "profiles": {
    "reviewer": {
      "agent": "codex",
      "model": "",
      "effort": "high",
      "permission_mode": "read_only",
      "role": "Code reviewer focused on correctness and regressions",
      "system_prompt": ""
    }
  },
  "gateways": {
    "pool": [
      {
        "id": "primary",
        "protocols": ["messages"],
        "model": "claude-sonnet-4-5",
        "base_url": "https://api.anthropic.com",
        "api_key": "${ANTHROPIC_API_KEY}"
      }
    ]
  }
}
```

- **`projects.<id>`**：一等项目与多工作区注册表，持久化在 `~/.fulcrum/config.json`（含 `name`、`description`、`notes`、`workspaces: [{path, label, primary, access: "read_write"|"read_only", default_branch}]`、`default_agent`、`default_checks`、`domains`）。全局主助理 `owner:main` 实时感知全量已注册项目，每个项目拥有独立并行的 `owner:project:<id>` 工作空间；单 Worker 跨 `project_id` + `linked_projects` 联合改码时，内核默认自动为每个可写 Git 仓库建立独立隔离 Worktree（绝不直接修改各仓库主干），并对 `read_only` 目录施加 L3 写拦截。
- **`agents.<id>`**：配置内置（`claude`、`codex`、`gemini`）或自定义 CLI 适配器的启用状态、二进制路径、默认模型、托管网关协议及额外参数（`extra_args`）。
- **`execution`**：控制 Layer 3 动态 `WorkerPool` 读写分级配额（`max_concurrent_workers`、`max_write_workers`）、默认引擎（`default_agent`）、空闲保温窗口（`idle_warm_sec`）、空闲自动释放（`auto_release`）、Detached 独立监督器（`detached_workers`）、双阈值看门狗（`worker_idle_timeout_sec` / `worker_max_wall_sec`）、可选多身份隔离开关（`multi_identity_enabled`，默认 `false`）、Layer 2 `LeaderPool` 并发与分片策略（`max_active_leaders`、`leader_idle_sec`、`leader_per_channel`）以及 `waterline` 上下文 Token 水位阈值。
- **`profiles.<id>`**：可选的可复用角色预设（`agent`、`model`、`effort`、`permission_mode`、`role`、`workspace`、`system_prompt`、`system_prompt_file`、`gateway_id`）。内联 `system_prompt` 留空时读取 `system_prompt_file`，两者均留空则只使用内置内核规则；均支持 `{seat_name}` 与 `{task_id}` 占位符。
- **`gateways.pool`**：有序 N-Gateway 容灾池，自动服务于声明了 `messages` / `responses` 协议的 CLI。
- **旧配置无损自动迁移**：已有使用 `fleet.workers` 或 `runtime.claude_bin`/`codex_bin` 的配置无需手动改写——`max_concurrent_workers` 自动继承旧工作席位数量，`default_agent` 自动归一 `runtime.provider`，未显式配置 `profiles` 时旧 worker 自动派生为同名 `profiles.<id>`，SQLite 数据库启动时幂等追加新列、零数据丢失。

### 用自然语言调整配置

在助理对话中直接提出修改，例如：
- 「把最大并发实例调到 4」
- 「新增一个使用 Codex、high 推理强度、read_only 权限的 reviewer 角色预设」
- 「把 Gemini CLI 的默认模型设为 gemini-2.5-pro」
- 「把主网关的模型换成 my-model」
- 「将每份委托的规划上限调到 20 轮」

内核会自动校验、持久化并汇报生效结果，覆盖 `agents`、`execution`、`profiles`、`gateways.pool`、Web、插件与存储路径。轮换密钥时可在原对话授权卡的私密字段填写；敏感变更进入 L2 审批，批准后的重启配置自动重载并在启动失败时回滚至上一份配置。

---

## CLI 全量速查

在仓库根目录执行（或 `python3 -m pip install -e .` 后直接使用 `fulcrum ...`）：

| 命令 | 说明 |
| --- | --- |
| `python3 -m fulcrum init [--force] [--with-token]` | 生成 `0600` 初始配置并探测本机已安装 CLI。 |
| `python3 -m fulcrum setup [--runtime ...] [--workers N] [--workspace DIR]` | 交互式引导安装（`scripts/bootstrap.sh`），安装所选 CLI 并写入配置。 |
| `python3 -m fulcrum doctor` | 检查本机配置、依赖与运行环境就绪状态。 |
| `python3 -m fulcrum serve [--host 127.0.0.1] [--port 7788]` | 启动 Fulcrum 内核、Web 驾驶舱及已启用的消息渠道适配器。 |
| `python3 -m fulcrum service install\|start\|stop\|restart\|status\|logs\|uninstall` | 管理开机自启的系统后台常驻服务（macOS `launchd` / Linux `systemd --user`，自动注入当前 `PATH` 与代理环境变量）。 |
| `python3 -m fulcrum chat [-m <消息> \| <消息...> \| --prompt-file <path>] [--project <id>] [--topic <slug>] [--channel <id>] [--seat <id>] [--attach \| --standalone] [--no-stream] [--history N] [--json]` | 交互式终端对话 REPL 或单次 CLI 提问（自动附着运行中的 `serve` HTTP+SSE 或离线拉起嵌入式单机内核，支持 `/project` 与 `/topic` 分片切换、实时流式进度、0-Token 斜杠命令与 `#N` 秒批）。 |
| `python3 -m fulcrum project list\|show\|add\|add-dir\|rm-dir\|rm ...` | 管理持久化在 `config.json` 中的一等项目与多工作区目录（支持单项目挂载多个 Git 仓库或只读参考目录）。 |
| `python3 -m fulcrum status [--json]` | 查看动态池并发预算、已注册 Agent CLI、活跃动态实例、委托进度、网关与待决事项。 |
| `python3 -m fulcrum board [--json]` / `team [--json]` / `done [--json]` | 查看三层工作台实时态势板（`/board`）、`Leader → Worker` 归属层级树（`/team`）与今日自主闭环台账（`/done`）。 |
| `python3 -m fulcrum leaders list [--all] [--json]` / `leaders stop <leader_key> [--json]` | 查看 Layer 2 Leader 分片与池容量，停止非常驻分片或中止常驻分片活跃回合。 |
| `python3 -m fulcrum agents list [--json]` | 列出所有已注册 `AgentCliAdapter` 适配器、二进制路径、网关协议与能力矩阵。 |
| `python3 -m fulcrum agents probe [--agent <id>] [--timeout 15] [--json]` | 并发执行本机 Agent CLI 实时探活与登录态检查。 |
| `python3 -m fulcrum worker spawn [--project <id>] [--link-project <id> ...] [--agent <id>] [--model <m>] [--effort <e>] [--profile <p>] [--role architect\|coding\|review\|research\|audit] [--mode\|--exec-mode auto\|read\|write] [--tier t0\|t1\|t2] [--cr-scope full\|incremental] [--domain ...] [--require-check <命令>] [--topic <key>] [--leader <leader_key>] [--worktree <策略>] [--repo <r>] [--branch <b>] [--keep-open] [--title <t>] (--prompt <p> \| --prompt-file <path>)` | 拉起动态 Worker CLI 实例，支持一等项目与跨项目多仓自动独立 Git Worktree 隔离、角色分层 Prompt、读写分级模式、分级治理、`required_checks`、`topic_key` 与归属 `caller_leader_key`（达到并发预算上限时自动排队）。 |
| `python3 -m fulcrum worker list [--all] [--agent <id>] [--status <s>] [--project <id>] [--json]` | 查看动态实例列表（支持按主项目或关联项目 `--project` 筛选，含健康灯、已跑/静默秒数、当前工具与 `keep_open`）。 |
| `python3 -m fulcrum worker read <instance_id> [--since N] [--json]` | 读取实例状态、生命体征、脱敏 `stderr_tail`、最近输出与统一 SQLite `after_id` 增量流式事件。 |
| `python3 -m fulcrum worker watch <instance_id> [--interval 1.5] [--once] [--json]` | 终端实时滚动观测 Worker 的健康状态、已跑/静默秒数、工具/思考/指导流与 `stderr` 尾部。 |
| `python3 -m fulcrum worker guide <instance_id> <指导> [--mode auto\|live_inject\|interrupt_resume\|followup] [--interrupt] [--json]` | 直接指导运行中或已暂停的 Worker（Claude 支持 0-Token 实时热注入；Codex/Claude 支持 `--interrupt` 打断并保留工作树续跑；非运行态原地续跑）。 |
| `python3 -m fulcrum worker stop <instance_id> [--json]` | 安全停止运行中的动态实例并释放槽位。 |
| `python3 -m fulcrum worker release <instance_id> [--json]` | 清除 `keep_open`、终止并彻底释放动态实例。 |
| `python3 -m fulcrum worker keep-open <instance_id> [--off] [--json]` | 开启或关闭实例的空闲回收保护（`keep_open`）。 |
| `python3 -m fulcrum goal create --brief <目标> [--boundary <范围>] [--require-check <命令>]` | 提交持久化多步委托，由个人助理全权拆解、跟进并汇总验收。 |
| `python3 -m fulcrum goal list [--json]` / `goal show <id>` | 查看委托列表或单个委托的完整工单、报告与决定详情。 |
| `python3 -m fulcrum goal note <id> --text <说明>` | 向执行中或待答复的委托追加补充要求。 |
| `python3 -m fulcrum goal pause <id>` / `goal resume <id>` | 暂停执行中的委托，或恢复已中断/失败的委托。 |
| `python3 -m fulcrum dispatch --title <t> --prompt <p> [--agent ...] [--profile ...] [--role architect\|coding\|review\|research\|audit] [--tier t0\|t1\|t2] [--cr-scope full\|incremental] [--domain ...] [--require-check <命令>] [--worktree ...]` | 直接派发独立工单，支持按角色动态注入策略 Prompt、分级治理与领域微清单。 |
| `python3 -m fulcrum prompts list [--json]` / `prompts preview [--profile ...] [--role ...] [--tier ...] [--cr-scope ...] [--domain ...] [--full] [--json]` | 查看角色/领域/分级目录，或在不拉起子进程的前提下 dry-run 预览实际装配出的分层 System Prompt。 |
| `python3 -m fulcrum worktree --task-id <id> --repo <r> [--branch <b>]` / `worktree-clean --task-id <id> [--force]` | 为任务挂载或清理隔离的 Git 工作树。 |
| `python3 -m fulcrum todo` / `decision log-l1\|ask-l2\|resolve-l2` / `gateway [auto\|<id>]` | 查看待决项、记录/签批决策，或探测/固定网关路由。 |
| `python3 -m fulcrum automation list\|add\|run\|runs\|rm` | 管理标准库 5 字段 `cron`、`interval` 与签名 `webhook` 自动化规则（支持 0-Token `--precheck` 前置门控）。 |

### 常用示例

```sh
# 1. 查看与实时探活已注册 Agent CLI 适配器
python3 -m fulcrum agents list
python3 -m fulcrum agents probe

# 2. 创建带验收命令的持久化委托
python3 -m fulcrum goal create \
  --brief "审计 my-repo 测试覆盖并修复最关键的边界缺陷" \
  --boundary "仅在隔离工作树修改代码，改动公开接口前先问我" \
  --require-check "python3 -m unittest discover -s tests"

# 3. 直接拉起并管理动态 Worker CLI 实例
python3 -m fulcrum worker spawn \
  --agent codex --model gpt-5-codex --effort high \
  --worktree new_child --repo my-repo --keep-open \
  --title "检查边界回归" \
  --prompt "阅读现有测试，指出一个重要但尚未覆盖的行为。"
python3 -m fulcrum worker list
python3 -m fulcrum worker watch <instance_id>
python3 -m fulcrum worker guide <instance_id> "先重点检查线程安全边界条件"
python3 -m fulcrum worker read <instance_id>
python3 -m fulcrum worker keep-open <instance_id> --off
python3 -m fulcrum worker release <instance_id>
```

---

## IM 聊天命令速查（0-token）

在 Web、微信和飞书私聊中，已验证负责人发送以下命令由内核直接响应（不消耗模型 Token）；同时支持自然语言改配置：

| 命令 | 作用 |
| --- | --- |
| `/board` | 0-Token 三层工作台实时态势板（Layer 1 队列、Layer 2 多 Leader 占用、Layer 3 总并发与写配额、待拍板 L2 与活跃 Topic；仅负责人可用）。 |
| `/team` | 0-Token `Leader → Worker` 归属层级树（仅负责人可用）。 |
| `/done` | 0-Token 今日自主闭环战果台账（已完成委托、Worker 任务、L1 自治记录与 L2 已决项；仅负责人可用）。 |
| `/projects` | 0-Token 查看所有已注册项目、绑定目录、Git 分支与读写/只读权限（仅负责人可用）。 |
| `/status` | 查看并发预算、已注册 Agent CLI、活跃动态实例、委托概览、已加载适配器、当前网关与待决事项数。 |
| `/workers` | 查看并发预算占用（`active/max`、排队数）、已注册 Agent CLI 及活跃动态实例（`instance_id` / `agent_id` / `model` / `status` / `keep_open`）。 |
| `/agents` / `/agents probe` | 查看已注册 Agent CLI 状态，或触发实时探活。 |
| `/goal <目标> \| <范围>` | 直接从当前聊天渠道提交一份持久化委托。 |
| `/goals` | 查看近期委托的状态、工单完成数及待答复请求 ID。 |
| `/items [status]` | 查看四态事项分流列表（`needs_you` / `in_progress` / `waiting` / `done`）。 |
| `/topics` | 查看 `TopicCoordinator` 活跃在途读任务、独占写锁、订阅者与脱敏公共黑板。 |
| `/todo` | 列出所有待处理的 L2 决策、任务级 Gate 与授权请求（附 `#N` 快捷编号）。 |
| `#N 1` / `#N 2` / `#N 拒绝 <原因>` | 按稳定短编号 `#N` 0-Token 秒批 5 段自包含 L2 决策卡片。 |
| `/approve <id> [说明]` | 批准待决项（不填说明时默认采用助理建议）。 |
| `/reject <id> [原因]` | 拒绝待决项（委托级 Gate 终止委托；任务级 Gate 仅失败该子任务，不影响并行兄弟任务）。 |
| `/watch [instance_id]` | 0-Token 实时观测总览（健康灯、已跑/静默秒数、当前工具）或单实例步骤轨迹与 `stderr` 尾部（仅负责人可用）。 |
| `/steer <instance_id> [--interrupt] <指导>` | 现场直接指导 Worker（Claude 活跃走 0-Token 实时热注入；Codex/Claude 支持 `--interrupt` 保留工作树与上下文打断改向续跑；非运行态自动追单续跑；仅负责人可用）。 |
| `/inject <instance_id> <指令>` | 0-Token 向支持流式 stdin 的在途 Worker 热注入指令（对 Codex 等非流式引擎明确提示改用 `/steer --interrupt`，绝不静默丢弃）。 |
| `/gateway` / `/gateway auto` / `/gateway <id>` | 探测网关、恢复自动故障切换，或将兼容协议固定到指定网关。 |
| `/stop` | 停止当前对话的运行任务并清空队列。 |
| `/new` | 停止当前任务、清空队列，并在当前渠道开启新会话。 |

---

## Web 驾驶舱与核心 API

本机 Web 驾驶舱（`http://127.0.0.1:7788`）内置 **7 个全局视图** + Orca 风格左侧 **「📁 项目」** 栏与专属 **项目工作空间**，通过 SSE（`/api/events`）实时推送状态：

0. **侧边栏「📁 项目」与专属项目工作空间（`project`）** — 点击 **`+`** 直接弹出本机系统文件夹选择器（macOS Finder / Linux `zenity`/`kdialog`，无桌面环境自动降级为可点击文件夹浏览器），选中任意目录即一键完成注册（零冗余表单）。进入项目空间后，点击目录芯片即可一键切换 `读写 / 只读`，内置 **💬 项目对话**（独占 `owner:project:<id>` 并行分片，不与全局 `owner:main` 排队互卡，且支持实时进度与原对话 L2 签批）、**🤖 本项目 Worker** 与 **🚀 向本项目派发**（支持勾选多个关联项目，单 Worker 自动为每个可写 Git 仓库建立独立隔离 Worktree）。
1. **助理对话（`chat`）** — 与个人助理的默认对话入口，支持多 Leader 话题分片切换、0-Token 快捷命令、底部 Chief/Worker 实时进度条（一键跳转观测台）、Chief 一步直派 `dispatch`（Git 写任务自动隔离 Worktree + 0-Token 秒级交付）、原对话 L2 签批卡片与自然语言改配置。
2. **执行记录（`goals`）** — 查看多批次委托、工单工作树与回并状态、按需阅读归档 `report.md`、实时流式日志及 L1 自治审计。
3. **动态实例（`instances`）** — 三层超级工作台驾驶舱：顶部三层概览条（Layer 2 多 Leader 占用、Layer 3 总并发/写配额、待拍板 L2 `#N` 数量）、Leader 分片与 `Leader → Worker` 归属树卡片（含 Stop 控制与一键跳转观测台）、已注册 Agent CLI 引擎卡片与一键 **探活全部 CLI**、手动动态派发面板（支持角色分层 Prompt Dry-Run 预览），以及带健康灯与计时徽章的实时实例卡片。
4. **Worker 观测台（`observer`）** — 独立分屏实时观测与现场直接指导视图：左侧队列按「疑似卡住 / 等待授权 / 运行中 / 待命 / 已结束」排序（含活跃 Goal Planner），右侧实时 SSE 时间线（`init`、`thinking` 心跳、可展开 `tool_use` / `tool_result`、高亮 `owner_guidance`、`stderr` 尾部），内置 5 态健康灯引擎（`active` / `quiet` / `waiting_permission` / `verifying` / `suspected_stuck`）与底部智能指导栏（Claude 支持 `⚡ 实时热注入`，Codex/Claude 支持 `🔄 打断并改向续跑`，非运行态支持 `▶️ 续跑指导`）。
5. **决策与授权（`decisions`）** — 统一集中处理 `goal` 委托级、`task` 任务级非阻塞 Gate 与 `tool` 原生工具授权待决卡片。
6. **自动化与黑板（`ops`）** — 可视化管理 Cron/Interval/Webhook 自动化规则、四态事项看板与 `TopicCoordinator` 协调锁 / 脱敏公共黑板。
7. **设置（`setup`）** — 本机 CLI 重新检测、有序 N-Gateway 网关池管理、`agents` / `execution`（含可选 `chief_effort`） / `profiles` 高级配置以及微信/飞书个人与团队分级授权绑定。

### 超级工作台、LeaderPool 与动态派发核心 API

| 接口 | 用途 |
| --- | --- |
| `GET /api/projects[?inspect_git=1]` · `POST /api/projects` · `POST /api/projects/<id>` · `DELETE /api/projects/<id>` | 列出、一键注册（支持仅传 `path` 自动推导 ID/名称/Git 分支，或传入完整元数据）、更新或移除持久化在 `config.json` 中的一等项目；对 `external_readonly` 返回 `403`。 |
| `POST\|DELETE /api/projects/<id>/workspaces` · `POST /api/projects/<id>/toggle-workspace` | 为项目追加/解绑关联目录，或一键切换单个工作区目录的 `read_write` ↔ `read_only` 权限；对 `external_readonly` 返回 `403`。 |
| `POST /api/fs/pick-directory` · `GET /api/fs/browse[?path=...]` | 调起本机系统文件夹选择器（单飞防重入）或浏览非受保护本地目录用于一键建项目；对 `external_readonly` 返回 `403`。 |
| `GET /api/leaders[?include_stopped=1]` | 列出所有 Layer 2 Leader 分片（`leader_key`、`scope`、`label`、`status`、`ctx_tokens`、`active_turns`、`is_resident`、`last_active_at`）及池容量（`active_count` / `max_active_leaders`）；对 `external_readonly` 返回 `403`。 |
| `POST /api/leaders/<leader_key>/stop` · `POST /api/leaders/stop` | 安全停止指定非常驻 Leader 分片或中止常驻分片当前活跃回合（支持 URL 编码 `leader_key` 或 body 传入 `{"leader_key": "..."}`）；对 `external_readonly` 返回 `403`。 |
| `GET /api/workbench/board` · `/team` · `/done` | 分别返回三层实时态势、`Leader → Worker` 归属树、今日自主闭环台账的结构化 JSON 与文本摘要；对 `external_readonly` 返回 `403`。 |
| `POST /api/recall` | 接收 `{"adapter", "channel_id", "message_id"}` 触发 0-Token 消息撤回急停（`handle_recall`），严格校验 `session_scope`（跨作用域返回 `403`）。 |
| `GET /api/agents[?probe=1&agent=<id>&timeout=15]` | 查询或实时探活已注册 Agent CLI 适配器及能力矩阵。 |
| `GET /api/instances[?include_released=1&agent=<id>&status=<s>&limit=50]` | 查询动态实例列表，同时返回总并发、写配额、只读运行数与 `queued_dispatches_count`。 |
| `GET /api/instances/<id>[?since=0&include_stderr=1]` | 读取实例实时生命体征（`health_state`、`elapsed_sec`、`silent_sec`、`current_tool`、`tool_calls_count`、`steering_hint`）、脱敏 `stderr_tail`、最近输出与统一 SQLite `after_id` 增量流式事件。 |
| `POST /api/instances/<id>/guide` | 统一现场直接指导接口（`mode`：`auto` \| `live_inject` \| `interrupt_resume` \| `followup`），支持 Claude 运行中 0-Token 热注入、Codex/Claude 显式 `409` 引导或保留工作树打断改向续跑，以及非运行态原地追单续跑；对 `external_readonly` 返回 `403`。 |
| `POST /api/instances/<id>/stop` | 停止运行中的动态实例。 |
| `POST /api/instances/<id>/release` | 取消 `keep_open`、终止并释放该动态实例槽位。 |
| `POST /api/instances/<id>/keep-open` | 切换空闲回收保护（`{"enabled": true\|false}`）。 |
| `POST /api/instances/<id>/inject` | 对运行中动态实例执行 0-Token 热注入，并支持同步热更新 `tier`、`domains` 与 `required_checks` 增量治理块。 |
| `POST /api/dispatch` | 动态派发任务，支持 `title`、`prompt`，以及可选 `agent`、`model`、`effort`、`profile`、`worker_role`（`normal`\|`research`\|`architect`\|`coding`\|`review`\|`cr`\|`audit`\|自定义）、`exec_mode`（`auto`\|`read`\|`write`）、`tier`（`t0`\|`t1`\|`t2`）、`cr_round`、`max_cr_rounds`、`cr_scope`（`full`\|`incremental`）、`domains`、`base_ref`、`prior_review_summary`、`verification_evidence`、`required_checks`、`topic_key`、`topic_mode`、`exclusive_write`、`caller_leader_key`、`worktree`（`none`\|`inherit_goal`\|`new_child`\|`existing_path`）、`repo`、`branch`、`workspace`、`permission_mode`、`keep_open`、`callback_chief`、`session_scope`（`external_readonly` 强制只读并以 `403` 拒绝写角色/写模式与伪造 `caller_leader_key`）。 |
| `GET /api/prompts` / `POST /api/prompts/preview` | 查询内置/自定义角色与领域微清单目录，或零副作用 dry-run 预览分层 Prompt 与权限边界。 |
| `GET\|POST /api/automations`、`POST /api/automations/<id>/run`、`GET /api/automations/<id>/runs`、`DELETE /api/automations/<id>` | 创建、查看、手动运行、查日志与删除 Cron/Interval/Webhook 自动化规则。 |
| `POST /api/webhooks/<id>` | 签名入站 Webhook 触发端点（校验 `X-Fulcrum-Token` 或 HMAC-SHA256 `X-Fulcrum-Signature`）。 |
| `GET\|POST /api/items`、`POST /api/items/<id>` | 查询、创建与 CAS 乐观锁更新四态事项分流（`in_progress` / `waiting` / `needs_you` / `done`）。 |
| `GET /api/topics` | 查询 `TopicCoordinator` 活跃议题、在途订阅与脱敏公共黑板。 |

所有接口严格限制本机回环访问，全量校验 `Host`、`Origin` 并拒绝代理转发头；配置 `adapters.web.auth_token` 后需携带 `Authorization: Bearer <token>`。

---

## 在手机上联系助理

在仓库根目录安装所需渠道依赖，并用同一 Python 环境启动服务（也可只安装 `.[wechat]` 或 `.[feishu]`）：

```sh
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -e '.[wechat,feishu]'
python3 -m fulcrum serve
```

打开本机 Web 的 **设置 → 手机渠道** 选择平台：

- **微信**　点击「获取绑定二维码」，用个人微信扫码并在手机上确认；若手机显示配对码则在本机页面输入。显示「已绑定」后，在微信助理对话发送 `/status` 建立回复上下文。
- **飞书**　点击「连接飞书」，扫码或打开飞书授权页确认创建个人机器人；若提示再次确认身份，使用同一飞书账号完成。显示「已绑定」后，在机器人私聊发送 `/status`。全程由工作站主动建立外连长连接。

**已有组织应用**的管理员可在启动服务的环境中设置 `FULCRUM_FEISHU_APP_ID` 和 `FULCRUM_FEISHU_APP_SECRET`，设置页随即提供「组织应用」供成员使用个人账号授权。管理员需开启机器人、授予 `im:message.p2p_msg:readonly` 与 `im:message:send_as_bot` 权限、启用长连接模式、订阅 `im.message.receive_v1` 并发布给目标成员。

每个渠道仅接收已绑定负责人的文字私聊，按 `(adapter, channel_id)` 独立维护队列与会话。绑定文件以 `0600` 权限保存在 `<data_dir>/channels/`，可在设置页随时解除绑定，新绑定使用全新的投递目标。

### 接入其他消息渠道

实现 `fulcrum/adapters/base.py` 的 `ChannelAdapter`（参考 [适配器示例](examples/custom_adapter_example.py)），在配置中加入以下片段并重启即可加载：

```json
{
  "adapters": {
    "plugins": [{
      "name": "example-im",
      "enabled": true,
      "entrypoint": "examples/custom_adapter_example.py:ExampleCustomIMAdapter",
      "settings": { "poll_interval_sec": 15 }
    }]
  }
}
```

---

## 工作原理

| 组件 | 当前行为 |
| --- | --- |
| Layer 1 · 通道与 0-Token 快速面 | Web、微信、飞书及自定义渠道共享 0-Token 态势面板（`/board`、`/team`、`/done`、`/status`、`/workers`、`/todo`、`/topics`）、`#N` 秒批、`/inject` 热注入及消息撤回急停（`handle_recall`），严格按 `session_scope` 隔离。 |
| Layer 2 · 多实例 `LeaderPool` 与同群公开滑窗 | 并行 Leader 分片（常驻 `owner:main` + `owner:topic:*` / `owner:ch:*` + `ext:*` 只读分片）受 `execution.max_active_leaders`（6）约束，非 resident 分片满 `leader_idle_sec`（300s）温回收并保留 SQLite `--resume`；按 `<data_dir>/leaders/<slug>/handoff/HANDOFF_MEMO.md` 物理隔离，同群公开消息经 `GroupContextWindow` 脱敏注入，Worker 精确回传 `caller_leader_key`。 |
| Layer 3 · 读写分级 `WorkerPool` 与验收熔断 | 按需创建 `WorkerInstance`，受总并发 `max_concurrent_workers` 与写配额 `max_write_workers` 双闸门管控（`exec_mode="read"` 绕过写配额），满额自动回收空闲槽位并排队。写任务配置 `required_checks` 时在洁净环境自动验收并最多自动修复 2 轮，仍失败则熔断转非阻塞任务级 L2 Gate。 |
| 可插拔 `AgentCliAdapter` SPI | 内置 **Claude Code**（`claude`，持久化 `stream-json` 保温复用 + `--resume` + `PreToolUse` Hook + stdio 工具授权）、**OpenAI Codex**（`codex exec --json` + 线程续接 + OS 沙箱）与 **Google Gemini CLI**（`gemini --output-format stream-json` + `--resume` + 沙箱）。自定义 CLI 实现 SPI 后通过 `AgentCliRegistry.register()` 接入。 |
| 多渠道独立排队 | 助理对话按 `(source_adapter, channel_id)` 独立隔离并持久化至 SQLite `pending_chats`，外部渠道回复经 `delivery_outbox` 有序退避重试。 |
| 有序 N-Gateway 容灾池 | 网关通过 `protocols` 声明支持的协议（`messages` 对应 Claude Code，`responses` 对应 Codex）。自动模式识别 401/429/5xx、网络异常及伪装成 HTTP 200 的配额提示，整点限流自动冷却至下个整点 `:00:15`，冷却期满后探测高优先级端点，并在具备续接条件时安全故障切换重试一次。 |
| L1 / L2 / L3 与任务级非阻塞 Gate | L1 静默记录自治审计；L2 区分 `goal` 委托级、`task` 任务级非阻塞 Gate（仅暂停受阻单个工单，同批并行兄弟 Worker 继续执行）与 Claude `tool` 原生工具授权卡；L3 在 Claude Code 上通过原生 `PreToolUse` 执行前同步拦截，在非 Hook CLI（Codex / Gemini / 第三方插件）自动降级为流式监控 + 进程组终止，全引擎统一做密钥脱敏。 |
| Detached Runner 与双阈值看门狗 | `detached_runner.py` 在 `<data_dir>/runs/<instance_id>/` 独立托管 Worker，内核重启自动重连存活进程并补采离线 `result.json`；独立空闲超时（`worker_idle_timeout_sec`）与最大墙钟超时（`worker_max_wall_sec`）使用 `CLOCK_UPTIME_RAW` 并在工具授权等待时暂停计时。 |
| 真实 `ctx_tokens` 三态水位 | 统一提取 Claude/Codex/Gemini 真实 `ctx_tokens`：热缓存窗内支持 `hot_compact` 与温热 `HANDOFF_MEMO` 轮转；冷缓存窗外直接走 **0-Token** 本地 SQLite 冷轮转，绝不唤醒大模型做无效压缩。 |
| 自动化、四态事项与 0-Token 交互 | 内置 5 字段 Cron、Interval、签名 Webhook 与 0-Token `--precheck` 门控；四态 `Items`（带 CAS 乐观锁）避免常规进度污染 `needs_you`；支持活进度卡原地编辑、5 段自包含 L2 卡片、`#N` 快捷秒批与 `/inject` / 回复进度卡热注入。 |
| 可选 `SessionScope` 与 `TopicCoordinator` | 默认单主人闭环模式（`multi_identity_enabled: false`）直接拒绝非主人 `external_readonly` 外部会话（`multi_identity_disabled` / HTTP `403`）。显式开启后，`external_readonly` 强制收敛 `read_only` 并通过只读 `PreToolUse` Hook/流式强杀阻断写工具、包装/解释器命令与敏感目录读取，物理隔离主人 `HANDOFF_MEMO` 与私有斜杠命令（仅开放 `/agents` 与公开 `/topics`），硬拒绝改配置、热注入与代批 L2。`TopicCoordinator` 强制 `session_scope` 隔离与锁外探活，实现同作用域在途读复用（`subscribed_inflight` + 完工广播）、可选独占写锁（`write_locked`）与僵尸锁自愈。 |
| 按角色分层 Prompt 与 CR 硬熔断 | `role_prompts.py` 按「通用底座 + 正交角色策略（`research`/`architect`/`coding`/`review`/`audit`/自定义）+ 分级规则（`T0`/`T1`/`T2`）+ `cr_scope`（`full`/`incremental`）+ 领域微清单（`python`/`java`/`go`/`frontend`/`database`/`security`/`distributed`）」分层组装，缺省 100% 向后兼容，支持 `prompts.{roles,domains,tiers}` 扩展覆盖、`fulcrum prompts preview` 离线预览与运行中 Tier/Domain 增量热注入。硬拦截 `external_readonly` 提权为写角色，fail-closed 解析 Architect 两态（`READY_FOR_CODING` / `NEED_OWNER_DECISION`）与 CR 三态裁决（`LGTM` / `LGTM_WITH_NITS` / `REQUEST_CHANGES`），并在 `cr_round > max_cr_rounds` 时调度层硬熔断自动转 L2 `DecisionCenter`。详见 [角色分层 Prompt 使用与扩展指南](docs/ROLE_PROMPTS_GUIDE.zh-CN.md)。 |
| 工作树、持久化与有界上下文 | 支持 `inherit_goal`、`new_child`、`existing_path`、`none` 四种工作树策略，带 GC 安全快照引用与跨批次无损回并。SQLite WAL 持久化全部状态，完整工单报告落盘至 `reports/<job_id>/report.md`（`0600`），长任务自动提供分级摘要。 |

用户在助理对话中交代执行任务时，助理可直接创建持久化委托。每份委托默认最多连续规划 15 轮（`runtime.max_planning_turns`），达到上限时保留工件并暂停，核查恢复后授予新一轮预算。

四种权限模式统一映射至各 CLI 适配器：
- `full_auto`（默认）：Claude Code 使用 `--dangerously-skip-permissions`，Codex 使用 `--dangerously-bypass-approvals-and-sandbox`，Gemini CLI 使用 `--yolo`。注意 Claude Code 2.1.353+ 在 Linux `root` 下会拒绝跳过权限参数，服务器部署请使用下方独立服务账号。
- `safe`：Claude Code 使用 `acceptEdits` + 常用核验命令白名单（`git status` / `pytest` / `unittest` / `npm test`）+ L3 `PreToolUse` Hook + 原对话工具授权卡；Codex 使用 `workspace-write` 沙箱；Gemini CLI 使用 `--sandbox --approval-mode auto_edit`。
- `read_only`：Claude Code 计划模式并禁用 `Bash,Edit,Write,NotebookEdit`；Codex 使用 `read-only` 沙箱；Gemini CLI 使用 `--sandbox --approval-mode plan`。
- `managed`：沿用各本机 CLI 的原生权限配置（Claude Code 可将工具权限请求路由回原对话签批）。

---

## 服务器运行账号（Linux root）

在装有 `useradd` 的 Linux 服务器上，以 `root` 首次安装时，请将源码放在 root 管理、普通用户可读的位置（例如 `/opt/fulcrum`）并执行 `python3 -m fulcrum serve`。首次 `init`、`serve`、`setup` 或安装脚本会创建或复用系统账号 `fulcrum`（非登录 Shell，主目录 `/var/lib/fulcrum`）。内核在运行 Web、npm 安装与 Agent CLI 前会主动降权释放 root 与附加组权限；普通用户启动则直接沿用当前身份。

新服务账号使用 `/var/lib/fulcrum/.fulcrum/config.json` 与 `/var/lib/fulcrum/workspace`，首次打开 Web 时请在「连接凭据」填入生成的 `adapters.web.auth_token`。普通用户在共享主机上可执行 `python3 -m fulcrum init --with-token` 生成访问令牌。

---

## 使用限制

- **重启恢复。** 启用 `execution.detached_workers=true` 后，动态 Worker 在控制面重启期间继续运行并在重启后自动重连（离线完工的 `result.json` 自动补采）；委托、排队聊天、待投递出箱、自动化规则、四态事项、议题与待决项均持久化在 SQLite。
- **日志与归档。** 每个会话保留最多两段各 4 MiB 的原始 CLI 事件流。SQLite 对话、委托、决定、审计与归档 `report.md` 持续保留；长期运行需归档时，停止内核并备份数据目录及外部工作树即可。
- **权限与安全边界。** 用户的业务签批不会提升 CLI 沙箱等级。Claude Code 通过 `PreToolUse` 在危险操作前同步阻断；非 Hook CLI 基于流式事件触发进程组终止，触发 `l3_blocked` 后需核查已发生的副作用。写入执行记录与 stderr 日志的已识别密钥均会自动脱敏。

---

## 测试与路线图

```sh
python3 -m unittest discover -s tests -v
```

全套 27 个测试模块覆盖多实例 `LeaderPool`/分片路由/同群公开滑窗（`test_leader_pool.py`）、三层超级工作台协同/撤回急停/`/board` `/team` `/done`/读写分级闸门与 `required_checks` 2 轮熔断（`test_three_layer_workbench.py`）、终端交互式与单次 `fulcrum chat` CLI（`test_cli_chat.py`）、按角色分层 Prompt/Tier 分级/领域微清单/增量 CR 与 CR 硬熔断（`test_role_prompts.py`）、`AgentCliAdapter` SPI 与注册表（`test_cli_adapters.py`）、`WorkerPool` 并发预算/回收/`keep_open`（`test_worker_pool.py`）、Detached Runner 重连与双阈值看门狗（`test_detached_runner.py`）、真实 `ctx_tokens` 三态水位与 0-Token 冷轮转（`test_waterline.py`）、Cron/Webhook/`--precheck` 与四态 `Items`（`test_automations.py`）、活进度卡/5 段 L2 卡/`#N` 秒批/热注入（`test_interactive_ux.py`）、`SessionScope` 隔离与 `TopicCoordinator`（`test_topic_coordinator.py`）、动态派发/工作树策略/任务级非阻塞 Gate（`test_dynamic_dispatch.py`）、委托全链路（`test_goal_workflow.py`）、网关容灾（`test_gateway.py`）、Web API（`test_web_api.py`）、并发锁与回归保护（`test_review_regressions.py`、`test_v2_review_regressions.py`、`test_multileader_review_regressions.py`），以及模拟 Claude、Codex、Gemini 和第三方自定义 CLI 真实子进程的端到端测试（`test_end_to_end_scenarios.py`）。本机已安装 Claude Code 时，`test_claude_permissions.py` 还会通过回环端点验证原生权限与 Hook 拒绝恢复，全程无需付费模型调用。

当前实现面向单工作站，已内置 Cron/Interval/签名 Webhook 自动化，Web、微信与飞书共享同一内核。多工作站节点联邦协同属于后续规划。详见 [架构说明（英文）](docs/ARCHITECTURE.md)、[角色分层 Prompt 使用与扩展指南](docs/ROLE_PROMPTS_GUIDE.zh-CN.md) 与 [助理内核设计与能力盘点](docs/ASSISTANT_KERNEL.zh-CN.md)。

## 许可证

[MIT © 2026 Jaysong2012](LICENSE)
