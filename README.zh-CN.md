# ⚡ Fulcrum

[English](README.md) · 简体中文

> “给我一个支点，我就能撬动地球。”

Fulcrum 是一个架在本地 Coding CLI（Claude Code / Codex）之上的**个人幕僚长内核（Agent Kernel）**。当前主流 Agent 单兵编码能力已经很强，真正的瓶颈在于人的注意力——被迫在多个终端窗口之间盯进度、搬上下文、点确认。Fulcrum 将交互改为**面向目标的异常驱动委托**：你只需给出目标与授权边界，助理在授权内自行拆单、分派异构席位、串联多批次代码修改、处理可恢复失败并核验结果；日常执行保持静默（L1），只有涉及业务取舍或额外授权时才主动找你拍板（L2），L3 防误操作护栏检查已识别的高风险命令和敏感文件路径。

比如，你可以交代助理：“检查客户端和服务端能否一起发布，把兼容性问题修好，发布前找我确认。”按这个分工，助理可以安排席位排查、在同一委托的特性分支上跨批次完成修改与联调测试。是否发布由你决定，你也可以随时在 Web、CLI 或聊天中查询进度。

Web 是内置的基础通信渠道，内核同时原生支持跨渠道委托与签批指令（`/goal`、`/goals`、`/approve`、`/reject`）。产品目标是让你在手机上通过微信、飞书等 IM 把目标交给同一个助理，并在原对话中收到去重待决通知、直接回复签批与验收交付，任务由工作站上的内核执行。目前已提供 Web 渠道和完整适配器闭环契约，微信、飞书插件仍待接入。

[![MIT 许可证](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/Python-3.9%2B-blue.svg)](pyproject.toml)

## 快速开始

在 macOS 或 Linux 上，从源码启动控制台只需要 Python 3.9+。Fulcrum 使用 Python 标准库，直接提供 HTML、CSS 和 JavaScript，无需构建前端。

```sh
git clone https://github.com/Jaysong2012/fulcrum.git
cd fulcrum
python3 -m fulcrum serve
```

在远程服务器上运行以上命令后，可在自己的电脑上执行 `ssh -N -L 7788:127.0.0.1:7788 用户@服务器`，保持隧道开启，通过下面的本机地址访问。若直接监听外部网卡，须配置 `adapters.web.auth_token`。

1. 打开 **http://127.0.0.1:7788**。在「设置」中填写网关的 **Base URL**、**API Key** 和 **模型名**，勾选网关支持的协议，再点「保存并准备环境」。
2. 新实例默认是一名个人助理、A/B/C 三名工作席位、`safe` 权限和 `~/workspace`。内核创建工作目录并使用你提供的模型 ID。勾选 Messages 会准备 Claude Code，勾选 Responses 会准备 Codex。两项都选会准备两个 CLI，已有席位沿用原分工，新席位继承全局默认执行器（新实例为 Claude Code）。内核优先复用已安装的 CLI，缺少时通过 npm 安装到 Fulcrum 数据目录。服务器需有对应 CLI，或预装 Node.js 18+ 和 npm。
3. 就绪后直接进入助理对话。发消息交代目标，助理会自行处理拆分、分派和核验，并在同一对话中发来需要你决定的问题和最终结果。侧栏的「执行记录」可以查看各席位的工作。首次接入自定义网关时，可以先交代一个简短任务验证模型推理。

### 用自然语言调整配置

在助理对话中直接提出修改。例如「保留两个工作席位，让 A 负责测试」「把主网关的模型换成 my-model」「将每份委托的规划上限调到 20 轮」。内核检查配置，持久化实际变更并返回结果。也可以请助理查询当前设置。

通过同一入口可管理席位提示词和目录、运行时与会话限制、网关池、Web、插件及存储路径。需要新密钥时，说「轮换主网关密钥」，在「决策与授权」的密码框填写。敏感变更会列出待授权字段；已批准的启动配置由服务自动重新加载，启动失败时恢复上一份配置。更改数据目录会切换所使用的状态库。高级表单可随时展开。

需要交互式安装时，在仓库根目录运行 `bash scripts/bootstrap.sh` 或 `python3 -m fulcrum setup`。脚本可以通过 npm 安装所选 CLI、创建工作目录并写入配置。运行 `python3 -m fulcrum doctor` 可检查本机是否就绪。通过 `python3 -m pip install -e .` 以可编辑方式安装后，也可以在其他目录使用 `fulcrum` 命令。

CLI 按 `--config`、`FULCRUM_CONFIG`、已有的 `./config.json`、`~/.fulcrum/config.json` 的顺序选择配置文件。Fulcrum 以 `0600` 权限保存配置，网关密钥支持 `${ANTHROPIC_API_KEY}` 这样的环境变量引用。[配置示例](config.example.json)

### 自定义助理

在 Web 设置或配置文件的 `fleet.chief`、`fleet.workers[]` 中设置各席位。内联 `system_prompt` 优先于 `system_prompt_file`，两者均为空时使用内置职责。可通过 `{seat_name}` 和 `{task_id}` 引用当前席位和执行任务。委托模式下，内核会附加调度协议。

席位的 `workspace` 指定其工作目录，留空继承全局 `workspace_root`。工单指定仓库时，内核在该席位目录下解析仓库并进入相应工作树。助理和工作席位可分别选择 Claude Code 或 Codex。完整职责、能力与状态转换见[助理内核设计与能力盘点](docs/ASSISTANT_KERNEL.zh-CN.md)。

## 从命令行提交委托或分派工单

先启动服务（`python3 -m fulcrum serve`）。可以直接在终端把完整目标交给助理协调，也可以单独派发单个工单：

```sh
# 推荐：创建一份持久化委托，由助理全权拆解、跨批次跟进并汇总验收
python3 -m fulcrum goal create \
  --brief "检查 my-repo 测试覆盖并补齐关键缺失用例" \
  --boundary "允许在隔离分支修改测试并运行单测，合入主干前找我确认"

python3 -m fulcrum goal list

# 或：单独向空闲工作席位分派一个独立工单
python3 -m fulcrum dispatch --worker auto --task-id review-tests \
  --repo my-repo --title "检查测试覆盖" \
  --prompt "阅读现有测试，指出一个重要但尚未覆盖的行为。"
```

同一委托内针对同一仓库的串行批次工单会自动复用委托的特性分支与工作树，并行工单在独立工作树执行。下一批联调前，内核会汇合各工单的文件改动；遇到冲突，助理须安排整合和验证才能交付。检查改动后，可运行 `python3 -m fulcrum worktree-clean --task-id <task_id>` 移除已完成任务的工作树。

## 工作原理

| 组件 | 当前行为 |
| --- | --- |
| 席位与渠道 | 各工作席位可单独设置角色、运行时、权限模式和首选网关。内核按席位和渠道 ID 匹配对话。席位忙时，来自其他渠道的消息进入内存队列。不同适配器应使用可区分的渠道 ID。 |
| Claude Code | 工作席位同一会话的追问可以注入运行中的进程。对话回合结束后，进程默认保温 5 分钟，退出后仍可恢复已保存的会话。默认复用窗口为 90 分钟，达到 35 轮或 Claude 会话记录达到 4 MB 时会切换到新会话。 |
| Codex CLI | 每轮通过标准输入向 `codex exec --json` 传入提示词。聊天和委托规划分别恢复自己的线程，助理每次收到新的状态摘要。 |
| 网关 | 可以在控制台增删、编辑、排序、固定和探测网关。自动模式识别到特定错误时，会将故障网关置于冷却期，并可为本轮执行一次故障切换重试。Claude 驱动还会识别部分看似成功的回复中出现的配额提示。 |
| 决策与防护 | L1 保存自治审计，L2 保存需用户拍板的决策与事前授权。Claude 的 `PreToolUse` 在工具执行前拒绝命中规则的调用，并让模型尝试其他方案。Codex 根据已发出的事件响应，操作此时可能已开始。实际隔离取决于 CLI 沙箱和操作系统权限。 |
| 存储与上下文 | SQLite 使用 WAL 模式持久化状态；工单完整报告落盘归档（`0600`），长委托自动向助理投递分级摘要与归档路径。进程内事件总线通过 SSE 实时推送状态。 |

用户在助理聊天中交代执行任务时，助理可以把原话交给内核创建持久委托，只读助理也可派单。Solo 助理的工作目录在 Git 仓库中时，内核自动进入委托特性分支的工作树；目录下有多个仓库时，助理先选择目标。每份委托默认最多规划 15 轮，可用 `runtime.max_planning_turns` 配置。达到上限时保留工件并暂停，核查后恢复会获得新一轮预算。

每个网关用 `protocols` 保存所选协议，例如 `["messages", "responses"]`。双选时填写公共 API 根地址（可带 `/v1`）和两种协议都支持的模型名。两个 CLI 分别访问该地址下的 `/v1/messages` 和 `/v1/responses`。若两个协议使用不同前缀或模型名，可分别添加两个单协议网关。单选 Responses 时填写 Codex 可直接追加 `/responses` 的 API 前缀。双选后可直接告诉助理「把 B 席位切到 Codex」。Chat Completions 留待有原生支持的 CLI 后接入。内核仍兼容旧网关的 `provider` 字段。自动切换只选兼容网关。旧配置依次根据绑定席位、可识别的模型名、默认运行时推断。模型列表返回 404 或 405 表示服务可达，推理能力由实际模型回合验证。

Claude 的 `safe` 模式预先放行常用核验命令，包括 `git status`、`pytest -q`、`python3 -m unittest discover -s tests` 和 `npm test`。运行测试会执行当前仓库的代码。`read_only` 席位继续禁用 Bash。

### 聊天命令

适配器将消息标记为来自负责人时，以下命令由内核直接处理，无需调用模型（天然适配 Web 对话与未来的手机 IM 渠道）。

| 命令 | 作用 |
| --- | --- |
| `/goal <目标> \| <范围>` | 直接从当前聊天渠道提交一份持久化委托。 |
| `/goals` | 查看近期委托的状态、工单完成数及待答复请求 ID。 |
| `/todo` | 列出尚未处理的 L2 决策与授权请求。 |
| `/approve <id> [说明]`、`/reject <id> [原因]` | 在对话中直接批准（默认采用建议）或拒绝待决项，自动推进或终止关联委托。 |
| `/status` | 查看席位、委托概览、已加载适配器、当前网关和待决事项数量。 |
| `/workers` | 查看各席位的活动状态和最近任务。 |
| `/gateway`、`/gateway auto`、`/gateway <id>` | 分别用于探测网关、恢复自动选择、将网关池固定到指定网关。 |
| `/stop` | 停止所选席位（若正在执行委托则安全暂停）并清空该席位队列。 |
| `/new` | 停止所选席位、清空其队列，下次在当前渠道中开始新会话。 |

### 接入其他消息渠道

仓库内置了 Web 控制台。接入即时通信服务时，实现 `ChannelAdapter`，将渠道消息转换为内核接受的格式，并把回复发回原渠道。示例预留了轮询和发送的位置，需要接入对应服务的 API。[适配器示例](examples/custom_adapter_example.py)

从仓库根目录启动时，将以下片段加入配置并重启 Fulcrum，即可加载示例适配器。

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

## 使用限制

- **重启恢复。** 委托及待决项保存在 SQLite。重启前正在执行的步骤标为中断，用户可以检查现场后恢复。普通席位聊天的临时队列位于内存中。
- **权限与日志。** 用户的授权答复不会提升 CLI 沙箱等级。开启防护时，Claude Code 通过 `PreToolUse` Hook 在危险命令或敏感文件读取执行前同步阻断，Codex 在所选沙箱中运行，内核观察到命中规则的 CLI 事件后会停止该回合，需核查已发生的副作用；Fulcrum 同时对写入执行记录和标准错误日志中的已识别密钥进行脱敏。模型客户端和仓库生成的其他文件由各自管理。

## 测试与路线图

```sh
python3 -m unittest discover -s tests -v
```

测试覆盖任务分派、跨渠道排队、失败回报、网关选择、Web API 和工作树清理。子进程场景会启动本地脚本来模拟 Claude 和 Codex 的事件输出，无需付费调用模型。本机已安装 Claude Code 时，另有回环网关测试实际验证非交互命令权限和 Hook 拒绝后的恢复。[原生 CLI 测试](tests/test_claude_permissions.py) · [端到端场景测试](tests/test_end_to_end_scenarios.py)

当前实现面向单工作站。Web 已接入，微信、飞书待接入。多节点协同、更多运行时、定时任务及 Webhook 触发器属于后续规划。[架构说明（英文）](docs/ARCHITECTURE.md)

## 许可证

[MIT © 2026 Jaysong2012](LICENSE)
