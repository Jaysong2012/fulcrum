# ⚡ Fulcrum

[English](README.md) · 简体中文

> “给我一个支点，我就能撬动地球。”

Fulcrum 让你把电脑上的工作委托给由动态多 Agent CLI 实例池驱动的个人助理。你交代目标、可用的资料和哪些事要由你决定。助理在并发预算内按需拉起并编排本机多类 CLI 实例（Claude Code、Codex、Gemini CLI 或自定义 `AgentCliAdapter` 插件），跟进进度，把结果送回原对话。工作可以是一段文字、一份整理好的文件，也可以是一项需要多次协调的操作。

例如，你可以说：“比较这三份供应商报价，周一前到货最重要，给我一段采购建议。下单前问我。”如果只有一家能按期到货，助理直接给出建议。如果按期到货会超出你的预算，它会列出差价和交期，请你取舍。你明确禁止的操作，助理必须停止。

用微信或飞书私聊已绑定的助理，就能交代目标，在原对话收到需要你决定的问题、回复签批并接收结果。工作由你的电脑执行。Web 提供本机配置、直接对话和执行记录。

[![MIT 许可证](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/Python-3.9%2B-blue.svg)](pyproject.toml)

## 快速开始

在 macOS 或 Linux 上，从源码启动控制台只需要 Python 3.9+。普通用户可直接执行以下命令。Linux root 首次安装见下方「服务器运行账号」。Fulcrum 使用 Python 标准库，直接提供 HTML、CSS 和 JavaScript，无需构建前端。

```sh
mkdir -p ~/workspace
cd ~/workspace
git clone https://github.com/Jaysong2012/fulcrum.git
cd fulcrum
python3 -m fulcrum serve
```

Web 只监听本机回环地址，默认 `127.0.0.1:7788`。首次配置和日常对话都可以在本机浏览器完成。`adapters.web.auth_token` 可给本机访问增加鉴权。远程测试时，可在自己的电脑上执行 `ssh -N -L 127.0.0.1:7788:127.0.0.1:7788 用户@服务器`，然后打开下面的本机地址。旧配置若监听了外部网卡，请将 `adapters.web.host` 改为 `127.0.0.1` 或 `::1` 后重启。

1. 打开 **http://127.0.0.1:7788**。新实例初始化时会在临时空目录中，用已安装的 Claude Code 和 Codex 各发一次简短模型请求，每个 CLI 最多等待 30 秒，可能计入原账号用量。能回复就直接进入对话，沿用 CLI 的登录、连接地址和默认模型。只有 Codex 可用时全队用 Codex；两者都可用时默认用 Claude Code，可以让助理给指定席位换用 Codex。
2. 如果检测未通过，可以在运行 Fulcrum 的系统账号下完成 CLI 登录，然后在「设置」点「重新检测本机 CLI」。也可以填写自定义网关的 **Base URL、API Key、模型名**，勾选 Messages（Claude Code）或 Responses（Codex），再点「保存并准备环境」。内核复用已安装的 CLI，需要安装时使用 npm。默认是一名助理、三名工作席位、`full_auto` 权限和 `~/workspace`。
3. 就绪后直接进入助理对话。发消息交代目标，助理会自行处理拆分、分派和核验，并在同一对话中发来需要你决定的问题和最终结果。侧栏的「执行记录」可以查看各席位的工作。首次接入自定义网关时，可以先交代一个简短任务验证模型推理。

试用时可以问「请读 fulcrum 仓库的 README，告诉我这个项目做什么、怎么启动」。上面的检出位置在默认工作区内。已有其他位置的 Git 仓库也可直接把绝对路径告诉助理，由内核为委托建立工作树。

远程试用时让服务器上的服务保持运行，例如在 tmux 会话里启动。若本机 7788 已占用，把 SSH 转发的本机端口改成 7789，浏览器打开 `http://127.0.0.1:7789`。网关只选 Responses 时，填写能直接追加 `/responses` 的前缀，通常以 `/v1` 结尾。两个协议共用的地址或模型不同，可以分别添加网关。

### 在手机上联系助理

在仓库根目录安装需要的渠道依赖，并用同一 Python 环境启动服务。也可以只安装 `.[wechat]` 或 `.[feishu]`。

```sh
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -e '.[wechat,feishu]'
python3 -m fulcrum serve
```

打开本机 Web 的「设置 → 手机渠道」，选择要绑定的平台。

- **微信**　点击「获取绑定二维码」，用自己的微信扫码并在手机上确认。如果手机显示配对码，在本机页面输入。显示「已绑定」后，在微信的助理对话里发送 `/status`。这条消息提供微信回送结果所需的对话上下文。
- **飞书**　点击「连接飞书」，用手机扫码或打开飞书授权页，确认创建个人机器人。页面若提示再次确认身份，用同一飞书账号完成确认。显示「已绑定」后，在机器人私聊发送 `/status`。个人模式由飞书签发机器人凭据，全程只需本机服务主动连接飞书。

**已有组织应用**的管理员可在启动服务的环境中设置 `FULCRUM_FEISHU_APP_ID` 和 `FULCRUM_FEISHU_APP_SECRET`。设置页随后会提供「组织应用」，成员使用自己的飞书账号授权。管理员需为应用启用机器人、接收单聊（`im:message.p2p_msg:readonly`）和发送消息（`im:message:send_as_bot`）权限，选择长连接并订阅 `im.message.receive_v1`，将应用发布到成员可用范围。

每个渠道绑定一个负责人的文字私聊。你可以用自然语言交代工作，在原对话回复 `/approve <编号> [说明]` 或 `/reject <编号> [原因]`。保持工作站和服务在线以接收通知。绑定记录保存在工作站数据目录的 `channels/` 下，重启后沿用。点击「取消或解除绑定」即可停止接收，新绑定不会接收旧对话的投递。

### 服务器运行账号

在装有 `useradd` 的 Linux 服务器上，以 root 首次安装时，将源码放在 root 管理、普通用户可读取的位置，例如 `/opt/fulcrum`。从该目录执行 `python3 -m fulcrum serve` 即可。首次 `init`、`serve`、`setup` 和安装脚本会创建或复用系统账号 `fulcrum`。新建账号使用 `/var/lib/fulcrum` 作为主目录，禁用登录。内核释放 root 和附加组权限后，使用该账号运行 Web、CLI、安装工具和工作席位。以普通用户启动时，直接沿用当前身份和环境。CLI 检测使用服务进程的账号；新建的 `fulcrum` 账号需要自己的 CLI 登录或网关配置。

新服务账号的配置位于 `/var/lib/fulcrum/.fulcrum/config.json`，默认工作目录是 `/var/lib/fulcrum/workspace`。首次连接 Web 时，在「连接凭据」中填入配置里的 `adapters.web.auth_token`。Web 和本地 CLI 共用这项鉴权。如需让助理修改 Fulcrum 自身，可在服务账号的工作区使用独立的 Git 检出，管理员安装目录继续由 root 管理。在普通账号的共享主机上，可执行 `python3 -m fulcrum init --with-token` 为新实例生成令牌。未设置令牌时，本机其他进程也能调用 Web API。

已有 root 实例的所有席位若已明确选择 `safe` 或 `read_only`，可以沿用。要与旧实例并存测试，在 root 管理的源码目录执行 `python3 -m fulcrum --config /var/lib/fulcrum/.fulcrum/config.json serve --port 7789`，然后在新实例填写网关。每个实例分别保存自己的数据库、工作树和密钥。需要迁移历史数据时，请先停服备份。

### 用自然语言调整配置

在助理对话中直接提出修改。例如「把最大并发实例调到 4」「新增一个使用 Codex 的 reviewer 角色预设」「把主网关的模型换成 my-model」「将每份委托的规划上限调到 20 轮」。内核检查配置，持久化实际变更并返回结果。也可以请助理查询当前设置。

通过同一入口可管理 `agents`（启用/禁用、二进制路径、默认模型、网关协议）、可复用角色预设 `profiles`（Agent/模型/Effort/权限/提示词模板）、动态池预算 `execution`（`max_concurrent_workers`、`default_agent`、`idle_warm_sec`、`auto_release`）、网关池、Web、插件及存储路径。旧版 `fleet.workers` 配置会自动兼容迁移至 `profiles` 与并发预算。要轮换密钥，可以说「更换主网关密钥」，在原对话的授权卡中私密填写。更换网关地址或代理时也要填写对应的密钥。此前的网关专属环境变量（如自定义认证头）仅适用于原地址和代理，需要时可在新配置中单独指定。敏感变更会列出待授权字段。服务自动重载已批准的启动配置，启动失败时恢复上一份配置。更改数据目录会切换所使用的状态库。高级表单可随时展开。

需要交互式安装时，在仓库根目录运行 `bash scripts/bootstrap.sh` 或 `python3 -m fulcrum setup`。脚本可以通过 npm 安装所选 CLI、创建工作目录并写入配置。运行 `python3 -m fulcrum doctor` 可检查本机是否就绪。通过 `python3 -m pip install -e .` 以可编辑方式安装后，也可以在其他目录使用 `fulcrum` 命令。

CLI 按 `--config`、`FULCRUM_CONFIG`、已有的 `./config.json`、`~/.fulcrum/config.json` 的顺序选择配置文件。Fulcrum 以 `0600` 权限保存配置，网关密钥支持 `${ANTHROPIC_API_KEY}` 这样的环境变量引用。[配置示例](config.example.json)

### 自定义 Agent CLI 与动态角色预设

在 Web 设置或配置文件的 `fleet.chief`、`agents.<id>`、`execution` 和 `profiles.<id>` 中配置助理、CLI 适配器、并发预算与可复用角色预设。`system_prompt` 用于补充专业分工、工作习惯和交付格式。留空时读取 `system_prompt_file`，两者都留空时直接使用内置提示词。两种写法都支持 `{seat_name}` 和 `{task_id}`。发生冲突时，内核规则优先。

角色预设或助理的 `workspace` 指定其工作目录，留空继承全局 `workspace_root`。工单指定仓库时，内核解析仓库名或已有 Git 仓库绝对路径，并在隔离的工作树中运行工单。同一委托内的不同任务可并发派发至不同的 CLI 适配器（Claude Code、Codex、Gemini CLI 或第三方自定义 CLI）。完整职责、能力与状态转换见[助理内核设计与能力盘点](docs/ASSISTANT_KERNEL.zh-CN.md)。

## 从命令行提交委托或管理动态实例

先启动服务（`python3 -m fulcrum serve`）。可以直接在终端探活 Agent CLI、提交完整目标，或直接拉起与管理动态 CLI 实例：

```sh
# 查看与探活已注册的 Agent CLI 适配器
python3 -m fulcrum agents list
python3 -m fulcrum agents probe

# 推荐：创建一份持久化委托，由助理全权拆解、跨批次跟进并汇总验收
python3 -m fulcrum goal create \
  --brief "比较工作目录里的供应商报价，写一段采购建议" \
  --boundary "可以读报价、写草稿，联系供应商前问我"

python3 -m fulcrum goal list

# 或：直接拉起与控制动态 Worker CLI 实例
python3 -m fulcrum worker spawn --agent codex --model gpt-5-codex --effort high \
  --repo my-repo --title "检查测试覆盖" \
  --prompt "阅读现有测试，指出一个重要但尚未覆盖的行为。"
python3 -m fulcrum worker list
python3 -m fulcrum worker read <instance_id>
python3 -m fulcrum worker stop <instance_id>
python3 -m fulcrum worker release <instance_id>
```

同一委托内针对同一仓库的串行批次工单会自动复用委托的特性分支与工作树，并行工单在独立工作树执行。下一批联调前，内核会汇合各工单的文件改动；遇到冲突，助理须安排整合和验证才能交付。检查改动后，可运行 `python3 -m fulcrum worktree-clean --task-id <task_id>` 移除已完成任务的工作树。

## 工作原理

| 组件 | 当前行为 |
| --- | --- |
| 席位与渠道 | 各工作席位可单独设置角色、运行时、权限模式和首选网关。内核按席位和渠道 ID 匹配对话。席位忙时，来自其他渠道的消息进入持久化队列。不同适配器应使用可区分的渠道 ID。 |
| Claude Code | 工作席位同一会话的追问可以注入运行中的进程。对话回合结束后，进程默认保温 5 分钟，退出后仍可恢复已保存的会话。默认复用窗口为 90 分钟，达到 35 轮或 Claude 会话记录达到 4 MB 时会切换到新会话。 |
| Codex CLI | 每轮通过标准输入向 `codex exec --json` 传入提示词。聊天和委托规划分别恢复自己的线程，助理每次收到新的状态摘要。 |
| 网关 | 可以在控制台增删、编辑、排序、固定和探测网关。自动模式识别到特定错误时，会将故障网关置于冷却期，并可为本轮执行一次故障切换重试。Claude 驱动还会识别部分看似成功的回复中出现的配额提示。 |
| 决策与防护 | L1 保存自治审计，L2 保存需用户拍板的决策与事前授权。Claude 的 `PreToolUse` 在工具执行前拒绝命中规则的调用，并让模型尝试其他方案。Codex 根据已发出的事件响应，操作此时可能已开始。实际隔离取决于 CLI 沙箱和操作系统权限。 |
| 存储与上下文 | SQLite 使用 WAL 模式持久化状态；工单完整报告落盘归档（`0600`），长委托自动向助理投递分级摘要与归档路径。进程内事件总线通过 SSE 实时推送状态。 |

用户在助理聊天中交代执行任务时，助理可以把原话交给内核创建持久委托，只读助理也可派单。Solo 助理的工作目录在 Git 仓库中时，内核自动进入委托特性分支的工作树；目录下有多个仓库时，助理先选择目标。每份委托默认最多规划 15 轮，可用 `runtime.max_planning_turns` 配置。达到上限时保留工件并暂停，核查后恢复会获得新一轮预算。

每个网关用 `protocols` 保存所选协议，例如 `["messages", "responses"]`。双选时填写公共 API 根地址（可带 `/v1`）和两种协议都支持的模型名。两个 CLI 分别访问该地址下的 `/v1/messages` 和 `/v1/responses`。若两个协议使用不同前缀或模型名，可分别添加两个单协议网关。单选 Responses 时填写 Codex 可直接追加 `/responses` 的 API 前缀。双选后可直接告诉助理「把 B 席位切到 Codex」。Chat Completions 留待有原生支持的 CLI 后接入。内核仍兼容旧网关的 `provider` 字段。自动切换只选兼容网关。旧配置依次根据绑定席位、可识别的模型名、默认运行时推断。模型列表返回 404 或 405 表示服务可达，推理能力由实际模型回合验证。

默认 `full_auto` 为 Claude Code 传入 `--dangerously-skip-permissions`，为 Codex 传入 `--dangerously-bypass-approvals-and-sandbox`。可在高级设置中为全局或单个席位选 `safe` 或 `read_only`。Claude Code 2.1.353 会拒绝 root 的跳过权限参数。新服务账号可以使用全自动模式。

高级设置可选择 `managed`（受管执行），让席位沿用本机 CLI 的权限设置。Claude Code 的原生工具授权请求会发到原对话。Codex 使用非交互式 `codex exec`，目前仅 Claude 接通了工具授权卡。对于委托中约定由你决定的事项，Fulcrum 记录答复，交回助理继续办理。

Claude 的 `safe` 模式预先放行常用核验命令，包括 `git status`、`pytest -q`、`python3 -m unittest discover -s tests` 和 `npm test`。运行测试会执行当前仓库的代码。Claude 需要人工确认工具时，原对话会显示调用参数。签批只答复当前进程中的这一次调用，取消或重启会使请求过期。`read_only` 席位继续禁用 Bash。

### 聊天命令

适配器将消息标记为来自负责人时，以下命令由内核直接处理，无需调用模型（适用于 Web、微信和飞书对话）。

| 命令 | 作用 |
| --- | --- |
| `/goal <目标> \| <范围>` | 直接从当前聊天渠道提交一份持久化委托。 |
| `/goals` | 查看近期委托的状态、工单完成数及待答复请求 ID。 |
| `/todo` | 列出尚未处理的 L2 决策与授权请求。 |
| `/approve <id> [说明]`、`/reject <id> [原因]` | 在对话中直接批准（默认采用建议）或拒绝待决项，自动推进或终止关联委托。 |
| `/status` | 查看并发预算、已注册 Agent CLI、活跃动态实例、委托概览、已加载适配器、当前网关和待决事项数量。 |
| `/workers` | 查看并发预算占用、已注册 Agent CLI 及当前活跃动态实例（`instance_id` / `agent_id` / `model` / `status` / `keep_open`）。 |
| `/agents` | 查看已注册 Agent CLI 状态（`/agents probe` 触发实时探活）。 |
| `/gateway`、`/gateway auto`、`/gateway <id>` | 分别用于探测网关、恢复自动选择、对兼容协议固定网关。其他协议保持自动选择。 |
| `/stop` | 停止所选席位（若正在执行委托则安全暂停）并清空该席位队列。 |
| `/new` | 停止所选席位、清空其队列，下次在当前渠道中开始新会话。 |

### 接入其他消息渠道

仓库内置 Web、微信和飞书渠道。接入其他即时通信服务时，实现 `ChannelAdapter`，将渠道消息转换为内核接受的格式，并把回复发回原渠道。示例预留了轮询和发送的位置，需要接入对应服务的 API。[适配器示例](examples/custom_adapter_example.py)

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

- **重启恢复。** 委托及待决项保存在 SQLite。重启前正在执行的步骤标为中断，用户可以检查现场后恢复。排队中的席位聊天在重启后继续派发。
- 每个会话最多保留两段 4 MiB 的原始 CLI 事件日志。SQLite 中的对话、委托、决策、审计以及完整工单报告持续保留。长期部署需要归档时，停止内核，备份整个数据目录及另行配置的工作树和仓库；可将下一阶段的运行指向新的数据目录。
- **权限与日志。** 用户的授权答复不会提升 CLI 沙箱等级。开启防护时，Claude Code 通过 `PreToolUse` Hook 在危险命令或敏感文件读取执行前同步阻断，Codex 在所选沙箱中运行，内核观察到命中规则的 CLI 事件后会停止该回合，需核查已发生的副作用；Fulcrum 同时对写入执行记录和标准错误日志中的已识别密钥进行脱敏。模型客户端和仓库生成的其他文件由各自管理。

## 测试与路线图

```sh
python3 -m unittest discover -s tests -v
```

测试覆盖任务分派、跨渠道排队、失败回报、网关选择、Web API 和工作树清理。子进程场景会启动本地脚本来模拟 Claude 和 Codex 的事件输出，无需付费调用模型。本机已安装 Claude Code 时，另有回环网关测试实际验证非交互命令权限和 Hook 拒绝后的恢复。[原生 CLI 测试](tests/test_claude_permissions.py) · [端到端场景测试](tests/test_end_to_end_scenarios.py)

当前实现面向单工作站。Web、微信和飞书共用同一委托内核。多节点协同、更多运行时、定时任务及 Webhook 触发器属于后续规划。[架构说明（英文）](docs/ARCHITECTURE.md)

## 许可证

[MIT © 2026 Jaysong2012](LICENSE)
