# 欢迎大家体验我的超级Agent工作台

> 我用纯 Python 3.9+ 标准库和单文件 SQLite WAL 写了一套开源个人超级 Agent 工作台 Fulcrum（v0.7.3，MIT 协议）。它直接复用你本机已经登录好的 Claude Code 和 OpenAI Codex，不需要另配 API Key，通过三层分立架构把多话题编排、读写双闸门动态执行、40 位 SHA 机器验收、0-Token 快速查询审批以及飞书团队多人只读协作整合成一套可以 7×24 运行的本机工作台。

## 单终端跑 Claude Code 和 Codex 时的四个常见瓶颈

日常重度使用 Claude Code 或 OpenAI Codex CLI 写代码，很快会撞上四类工程限制：

1. **长会话上下文污染与同源盲区**：在同一个终端里连续完成调研、编码和自审，聊过四五十轮后上下文膨胀，模型容易遗忘早期约束；由写代码的同一上下文继续做 Code Review，也难以发现自己的假设偏差。
2. **并行作业缺乏隔离**：同时打开三四个终端改同一个仓库，分支切换、暂存区状态和未提交改动容易互相覆盖，哪个终端卡在等待权限或网络超时也缺少统一视图。
3. **控制面与执行面耦合，人必须盯屏**：一个复杂重构跑到中途弹出确认请求，人离开工位后任务就原地空等；笔记本合盖休眠再唤醒时，后台子进程容易断开，瞬时断网还会把健康上游误打进冷却状态。
4. **重型平台部署门槛高**：多数 Agent 编排项目需要 Docker、Redis、Postgres 和前端构建链，还要把 API Key 重新交出去托管，而本机其实早已装好并登录了 `claude` 和 `codex`。

Fulcrum（支点）从这四个具体问题出发，核心内核完全使用 Python 3.9+ 标准库编写，状态落盘在单文件 SQLite WAL，Web 控制台仅监听回环地址 `127.0.0.1:7788` 且无需前端构建步骤。

## 三层分立：通道快速面、多 Leader 编排池与动态 Worker 池

Fulcrum 把消息交互、多话题协调与代码执行拆成三个职责清晰、状态解耦的平面，所有渠道和子进程共享同一份 SQLite WAL 事实源：

![Fulcrum 三层分立架构全景](assets/arch-three-layer.png)

三个平面的职责分工如下：

| 架构层面 | 核心组件 | 职责边界 |
| :--- | :--- | :--- |
| **Layer 1 · 全渠道入口与 0-Token 快速面** | Web 6 视图驾驶舱、`fulcrum chat` CLI、飞书机器人、微信私聊 | 负责消息收发、斜杠命令直读数据库、`#N` 决策秒批与撤回急停，高频状态查询不唤醒大模型 |
| **Layer 2 · 多实例 LeaderPool 编排面** | `owner:main`、`owner:topic:*`、`owner:ch:*`、`ext:feishu:*` | 按 `(source_adapter, channel_id, leader_key)` 独立排队，受并发信号量保护，闲置温回收并支持 `--resume` 续接，每个分片拥有物理隔离的 `HANDOFF_MEMO.md` |
| **Layer 3 · 读写分级动态 WorkerPool 与护栏** | Claude Code / Codex 适配器、Detached 监督器、Git Worktree、L1/L2/L3 护栏 | 受总并发与写配额双闸门调度，写任务强制进独立 Worktree，交付前经机器验收并由运行时护栏拦截高危操作 |

打开本机 Web 驾驶舱的「动态实例」视图，可以直接看到这三层的实时状态：顶部汇总 Layer 2 的活跃 Leader 数、Layer 3 的总并发与写配额占用，以及待拍板的 L2 决策数量；下方以归属树展示每个 Leader 名下正在运转的动态 Worker。

![Fulcrum 三层态势驾驶舱](assets/cockpit-instances.png)

图中常驻主控 `owner:main`、并行话题分片 `owner:topic:auth-v2`（正在独立 Worktree 里运行 `required_checks`）与飞书同事的外部只读分片 `ext:feishu:*` 各自排队、物理隔离，互不阻塞。

## 架构、编码与交叉审查分立，用 40 位 SHA 证据链替代模型自证

为了避免同一个会话既写代码又自证正确，Fulcrum 在内核中内置了基于角色的 Prompt 分层路由（`architect` / `coding` / `review` / `research` / `audit`）以及 T0 / T1 / T2 三档任务治理机制。整个交付链路通过机器验收与 Git 证据链串联，不依赖模型口头声称测试通过：

![架构、编码与交叉审查分立闭环](assets/arch-separation-of-powers.png)

四个环节的运行时约束全部固化在调度内核里：

- **`architect`（强制只读）**：带 0 号前置实证门禁，要求先读源码核实假设，允许直接证伪不成立的前提，最终输出唯一推荐方案与结构化契约（`READY_FOR_CODING` 或 `NEED_OWNER_DECISION`）。
- **`coding`（隔离 Git Worktree 写模式）**：自带反熵增契约、7 项高危自检和 Stop Rule。编码过程中一旦发现设计契约与真实源码冲突，必须停下反向汇报，禁止绕开测试或强行补丁。
- **`required_checks`（洁净环境机器验收与 2 轮自修）**：写任务结束前，内核在剥离敏感环境变量的洁净进程里执行预设验收命令与轻量语法卫生检查（如 `@python-syntax-hygiene` 走内存编译，不会生成 `__pycache__` 污染工作树）。验收失败时，内核用 `extract_failure_summary` 精准截取 Traceback 或断言失败行，自动打回原 Coding 会话修复，最多 2 轮；超过 2 轮仍未通过则触发不变量 I-10，强制熔断并生成任务级 L2 Gate 交由人工介入。通过后，内核锁定 40 位 `HEAD` Commit SHA 和 `worktree_clean=true` 快照。
- **`review`（强制只读，推荐配 Codex 交叉审查）**：下游只读审查自动注入上游的 40 位 SHA 证据链。首轮执行五刀全量正交审查，第 2 轮起自动切换 `--cr-scope incremental` 增量复审，输出 `LGTM`、`LGTM_WITH_NITS` 或 `REQUEST_CHANGES` 三态裁决；触及轮次上限（T0/T1 为 2 轮，T2 为 3 轮）自动熔断升级给负责人，避免模型之间来回拉扯。

在「执行记录」视图里，可以逐条核对不同 CLI 引擎的角色分工、40 位 SHA 证据与三态裁决结果。比如用 Claude Opus 做架构调研、Claude Sonnet 在 Worktree 中写代码并跑验收、再用 Codex `gpt-5-codex` 做异构交叉审查，各取所长且全程留痕。

![异构动态 Worker 与三权分立裁决流](assets/cockpit-workers.png)

## 高频查询、手机秒批与撤回急停：把控制开销压到 0 Token

在日常调度中，大部分交互属于查状态、批决策或紧急止损，没必要每次都排队等模型推理。Fulcrum 在 Layer 1 切出了一条直连 SQLite WAL 的 0-Token 快速路径：

1. **毫秒级态势查询**：在 Web、终端 `fulcrum chat`、飞书或微信里发送 `/board`（三层总览）、`/team`（Leader 与 Worker 归属树）、`/done`（今日完工台账）、`/waves`（多仓波次进度）或 `/todo`（待决列表），直接查库返回，本机实测 `/board` 约 10 ms、`/team` 约 1 ms，消耗 0 Token。
2. **L1 / L2 / L3 三层治理与 `#N` 秒批**：低风险动作走 L1 静默闭环；高危命令和受保护路径走 L3 硬护栏拦截（Claude Code 走同步 `PreToolUse` Hook，Codex 走流式事件监控配合进程组强杀，禁止换工具、换 CLI 或用审批绕过）；只有真正影响结果的取舍才触发 L2 例外挂起（支持 `goal`、`task`、`tool` 三级 Scope），推送 5 段式自包含决策卡（含背景原话、选项影响与默认推荐）。你在手机飞书里直接回复 `#1 1`，实测 0.52 秒即可完成 0-Token 审批放行并自动续跑下游任务。
3. **撤回消息一键急停与异步表情回执**：发错需求或发现任务跑偏时，直接在飞书撤回原消息，内核消费 `im.message.recalled_v1` 事件触发 `handle_recall`，0 Token 立刻终止在途任务并收敛未决项。日常发消息给机器人时，后台会异步附带飞书官方 `OnIt` 表情回执，无需盲等模型首字返回即可确认已收到。

![Web 助理对话与 0-Token 快捷视图](assets/cockpit-chat.png)

![L2 例外驱动决策收件箱](assets/cockpit-decisions.png)

## 飞书团队多人私聊与租户级只读隔离

从 `v0.7` 开始，Fulcrum 支持在飞书里直接面向同团队同事开放只读协助，权限策略提供三档可调，配置在 Web 设置页实时生效：

- **`owner_only`（默认）**：仅已绑定的负责人本人私聊有效，其他账号消息一律拒收。
- **`tenant_readonly`**：严格校验飞书事件的 `tenant_key` 一致（跨租户全部拦截），同团队其他成员可直接私聊机器人，系统自动将其路由到物理隔离的 `ext:feishu:*` 只读 Leader 分片。同事可以查代码结构、问技术方案、查看脱敏公共黑板，但运行时强制禁用写工具、禁止改配置、禁止审批 L2 决策，也屏蔽了 `/board`、`/team`、`/done` 等私密视图。
- **`allowlist` 与群内 `@机器人`**：可将信任协作者加入白名单，各自拥有独立的 `owner:topic:feishu-*` 分片互不串台；在同团队群聊中 `@机器人` 触发时，系统通过 `GroupContextWindow` 维护脱敏后的群公开上下文滑窗，防止私聊上下文外泄到群里。

## 面向主力电脑 7×24 运行的工程补丁

个人电脑随时会合盖休眠、切网、升级重启或磁盘吃紧。为了能让工作台长期挂在自己的 macOS 或 Linux 主力机上稳定运行，内核补齐了六个针对真实故障场景的机制：

- **Detached 独立进程托管**：后台动态 Worker 由独立监督器运行在 `<data_dir>/runs/<instance_id>/`。Fulcrum 主进程重启或升级版本后，启动期自动扫描并重连仍在运行的 Worker，或补采离线期间已经结束的任务结果。
- **macOS DarkWake 休眠门禁**：通过双时钟差值（`time.time` 对比 `CLOCK_UPTIME_RAW`）结合 `ioreg` 探测笔记本合盖与暗唤醒，唤醒后先执行网络稳态探活再放行派发，避免开盖瞬间的瞬时断网误把健康网关打进冷却池。
- **`.jsonl` 0-进展原子回滚与三态上下文水位**：模型调用失败写进会话文件的脏数据在退出时持 `LOCK_EX` 原子截断；水位控制器读取 `compact_boundary` 后的真实 `ctx_tokens`，在 Prompt Cache 仍热时趁热触发 `/compact` 或双层交接，缓存已过期时直接走 0-Token 本地冷换班，不为换班额外消耗模型费用。
- **配置快照 SHA-1 去重与网关精准故障隔离**：常驻主控按 `session_id` 对环境配置快照做 SHA-1 去重，避免每轮对话重复灌入约 3 KB 配置 JSON；多网关容灾支持识别伪 HTTP 200 限流、单模型 404 精准隔离与 403 冷却，减少连坐误伤。
- **5 重门禁 Worktree GC 与生产目录保护**：后台清理 Worktree 前依次校验活跃占用、未提交改动、未合入分支、保护分支与保留窗口，同时在测试态对 OS 真实主目录（经 `pwd.getpwuid` 获取）加硬熔断，防止测试脚本误删本机数据。
- **标准库 Cron / Webhook、四态事项与 Obsidian 只读投影**：内置 5 字段 Cron、Interval 与签名 Webhook（支持 0-Token Shell `--precheck` 前置门控，未命中条件不唤醒模型），配套 `in_progress / waiting / needs_you / done` 四态事项分流与 `TopicCoordinator` 读复用/写独占锁，还支持把 `HANDOFF_MEMO.md` 和每日完工台账单向脱敏投影到 Obsidian Vault。

![自动化、四态事项看板与 Topic 防打架锁](assets/cockpit-ops.png)

## 零重配复用本机 CLI，三分钟在本地跑起来

只要你电脑上的 `claude` 或 `codex` 命令原本就能正常执行，Fulcrum 启动后会自动并发探活并直接复用现有登录态，不需要把 API Key 重新配置一遍；如果有多个中转或自定义端点，也可以随时在配置里开启多网关故障切换池和按角色 `model_routing`。

Fulcrum 目前支持 **macOS / Linux / Windows WSL2**，代码库包含 30 个测试模块、301 项自动化单元测试。按下面三条命令即可在本机安装并设为开机自启常驻服务：

```sh
# 1. 一键安装（推荐 uv；使用微信/飞书加 [all]，纯 Web + CLI 可省略 [all]）
uv tool install "fulcrum-os[all] @ git+https://github.com/Jaysong2012/fulcrum.git@v0.7.3"
# 未安装 uv 时也可用 pipx install，或直接 pip install GitHub Release 中的 .whl 包

# 2. 注册并启动后台常驻服务（macOS launchd / Linux systemd --user）
fulcrum service install

# 3. 打开本机驾驶舱，或在任意终端直接对话（支持 --topic 切分片与管道输入）
open http://127.0.0.1:7788
fulcrum chat
```

装好后可以先在 Web 或终端里敲 `/board` 看全局探活状态，也可以对照仓库里的 [3 分钟上手速查卡](QUICKSTART.zh-CN.md) 跑一遍多话题并行和三权分立交付流程。如果你平时也在用 Claude Code 或 Codex，欢迎安装体验、提 Issue 或一起完善更多 CLI 适配器。

---

Fulcrum 开源仓库：https://github.com/Jaysong2012/fulcrum
