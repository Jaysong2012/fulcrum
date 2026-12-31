# 助理内核设计与能力盘点

## 核心定位与设计判断

Fulcrum 是在用户工作站上运行的个人助理内核。用户把目标、资料和授权范围交给助理（配置中的 `fleet.chief`），助理不再受限于固定的静态工作席位，而是通过**动态多 Agent CLI 实例池（`WorkerPool`）**按需拉起本机各类编程 CLI（Claude Code、OpenAI Codex、Google Gemini CLI，或自定义 `AgentCliAdapter` 插件）完成工作。

1. **助理在委托范围内有决策权。** 助理负责拆解目标、动态选型与分派、跟进执行、核对交付和处理可恢复的失败。需要用户拍板的事项由内核送回原对话，答复后接着推进同一份委托或对应子任务。
2. **可插拔 BYO-CLI + 有序 BYO-Gateway，不重造底座轮子。** 通过统一的 `AgentCliAdapter` SPI 直接调度本机多类原生 CLI，复用各自的工具链、Prompt Cache 与操作系统沙箱；同时在内核层为支持托管协议（`messages` / `responses`）的 CLI 提供有序 N-Gateway 容灾池，吸收限流、整点配额墙、伪装成 HTTP 200 的配额提示与多引擎混跑问题。
3. **单核多端，状态归内核，交互归渠道。** 任务状态机、动态实例元数据、工作树、待决项和审计全部落盘在工作站 SQLite（WAL 模式）中。Web 是内置本机驾驶舱；任何实现了 `ChannelAdapter` 的即时通信渠道（微信、飞书等）都直接复用同一套委托、任务级/委托级 L2 签批、投递去重与原对话交付闭环。

首次初始化及在「设置」触发「重新检测本机 CLI」时，内核会在实际服务账号下默认并发探活 Claude Code 与 Codex（各自于独立空临时目录发送简短探活请求，超时 30 秒），验证通过即沿用其登录态、默认模型与连接配置；无需强配托管网关即可开始对话。全量已注册 CLI（含 Gemini CLI 与第三方自定义插件）的实时探活，可通过 `fulcrum agents probe`、聊天指令 `/agents probe` 或 Web **动态实例 → 探活全部 CLI**（`AgentCliRegistry.probe_all()`）随时触发。选择自定义网关时填写地址、密钥、模型名并勾选协议（`messages` 对应 Claude Code，`responses` 对应 Codex；不依赖托管网关协议的 CLI 如 Gemini CLI 直接沿用本机认证）。

日后配置本身也是助理可直接执行的动作：用户在对话中提出修改（如调整 `execution.max_concurrent_workers`、增删 `profiles` 角色预设、切换 `agents.<id>` 或网关配置），助理返回按字段路径表达的结构化变更，由 `ConfigService` 统一校验并落盘。普通设置立即对后续任务生效，敏感设置进入 L2 签批，私密凭据通过独立私密字段提交，需要重启的配置在启动失败时自动回退至上一份配置。

---

## 三层分立超级工作台架构全景

Fulcrum 采用清晰解耦的三层分立架构，彻底突破单助理串行瓶颈与读写混排互踩：

```text
Layer 1 · 通道与 0-Token 快速面（adapters/、commands.py、observer.py、handle_recall）
  ├─ Web 7 视图回环驾驶舱（含独立分屏 Worker 观测台）/ 终端 CLI / 微信 / 飞书 / 自定义 ChannelAdapter
  ├─ 0-Token 态势与观测：/board · /team · /done · /watch · /status · /workers · /todo · /topics
  └─ 0-Token 交互控制：#N 秒批 L2 · /steer 现场指导 · /inject 热注入 · handle_recall 撤回急停
                        │
                        ▼
Layer 2 · 多实例 LeaderPool 与同群公开滑窗（leader_pool.py、leader_routing.py、projects.py）
  ├─ 常驻 owner:main + 并行 owner:project:<id> / owner:topic:<slug> / owner:ch:* + ext:* 只读分片
  ├─ 全局主控实时感知全量已注册 Projects；项目分片独立持有主目录工作区与全部关联目录上下文
  ├─ 受 execution.max_active_leaders（默认 6）并发上限与 leader_idle_sec（300s）温缓存回收约束
  ├─ 物理隔离目录 <data_dir>/leaders/<slug>/handoff/HANDOFF_MEMO.md（0700/0600）
  └─ 同群公开消息滑窗（GroupContextWindow，自动脱敏）+ Worker 精确回传 caller_leader_key
                        │
                        ▼
Layer 3 · 读写分级动态 WorkerPool + 一等项目多仓隔离 + 防打架 + 机器验收 + 硬护栏
  ├─ 读写分级闸门：总并发 max_concurrent_workers + 写配额 max_write_workers（只读任务绕过写配额）
  ├─ 一等项目多仓隔离：主项目 + linked_projects 每个可写 Git 仓自动建独立 Worktree，readonly_dirs L3 写拦截
  ├─ AgentCliRegistry SPI（claude / codex / gemini / 自定义插件）+ 可选 profiles 预设
  ├─ Detached Runner（重启自动重连）+ 双阈值看门狗 + 隔离 Git Worktree
  ├─ TopicCoordinator（同作用域读在途复用 + 可选独占写锁 + 僵尸锁自愈 + 脱敏黑板）
  ├─ required_checks 机器验收：写任务 2 轮自动修复（MAX_CHECK_REPAIR_ROUNDS=2）失败即熔断转任务级 L2 Gate
  └─ L1/L2 三级 Scope 治理 + L3 原生 Hook / 流式强杀硬护栏
```

### 核心分层职责

1. **Layer 1 通道与 0-Token 快速面**：按 `(source_adapter, channel_id, leader_key)` 独立排队，所有实时态势面板（`/board` 超级态势板、`/team` `Leader → Worker` 归属层级树、`/done` 今日自主闭环战果台账）、`#N` 秒批、活进度卡热注入与消息撤回急停（`handle_recall`）均由内核 0-Token 瞬时响应。
2. **Layer 2 多实例 `LeaderPool`（`leader_pool.py` / `leader_routing.py`）**：
   - 主人对话默认进入常驻 `owner:main` 分片；带 `topic_slug` 自动路由至并行 `owner:topic:<slug>`，开启 `execution.leader_per_channel=true` 时按渠道分片 `owner:ch:<adapter>:<channel>`；开启 `multi_identity_enabled=true` 后外部协作方严格落入 `ext:<adapter>:<channel>:<peer>` 只读分片。
   - 受 `execution.max_active_leaders`（默认 `6`）并发信号量约束；非 resident 分片空闲满 `execution.leader_idle_sec`（默认 `300s`）自动回收释放内存槽位，同时在 SQLite `leaders` 表保留 `session_id` 支持 90 分钟 `--resume` 续接；常驻 `owner:main` 永久免疫回收，依托 `ctx_tokens` 三态水位保持健康。
   - 同群公开消息（`is_public=True`）写入脱敏滑窗 `GroupContextWindow`，避免私人指令与密钥泄露；Worker 完成、失败或触发验收熔断时，严格按 `caller_leader_key` 精确回传发起该工单的 Leader 分片。
3. **Layer 3 读写分级动态 `WorkerPool` 与可选 `profiles`**：
   - **总并发与写配额双闸门**：`execution.max_concurrent_workers`（默认 `3`）约束总活跃 Worker 数，`execution.max_write_workers`（约束在 `1..max_concurrent_workers`）专管写任务（`exec_mode="write"`）。只读任务（`exec_mode="read"`，显式指定或由 `read_only` / `external_readonly` 推断）**不占写配额**，写配额占满时仍可在总并发余量内并行直通。
   - **预算满额自动回收与排队**：达到总并发或写配额上限时，内核先在锁外按需调用 `reclaim_one_idle()` / `reclaim_one_idle(exec_mode="write")` 回收最老的非 `keep_open` 且无未决工具权限的空闲实例；仍满额则入 `_pending_dispatches` 排队（`status="queued"`），槽位释放时即时唤醒。
   - **`required_checks` 2 轮自动修复与熔断（`fulcrum/core/verification.py`）**：写任务配置 `required_checks` 后，内核在剥离模型凭据的洁净环境中自动逐条执行验收命令；失败时把精简诊断回喂同一 Worker 自动修复，最多 `2` 轮（`MAX_CHECK_REPAIR_ROUNDS = 2`）；仍失败即触发熔断，将实例切至 `waiting_gate` 并创建非阻塞任务级 L2 Gate（`scope="task"`），杜绝无限烧 Token 空转。
   - **`keep_open` 与空闲回收保护**：对标记 `keep_open=true` 或存在未决工具授权的实例，内核严格保护其不被 watchdog、空闲回收或预算抢占，直至显式关闭 `keep_open` 或调用 `release`。
   - **可选 `profiles`（可复用角色预设）**：封装常用 `agent`/`model`/`effort`/`permission_mode`/`role`/`workspace`/`system_prompt` 组合，单次派发可按需覆盖任意字段。

### 旧版 `fleet.workers` 无损自动迁移规则

升级已有安装时，无需手工重写配置文件或清空数据库：
- **并发预算迁移**：若未显式配置 `execution.max_concurrent_workers`，内核自动取旧 `fleet.workers` 数量（至少为 `1`）；未配置 `max_write_workers` 时默认为 `max(1, min(3, max_concurrent_workers))`（当 `max_concurrent_workers > 3` 时默认上限为 `3`）。
- **默认引擎迁移**：若未显式配置 `execution.default_agent`，自动从 `runtime.provider` 归一映射（`claude-code` → `claude`、`openai-codex` → `codex`）。
- **角色预设派生**：若配置中未显式提供 `profiles`，内核自动将每个旧 `fleet.workers` 条目无损映射为同名 `profiles.<id>`，保留原有提示词、工作目录、权限模式与首选网关；旧式 `worker` 参数在 `/api/dispatch`、CLI 与委托协议中仍可按预设名匹配。
- **二进制路径合并**：`agents.claude.bin` / `agents.codex.bin` 自动兼容读取旧 `runtime.claude_bin` / `runtime.codex_bin`。
- **SQLite 增量迁移**：启动时自动执行幂等 `ALTER TABLE ... ADD COLUMN` 与 `CREATE TABLE IF NOT EXISTS`，为 `sessions` 补齐 `instance_id`、`agent_id`、`model`、`effort`、`keep_open`、`profile_id`、`ctx_tokens`、`compact_count`、`session_scope`、`leader_key`、`caller_leader_key`、`exec_mode`、`trigger_message_id`、`worker_role`、`tier`、`cr_round`、`max_cr_rounds`、`cr_scope`、`domains_json`、`cr_verdict`、`architect_status`，为 `decisions` 补齐 `scope`、`dispatch_id`、`short_no`、`initiator`、`source_channel`、`origin_quote`、`impact_summary`，并自动建立 `automations`、`automation_runs`、`items`、`topics`、`topic_subscribers`、`leaders` 表，历史数据零丢失。

### Detached Worker 重启重连、双阈值看门狗与真实 `ctx_tokens` 水位

1. **Detached Worker Runner（`fulcrum/core/detached_runner.py`）**：默认开启 `execution.detached_workers=true`。动态 Worker 由独立子进程监督器托管运行在 `<data_dir>/runs/<instance_id>/`（`spec.json` 不含明文密钥，`meta.json`/`result.json` 原子 `os.replace` 落盘，`events.jsonl` 逐行刷盘，`live_inbox.jsonl` 支持 0-Token 热注入）。内核重启时 `WorkerPool.reconcile_detached_runs()` 自动重连仍在存活的 Runner、补采离线期间已完工的 `result.json`、清理无结果崩溃现场。
2. **双阈值看门狗**：支持独立的无输出空闲超时（`execution.worker_idle_timeout_sec`，默认 900 秒）与最大墙钟超时（`execution.worker_max_wall_sec`，默认 3600 秒），基于 `CLOCK_UPTIME_RAW` 避免 macOS 休眠误杀；等待工具权限签批期间自动暂停计时。
3. **真实 `ctx_tokens` 三态水位与 0-Token 冷轮转（`fulcrum/core/waterline.py`）**：自动从 Claude/Codex/Gemini 流式事件提取真实 `ctx_tokens`（缺失时用保守字符估算兜底）：
   - **热缓存窗内（`idle_sec <= cache_hot_window_sec`，默认 270 秒）**：触及软阈值触发 `hot_compact`（最多 `max_hot_compacts=2` 次），触及硬阈值触发 `hot_rollover` 趁 Prompt Cache 温热生成 `<=1500` 字脱敏 `HANDOFF_MEMO` 后轮转。
   - **冷缓存窗外（`idle_sec > cache_hot_window_sec`）**：绝不为压缩或交接唤醒大模型；触及隔夜空闲、冷态高 Token 或硬上限时，走 `cold_zero_token_rollover` 仅从 SQLite 本地 0-Token 构建脱敏 `HANDOFF_MEMO`（`0600`，按 `scope_key` 物理隔离）并无缝切入新会话。

### 事件自动化、四态事项分流与 0-Token 交互体验

1. **事件自动化（`fulcrum/core/automations.py`）**：内置标准库 5 字段 `cron`、`interval` 与签名入站 `webhook`（`POST /api/webhooks/<id>`，校验 `X-Fulcrum-Token` 或 HMAC-SHA256 `X-Fulcrum-Signature`，密钥仅存环境变量名不落库）。支持 `--precheck` 最小化环境前置脚本，非零退出以 **0 Token** 跳过模型拉起（`skipped_precheck`）。
2. **四态事项分流（`fulcrum/core/items.py`）**：将工作严格分流为 `in_progress`、`waiting`（带 `waiting_note` 与可选 `automation_id`）、`needs_you`（强校验必须绑定有效未决 L2 `decision_id`，常规进度绝不污染负责人注意力）与 `done`（`canceled`），支持 CAS 乐观锁（版本冲突返回 HTTP `409`）及与 `DecisionCenter` 的自动联动。
3. **0-Token 交互体验、三层工作台面板与撤回急停**：支持 `/board`（三层实时态势板）、`/team`（`Leader → Worker` 归属树）与 `/done`（今日自主闭环台账）0-Token 直出（对 `external_readonly` 拒绝）；支持活进度卡原地编辑（`ChannelAdapter.edit_message`）、5 段自包含 L2 卡片与稳定短编号 `#N` 0-Token 秒批（`#1 1` / `#1 拒绝 原因`，支持 `react_message` 表情回执）、直接回复进度卡或 `/inject <instance_id> <指令>` 热注入，以及消息撤回急停 `handle_recall`（精准终止 `trigger_message_id` 关联在途/排队 Leader 与 Worker 并级联作废未决工具权限与任务级 L2 Gate，`external_readonly` 越权撤回返 `403`）。

### 可选多身份 `SessionScope` 与 `TopicCoordinator` 防打架插件

1. **可选多身份 `SessionScope`（`owner` | `external_readonly`）**：默认 `execution.multi_identity_enabled=false` 时直接拒绝非主人 `external_readonly` 会话与派发（返回 `multi_identity_disabled` / HTTP `403`），保持单主人零侵入闭环。显式开启 `multi_identity_enabled=true` 后，当外部渠道/协作方透传 `external_readonly`（或 `is_owner=False`）时：
   - 权限硬收敛为 `read_only`：`guardrails.py` 启用只读策略集（事前拒绝 `Edit`/`Write`/`NotebookEdit`、写类/包装/脚本解释器/破坏性 `Bash` 以及配置/密钥/运行态目录 `runs`/`tasks`/`handoff`/`state` 读取），Claude 自动下发只读 `PreToolUse` Hook，非 Hook CLI 走只读沙箱 + 流式进程组强杀；
   - 隐私与记忆物理隔离：严禁读取主人的 `HANDOFF_MEMO`、实时委托摘要、内核配置与主人私密斜杠命令（`/goals`/`/todo`/`/items`/`/workers`/`/status` 均硬拦截，仅开放 `/agents` 与公开 `/topics`），仅允许注入显式公开且经过 `redact_secrets()` 过滤的脱敏公共黑板摘要；
   - 严禁触发配置变更（`ConfigService` 抛 `PermissionError` / Web 返回 `403`）、代批 L2 决策或向负责人在途 Worker 热注入（均 0-Token 硬拒绝）。
2. **`TopicCoordinator` 防打架中间件（`fulcrum/core/topic_coordinator.py`）**：派发携带 `topic_key` 时生效（无 `topic_key` 零开销直通；探活回调与广播均在锁外执行，杜绝与 `_dispatch_lock` 的 AB-BA 死锁）：
   - `read` 模式：同 `session_scope`（或显式 `is_public=True`）命中同 `topic_key` 在途读任务时登记进 `topic_subscribers` 返回 `subscribed_inflight`，不重复拉起 Worker；主人私密在途读与 `external_readonly` 物理隔离（`ext_ro::` 命名空间），杜绝跨身份截获；
   - `write` 模式：默认兼容快照分叉并行写（`exclusive_write=False`），声明 `exclusive_write=True` 或命中独占写锁时返回 `write_locked`；持有人终态/崩溃或超期自动触发僵尸锁自愈；
   - 脱敏公共黑板：`settle_topic()` 强制 `redact_secrets()` 并按 `is_public` 可见性与 TTL 落盘，可通过 `/topics` 与 `GET /api/topics` 查看。

---

## 用户交付的是目标

用户可以交代「根据这几份报价写一段采购建议，优先考虑交期，下单前问我」，然后离开页面。助理负责读取材料、拆解核对、必要时拉起动态 Worker 处理子任务，并把整理好的建议送回原对话。用户随时可以在原对话补充要求、拍板或查询进度。

Web 在本机回环地址提供配置、助理对话、执行记录与动态实例驾驶舱。微信通过扫码确认负责人，飞书默认由用户扫码或打开授权页创建个人机器人；预配组织应用的工作站也可通过设备授权绑定成员。内核按飞书确认的应用、租户和用户身份收取私聊，通过工作站向外建立的长连接接收事件。Web、微信、飞书按 `(source_adapter, channel_id)` 独立排队与维护对话会话，互不阻塞，且统一支持 `/goal`、`/goals`、`/todo`、`/approve`、`/reject`、`/status`、`/workers`、`/agents`。

---

## 助理怎样行使决策权

| 遇到的情况 | 助理的责任 |
| --- | --- |
| 已经授权，事实充分，按用户给的条件能确定该怎么做 | 自己决定并执行。可以自行查清的情况先查，再继续。动态选型（选用哪个 CLI / 模型 / 角色预设）、分工、先后顺序、效果相同的做法都由助理处理，用户按需查看执行记录或动态实例。 |
| 存在会改变结果的多个可行方案，已有条件不足以取舍，或核实后仍有关键疑点、发现用户尚未接受的风险 | 在产生影响前停下这一步。回到原对话说明需要决定什么、各选项的后果和助理的建议。需要扩大权限时，写清具体动作与范围，等用户答复。 |
| 用户明确禁止、已拒绝，或操作命中硬性护栏 | 立即停止该动作。禁止换工具、换 CLI 引擎或通过签批绕过限制。有符合原目标的允许做法，就按前两条继续。没有可行做法，就说明受阻原因及已完成的部分。 |

这套原则适用于直接聊天、Solo 助理执行与多 Worker 动态委托，也适用于默认的 `full_auto`。用户的自然语言禁令由助理结合上下文严格遵守，可程序识别的高风险操作由 L3 护栏检查。

---

## 委托协议与完整生命周期

### 1. Goal 委托动作协议

助理在规划回合中输出唯一一个结构化 JSON 动作对象（内核支持剥离前置分析文字或代码块包裹）：

- **动态派发工单 (`dispatch`)**：
  ```json
  {
    "action": "dispatch",
    "tasks": [
      {
        "agent": "codex",
        "model": "gpt-5-codex",
        "effort": "high",
        "profile": "reviewer",
        "worktree": "inherit_goal",
        "repo": "my-repo",
        "branch": "feat/review-check",
        "title": "检查边界条件与回归测试",
        "prompt": "审查近期改动并运行完整测试，回报发现与验证输出。"
      }
    ]
  }
  ```
  其中 `agent`、`model`、`effort`、`profile`、`worktree`、`repo`、`branch` 均为可选字段；省略 `agent` 时沿用预设或 `execution.default_agent`。
- **请求决策 / 事前授权**：`{"action":"decision","question":"...","recommend":"...","alternatives":"..."}` 或 `{"action":"authorization","question":"...","recommend":"..."}`。
- **修改配置**：`{"action":"update_settings","changes":{"execution.max_concurrent_workers":4,"profiles.reviewer.agent":"codex"}}`。
- **交付与失败**：`{"action":"complete","result":"...","evidence":"..."}` / `{"action":"failed","result":"..."}`。
- **Solo 工作树选择**：当无 Worker 或以 Solo 模式运行时，可先返回 `{"action":"worktree","repo":"repository"}` 进入目标仓库隔离工作树。

### 2. 四种 `worktree` 策略与跨批次无损回并

| `worktree` 策略 | 适用场景与内核行为 |
| --- | --- |
| `inherit_goal` | 指定 `repo` 时的默认策略。同一委托内针对同一仓库的串行批次自动复用该委托的工作树与 `feat/<goal_id>` 分支，前序代码改动与未提交工件自然延续；同批多个并行工单同时操作同一仓库时，自动从同一份本机快照派生独立子工作树。 |
| `new_child` | 强制为该工单新建独立子工作树与特性分支，即使委托已存在主工作树也不共享工作区（兼容别名 `new`）。 |
| `existing_path` | 直接在已校验存在的目标目录内运行，不额外创建 Git 工作树。 |
| `none` | 未指定 `repo` 时的默认策略，在解析后的工作目录中直接执行。 |

所有 Git 工作树准备均在全局调度锁外执行并强制 `GIT_TERMINAL_PROMPT=0`（绝不因鉴权或外网 `fetch` 阻塞调度）。并行子工作树在下一批开始前自动回并：主工作树干净且位于原分叉点时直接快进；否则内核以无损补丁应用文件改动（超过 256 MiB 的未忽略工作区改动会提示先提交或忽略构建产物，二进制补丁通过临时文件传递）并保留子分支及提交。若发生冲突，双方副本均保留并标为 `needs_review`，助理须派发带 `"integrates": "<job_id>"` 的整合工单并核验后才可交付。每小时定期回收完成超过 7 天且干净未占用的工作树，特性分支与归档报告保留。

### 3. 三级 L2 治理与任务级非阻塞 Gate

Fulcrum 将 L2 待决项按 `scope` 精细分层，避免单个子任务的阻塞拖停整个并行批次：

| L2 Scope | 触发方式 | 暂停范围与恢复语义 |
| --- | --- | --- |
| `goal`（委托级） | 助理输出 `decision` / `authorization`，或敏感配置变更触发审批 | 暂停整个 Goal，向原对话推送去重卡片；负责人 `/approve` 或 `/reject` 后恢复规划或终止委托。 |
| `task`（任务级非阻塞 Gate） | 通过 `GoalEngine.create_task_gate()` 为单个子任务挂起待决门控 | **仅暂停该 `job`**（`status="waiting_gate"`）并停止其当前子进程释放并发槽位；**同一 Goal 内的其他并行 Worker 继续正常执行，互不阻塞**。负责人批准后，答复写入 `gate_resolution` 并自动重新排队该任务；拒绝则仅将该子任务标为 `failed`，交回助理判断是否改派或调整方案。 |
| `tool`（原生工具授权） | 支持 `supports_permission_prompt_stdio` 的 CLI（目前为 Claude Code `safe`/`managed` 模式）发起工具调用请求 | 将单次工具调用及参数发回原对话；等待期间该动态实例免疫空闲回收，答复仅对当前进程该次调用生效，取消或内核重启自动使卡片失效。 |

### 4. 完整执行闭环与重启恢复

1. **创建与受理**：在 Web 助理对话、IM 渠道（`/goal <目标> | <范围>` 或自然语言）或 CLI（`fulcrum goal create --brief ... --require-check ...`）提交目标。内核先落盘并分配稳定 ID 再调度，关闭浏览器不影响执行。Web 对话转委托时自动保留同一对话最近 24 条消息上下文（每条最多 2,000 字），`/new` 切断此前话题。
2. **动态调度与规划上限**：助理聊天与规划回合隔离执行（同时最多运行 `max(2, execution.max_concurrent_workers)` 个委托的规划回合，默认 3 个），默认连续规划 15 轮（`runtime.max_planning_turns`）后暂停并保留工件，核查恢复后授予新预算。
3. **报告归档与分级上下文**：每次工单完整输出以 `0600` 权限落盘至 `~/.fulcrum/reports/<job_id>/report.md`；助理上下文保留最近 4 个工单最多 4,000 字、较早工单 1,200 字首尾摘要并附 `report_path`，避免长链路任务撑爆模型上下文。
4. **验收命令（`required_checks`）与交付**：指定 `--require-check` / `required_checks` 时，每个验收命令最近一次由 CLI 报告的执行结果都必须成功。终态结果和交付消息在同一 SQLite 事务提交，外部渠道经 `delivery_outbox` 有序可靠投递。
5. **崩溃/重启恢复**：已落盘的排队聊天、排队委托与已答复的决定续办在重启后自动接续；重启瞬间正在执行的步骤标为 `interrupted`，保留工作树和既有结果，显式恢复时助理先核查现场副作用再继续。

---

## 数据、权限与多 CLI 安全边界

### 1. 持久化与隔离保障

- **SQLite WAL 单源存储**：`fulcrum.db`（`0600`）统一保存 `sessions`、`goals`、`messages`、`execution_checks`、`pending_chats`、`delivery_outbox`、`decisions`、`decision_continuations`、`audit_logs`、`stream_events`、`automations`、`automation_runs`、`items`、`topics`、`topic_subscribers` 与 `leaders`。
- **单机互斥与本机防护**：`kernel.lock`（`fcntl.flock`）保证单数据目录仅运行一个内核进程；Web 服务仅绑定回环地址，并对所有 `GET`/`POST`/`DELETE` 校验 `Host`、`Origin` 及代理头，防止 DNS Rebinding 与 CSRF。
- **实时委托感知**：助理在日常对话中自动注入当前委托、动态实例与待决事项摘要，随时询问进展即可获得基于最新数据库状态的回答。

### 2. 多 CLI 权限模式与 L3 护栏降级对照

用户的业务决策答复不会提升 CLI 沙箱等级。开启 `runtime.l3_guardrails`（默认开启）时，内核同时对执行记录与 stderr 中的已识别密钥脱敏，并禁止在 `main`/`master`/`head` 等受保护分支直接建工作树。

| 权限模式 | Claude Code (`claude`) | OpenAI Codex (`codex`) | Google Gemini CLI (`gemini`) | 自定义 `AgentCliAdapter` |
| --- | --- | --- | --- | --- |
| `read_only` | `--permission-mode plan`，额外禁用 `Bash,Edit,Write,NotebookEdit` | `--sandbox read-only` | `--sandbox --approval-mode plan` | 由适配器 `permission_flags("read_only")` 映射 |
| `safe` | `--permission-mode acceptEdits`，预放行常用核验命令（`git status` / `pytest` / `unittest` / `npm test`），挂载 L3 `PreToolUse` Hook，未放行工具走原对话授权卡 | `--sandbox workspace-write` 操作系统沙箱 | `--sandbox --approval-mode auto_edit` | 由适配器 `permission_flags("safe")` 映射 |
| `managed` | 沿用本机 CLI 原生工具权限，工具授权请求回传原对话，保留 L3 Hook | 非交互式 `codex exec`，沿用本机配置 | 非交互式运行，沿用本机配置 | 沿用 CLI 原生配置 |
| `full_auto`（默认） | `--dangerously-skip-permissions`（仍受 L3 `PreToolUse` Hook 保护） | `--dangerously-bypass-approvals-and-sandbox` | `--yolo` | 由适配器 `permission_flags("full_auto")` 映射 |

**L3 护栏能力分层：**
- **原生 Hook 引擎（`supports_pretool_hook=True`，当前为 Claude Code）**：在危险命令或受保护凭据/配置文件读取执行**之前**同步拦截，把拒绝原因反馈给模型，让其寻找允许的替代方案。
- **非 Hook 引擎（`supports_pretool_hook=False`，包括 Codex、Gemini CLI 及通用第三方 CLI）**：自动降级为内核流式事件监控（`check_tool_invocation`）；观察到命中高风险规则的 `tool_use` 事件时，立即写入 `l3_blocked` 事件并通过进程组强杀（`kill_process_group`）阻断后续操作。由于事件可能晚于操作启动到达，阻断后需由助理或负责人核查现场影响。

### 3. 提示词分层路由与工作目录进入执行进程的方式

自定义提示词（`system_prompt` 或 `system_prompt_file`，支持 `{seat_name}` 与 `{task_id}` 占位符）用于补充专业职责与输出格式；内核内置的身份、目录与操作协议始终保留，冲突时以内核规则为准。

动态 Worker 还支持基于 `fulcrum/core/role_prompts.py` 的 **「通用底座 + 正交角色策略 + Tier 分级（`T0`/`T1`/`T2`）+ 审查范围（`cr_scope=full|incremental`）+ 语言/领域微清单（`python`/`java`/`go`/`frontend`/`database`/`security`/`distributed`）」分层 Prompt 注入**（完整模板与调优流程见 [角色分层 Prompt 使用与扩展指南](ROLE_PROMPTS_GUIDE.zh-CN.md)；无显式传参时 100% 保持原底座零稀释；支持在 `config.json` 的 `prompts.{roles,domains,tiers}` 追加或覆盖角色模板与领域清单，`config_from_dict` 启动即校验合法性且角色文件受 `check_protected_file_path` 边界保护）：
- **只读调研/审计/架构师（`research`、`architect`、`audit` 或 `normal` + `exec_mode="read"`）**：自动收敛 `read_only` 且不创建 worktree。`architect` 按 `T0`（<=10 行裁剪）/ `T1`（<=1,500 字紧凑契约）/ `T2`（<=4,500 字 RFC + <=600 字顶部《核心结论与待确认假设卡》）收敛方案，并 fail-closed 解析 `READY_FOR_CODING` / `NEED_OWNER_DECISION`。
- **编码开发（`coding` 或 `normal` + `exec_mode="write"`）**：注入语言无关编码工程标准（反熵增最小变更、禁双轨特判与搭车改动、6 项高危工程自检、**Stop Rule 止损转 L2**、Review 意见三分流「有则改之、无则加勉」、免双跑全量构建、与机器检查解耦的语义 Self-Diff、真实测试闭环与结构化交付 + `Next-Step Handoff` 断点续接凭据），并按 `T0`（<=150 行禁 DDL）/ `T1`（<=400 行）/ `T2`（Plan-First + 故障注入单测）分级约束。
- **独立对抗式 Code Review（`review` / `cr`）**：自动锁定 `read_only`，支持 `cr_round` / `cr_scope`（`full` 全量五刀 vs `incremental` 轻量增量）/ `base_ref` / `prior_review_summary` / `verification_evidence`（自动适配无 Bash 只读沙箱）、外部上线前置门禁独立分节（不计入 Nit）、实锤验证器与三态裁决解析（`LGTM` / `LGTM_WITH_NITS` / `REQUEST_CHANGES`，交叉校验跨层级冲突与未计数 `[P0]`/`[P1]` 缺陷条目，冲突一律 fail-closed 降级 `UNKNOWN`）。
- **Dry-Run 预览、运行态热更新与调度层硬熔断**：`fulcrum prompts list|preview` 与 `GET /api/prompts`、`POST /api/prompts/preview` 支持零副作用预览最终装配结果；`POST /api/instances/<id>/inject` 支持对运行中实例热注入 `tier`/`domains`/`required_checks` 增量治理块；`external_readonly` 传入 `coding`/`exec_mode="write"` 或自定义写角色直接拒绝（`readonly_scope_cannot_write`）；`review`/`cr` 当 `cr_round > max_cr_rounds`（默认 `T0=2` / `T1=2` / `T2=3`）时直接拦截（`cr_round_limit_reached`）并自动通过 `DecisionCenter` 生成 `scope="task"` 的 5 段 L2 待拍板卡片。

| 执行场景 | 执行进程实际收到的上下文 | 结果去向 |
| --- | --- | --- |
| 助理规划委托 | 助理职责、可选补充提示词、委托 JSON 协议、可用 Agent CLI 列表与 `profiles`、并发预算、目标/授权范围/补充说明、分级压缩工单记录（附 `report_path`）及已答复决定 | 结构化动作交内核状态机。Claude 助理通过 `--add-dir` 读取归档报告目录。 |
| 动态 Worker 执行工单 | 通用底座 + 按需挂载的角色策略/分级规则/领域微清单 + 角色预设或单次覆盖提示词、实际执行目录（或工作树）、本工单要求、原始目标、授权范围、用户答复及任务 Gate 决议 | 流式事件写入 `stream_events` 并推送 SSE；CR 角色自动解析 `cr_verdict` 并附带止停指引回传助理；完整报告归档至 `report.md`。 |
| 用户直接与助理聊天 | 按 `(adapter, channel_id)` 隔离的会话上下文，自动附带实时委托与待决摘要 | 回复返回原渠道；变更提示词、模型、运行时或工作目录后自动开启新会话。 |

---

## 控制面能力盘点（CLI / IM / Web）

| 控制面 | 核心能力 |
| --- | --- |
| **CLI (`python3 -m fulcrum ...`)** | 环境与对话：`init`、`setup`、`doctor`、`serve`、`service install\|start\|stop\|restart\|status\|logs\|uninstall`、`chat`（交互式终端 REPL 与单次/管道 CLI 对话）、`status`、`board [--json]`、`team [--json]`、`done [--json]`、`gateway`、`todo`<br>Layer 2 Leader 控制：`leaders list [--all] [--json]`、`leaders stop <leader_key> [--json]`<br>Agent 探活：`agents list`、`agents probe [--agent <id>]`<br>Prompt 调试：`prompts list`、`prompts preview [--profile/--role/--tier/--cr-scope/--domain/--require-check/--full]`<br>动态实例观测与控制：`worker spawn`、`worker list`、`worker read`、`worker watch [--interval 1.5] [--once]`、`worker guide <id> "<指导>" [--mode auto\|live_inject\|interrupt_resume\|followup] [--interrupt]`、`worker stop`、`worker release`、`worker keep-open [--off]`<br>委托与工作树：`goal create\|list\|show\|note\|pause\|resume`、`dispatch`、`worktree`、`worktree-clean`、`decision log-l1\|ask-l2\|resolve-l2`<br>事件自动化与韧性：`automation list\|add\|run\|runs\|rm`、`gc`、`waves` |
| **IM 聊天命令（0-token 内核直出）** | `/board`、`/team`、`/done`、`/watch [instance_id]`、`/steer <instance_id> [--interrupt] <指导>`、`/status`、`/workers`、`/agents [probe]`、`/goal <brief> \| <scope>`、`/goals`、`/items [status]`、`/topics`、`/todo`、`/approve <id> [说明]`、`/reject <id> [原因]`、`/inject <instance_id> <指令>`、`/gateway [auto\|<id>]`、`/stop`、`/new`；外加 `#N 1` / `#N 拒绝 原因` 0-Token 秒批、Chief 一步直派（独立 JSON `{"action":"dispatch",...}`，带路径边界与 Git 自动隔离 Worktree 及 0-Token 原频道直达交付）、消息撤回急停（`handle_recall`）与自然语言修改配置（`external_readonly` 仅开放 `/agents` 与公开 `/topics`，禁读 `/board`/`/team`/`/done`/`/watch` 及主人私密命令） |
| **Web 本机驾驶舱（7 个视图 + REST/SSE）** | 7 个视图：**助理对话**（含底部实时进度条与一键观测跳转）、**执行记录**、**动态实例**（三层概览条、Leader 分片与 `Leader → Worker` 归属树 + Stop/观测控制、探活全部 CLI、含角色分层 Prompt 预览的手动动态派发）、**Worker 观测台**（独立分屏实时 SSE 流、5 态健康灯/疑似卡住感知、活跃 Goal Planner 透出、`init`/`thinking` 心跳、脱敏 `stderr` 尾部、智能现场直接热注入或打断改向续跑）、**决策与授权**、**自动化与黑板**、**设置**<br>核心 REST API：`GET /api/leaders`、`POST /api/leaders/<leader_key>/stop`（及 `POST /api/leaders/stop`）、`GET /api/workbench/{board,team,done}`、`POST /api/recall`、`GET /api/agents`、`GET /api/instances`、`GET /api/instances/<id>[?since=0&include_stderr=1]`（统一 SQLite `after_id` 单调游标）、`POST /api/instances/<id>/{stop,release,keep-open,inject,guide}`、`POST /api/dispatch`、`GET /api/prompts`、`POST /api/prompts/preview`、`GET\|POST /api/automations`、`POST /api/automations/<id>/run`、`GET /api/automations/<id>/runs`、`DELETE /api/automations/<id>`、`POST /api/webhooks/<id>`、`GET\|POST /api/items`、`POST /api/items/<id>`、`GET /api/topics` |

---

## 可重复验收

```sh
python3 -m unittest discover -s tests -p 'test_leader_pool.py' -v           # 验证多实例 LeaderPool、分片路由与公开滑窗
python3 -m unittest discover -s tests -p 'test_three_layer_workbench.py' -v # 验证三层协同、撤回急停、读写闸门与 required_checks 熔断
python3 -m unittest discover -s tests -p 'test_cli_chat.py' -v              # 验证 fulcrum chat 交互式 REPL、单次模式与 HTTP+SSE 附着
python3 -m unittest discover -s tests -p 'test_role_prompts.py' -v          # 验证按角色分层 Prompt、Tier 分级、领域微清单、增量 CR 与 CR 硬熔断
python3 -m unittest discover -s tests -p 'test_cli_adapters.py' -v          # 验证 AgentCliAdapter SPI 与注册表
python3 -m unittest discover -s tests -p 'test_worker_pool.py' -v           # 验证 WorkerPool 并发预算、回收与 keep_open
python3 -m unittest discover -s tests -p 'test_detached_runner.py' -v       # 验证 Detached Worker 重连与双阈值看门狗
python3 -m unittest discover -s tests -p 'test_waterline.py' -v             # 验证 ctx_tokens 三态水位与 0-Token 冷轮转
python3 -m unittest discover -s tests -p 'test_automations.py' -v           # 验证 Cron/Webhook/--precheck 与四态 Items
python3 -m unittest discover -s tests -p 'test_interactive_ux.py' -v        # 验证活进度卡、5段 L2 卡、#N 秒批与热注入
python3 -m unittest discover -s tests -p 'test_topic_coordinator.py' -v     # 验证 SessionScope 隔离与 TopicCoordinator
python3 -m unittest discover -s tests -p 'test_dynamic_dispatch.py' -v      # 验证动态派发、工作树策略与任务级 Gate
python3 -m unittest discover -s tests -p 'test_goal_workflow.py' -v         # 验证委托全链路、跨批次工作树延续与重启恢复
python3 -m unittest discover -s tests -p 'test_worker_observer.py' -v       # 验证 Worker 观测台、5态健康灯、直接指导、一步直派与安全边界
python3 -m unittest discover -s tests -v                                    # 运行全部 31 个单元与端到端测试模块
```
