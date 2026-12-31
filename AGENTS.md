# Fulcrum 仓库协作指南

## 协作方式

- 默认用中文讨论需求、解释改动和报告验证结果。命令、路径、代码标识符和报错保留原文，方便对照。
- 如果两种理解会产生不同的用户可见行为，先说明差异并确认。修复缺陷时，优先用现有测试或最短操作路径复现，再做能通过验证的最小改动。

## 产品定位

Fulcrum 是单工作站三层分立超级 Agent 工作台内核：**Layer 1 通道与 0-Token 快速面**（Web / 微信 / 飞书 / 插件、`/board` `/team` `/done` `/projects`、`#N` 秒批与消息撤回急停）+ **Layer 2 多实例 `LeaderPool` + 同群公开滑窗**（`owner:main` 常驻 + 并行 `owner:topic:*` / `owner:project:*` / `owner:ch:*` + `ext:*` 只读分片）+ **Layer 3 读写分级动态 `WorkerPool` + 一等项目（`Projects`）多仓联合隔离 + 可选角色预设（`profiles`）+ `TopicCoordinator` + `required_checks` 2 轮自修与熔断 + L1/L2/L3 硬护栏**。用户在总并发（`execution.max_concurrent_workers`）与写配额（`execution.max_write_workers`）双闸门内委托目标，助理按需拉起本机多类编程 CLI（内置 Claude Code、OpenAI Codex、Google Gemini CLI，并支持自定义 `AgentCliAdapter` 插件），自行分派、协调、核验和跟进。

已有事实和用户标准足以决定时，助理直接办理；影响结果的取舍、核实后仍有的关键疑点、用户尚未接受的风险或保留的决定，交回用户拍板（支持 `goal` 委托级、`task` 任务级非阻塞 Gate 与 `tool` 原生工具授权三种 L2 Scope）。遇到明确禁令或 L3 护栏就停止该动作，禁止换工具、换 CLI 引擎或用签批绕过。

Web 仅监听本机回环地址，提供 7 个全局视图 + Orca 风格左侧 **「📁 项目」** 栏与专属 **项目工作空间**（**助理对话**〔含多 Leader 话题分片切换与 0-Token 快捷命令〕、**执行记录**、**动态实例**〔含三层概览条、Leader 分片与 `Leader → Worker` 归属树、角色分层 Prompt 派发与 Dry-Run 预览〕、**Worker 观测台**〔独立分屏实时观测流、5 态健康灯/疑似卡住感知、工具命令与 `stderr` 尾部、现场直接热注入或打断改向续跑〕、**决策与授权**、**自动化与黑板**〔Cron/Webhook 自动化、四态事项、Topic 锁与公共黑板〕、**设置**，以及一键弹出系统 Finder/文件选择器注册项目、一键切换 `[读写/只读]`、`owner:project:<id>` 独立对话与跨关联项目多仓隔离派发）；手机通过微信扫码或飞书机器人绑定接入，仅接收已绑定负责人的文字私聊。仅支持 **macOS / Linux / Windows WSL2**（原生 Windows 启动会友好引导至 WSL2）。完整状态机、协议与安全边界见 [3 分钟上手指南](docs/QUICKSTART.zh-CN.md)、[助理内核设计与能力盘点](docs/ASSISTANT_KERNEL.zh-CN.md) 与 [架构设计](docs/ARCHITECTURE.md)。

## 从哪里改起

Fulcrum 仅依赖 Python 3.9+ 标准库即可编排本机异构 Agent CLI。Web 控制台、CLI、微信与飞书共享同一个内核与 SQLite WAL 状态库。

| 改动涉及 | 入口与约定 |
| --- | --- |
| CLI 与配置加载 | 子命令入口在 `fulcrum/cli.py`（`init` / `setup` / `doctor` / `serve` / `service` / `chat`〔含 `--project`〕 / `project`〔`list`/`show`/`add`/`add-dir`/`rm-dir`/`rm`〕 / `status` / `board` / `team` / `done` / `leaders` / `prompts` / `gc` / `waves` / `todo` / `agents` / `worker`〔含 `watch` / `guide` / `--project` / `--link-project`〕 / `goal` / `dispatch` / `worktree` / `worktree-clean` / `decision` / `gateway` / `automation`）；后台常驻服务管理（macOS `launchd` / Linux `systemd --user`）在 `fulcrum/service_manager.py`；交互式终端对话 REPL 与单次提问客户端/适配器在 `fulcrum/adapters/cli_chat.py`（自动附着运行中的 `serve` HTTP+SSE 或离线启动嵌入式单机内核，支持 `/project` 与 `/topic` 分片切换）。配置 schema（含 `projects` 一等项目注册表、`prompts.{roles,domains,tiers}`、`execution.chief_effort` / `model_routing` / `auto_check_presets` / `check_fail_auto_l2` / `triad_advisory` / `projection_dir` / `gc_*` / `max_write_workers` / `max_active_leaders` / `leader_idle_sec` / `leader_per_channel` / `detached_workers` / `worker_idle_timeout_sec` / `worker_max_wall_sec` / `multi_identity_enabled` / `waterline`）、环境变量展开、旧版 `fleet.workers` 无损迁移与 `0600` 持久化在 `fulcrum/config.py`，示例配置在 `config.example.json`。 |
| 一等项目与多工作区注册表 | `fulcrum/core/projects.py` 定义 `ProjectConfig` / `ProjectWorkspaceConfig`（持久化在 `~/.fulcrum/config.json` 的 `projects` 字段），负责路径安全边界校验（拦截系统目录/受保护路径/主目录祖先目录）、Git 仓库与分支探测、`resolve_project_execution_plan`（解析主项目 + `linked_projects` 的多仓读写隔离计划）、Chief 全局目录注入（SHA-1 去重）、`owner:project:<id>` 专属 Leader 宪章、单次 OS 原生目录选择器（`pick_native_directory`，单飞锁 + `osascript`/`zenity`/`kdialog`）与 Web 目录浏览兜底（`browse_local_directories`）。单 Worker 联合编辑多个关联 Git 仓库时，内核自动为每个可写 Git 仓库建立独立隔离 Worktree（按 `subdir` 消除同名仓库冲突，中途中止自动回滚清理），Claude 通过 `--add-dir` + L3 `readonly_dirs` 写拦截挂载多仓，Codex 仅在首次 `exec` 对 `writable_extra_dirs` 传 `--add-dir`（绝不向 `read_only` 目录或 `resume` 传 `--add-dir`）。 |
| 配置变更与热更新 | `fulcrum/core/config_service.py` 统一掌管 Quick Setup、Web 设置表单、项目 CRUD（一键路径注册 / 读写切换 / 多目录绑定）、网关 CRUD 与自然语言配置写入，严格遵循 `_setup_lock -> _dispatch_lock -> gateway._lock` 锁序（Git 探活严格移出锁外）并拦截 `external_readonly` 写配置。`fulcrum/core/config_changes.py` 负责字段路径校验、脱敏与敏感变更 L2 审批协议。 |
| Layer 2 多实例 LeaderPool 与路由 | `fulcrum/core/leader_pool.py` 实现多实例 `LeaderPool`（`max_active_leaders` 信号量、`leader_idle_sec` 温回收 + SQLite `--resume`、`<data_dir>/leaders/<slug>/handoff/HANDOFF_MEMO.md` 物理隔离）；`fulcrum/core/leader_routing.py` 实现分片路由（`owner:main` / `owner:project:*` / `owner:topic:*` / `owner:ch:*` / `ext:*`）与同群公开脱敏滑窗 `GroupContextWindow`。 |
| CLI 适配器 SPI 与注册表 | `fulcrum/core/cli_adapters/`：`base.py` 定义 `AgentCliAdapter`、`AgentCapabilities`、`LaunchSpec`/`LaunchPlan`/`TurnOutcome`；`registry.py` 实现线程安全 `AgentCliRegistry` 与并发探活；`claude.py`、`codex.py`、`gemini.py` 为内置适配器实现。接入新 CLI 只需实现 SPI 并注册。 |
| 调度、读写分级实例池与验收熔断 | `fulcrum/core/orchestrator.py` 负责按 `(source_adapter, channel_id, leader_key)` 独立排队、读写双闸门排队、Chief 一步直派（`{"action":"dispatch"}`，带路径安全边界与 Git 自动隔离 Worktree 及 0-Token 原频道交付）、Worker 统一现场指导（`guide_worker`，区分实时热注入 / 打断改向续跑 / 追单续跑）、Worker 精确回传 `caller_leader_key`、消息撤回急停 `handle_recall`、活进度卡原地编辑与 0-Token 热注入；`fulcrum/core/observer.py` 实现 5 态健康灯与疑似卡住诊断（`compute_worker_health`）、脱敏 `stderr` 尾部读取（`read_safe_stderr_tail`）与 `/watch` 0-Token 格式化；`fulcrum/core/role_prompts.py` 实现按角色分层 Worker Prompt（`architect`/`coding`/`review`/`research`/`audit`/自定义）、`T0/T1/T2` 分级治理、领域微清单、增量 CR 与超限 L2 熔断（指南见 `docs/ROLE_PROMPTS_GUIDE.zh-CN.md`）；`fulcrum/core/runtime.py` 实现 `WorkerPool` / `WorkerInstance` 生命周期、跨运行时统一遥测（`get_live_telemetry` / `send_live` / `init` & `thinking_tokens` 心跳）、`resolve_exec_mode`、双阈值看门狗（`worker_idle_timeout_sec` / `worker_max_wall_sec` + 权限等待暂停）、`keep_open` 与空闲回收保护；`fulcrum/core/verification.py` 实现 `required_checks` 洁净环境验收（带 L3 危险命令前置拦截）、2 轮自动修复（`MAX_CHECK_REPAIR_ROUNDS=2`）与熔断转任务级 L2 Gate；`fulcrum/core/detached_runner.py` 实现与控制面解耦的独立子进程监督器（`<data_dir>/runs/<instance_id>/` 重启自动重连/结果补采）；`fulcrum/core/goals.py` 负责多批次 Goal 规划、四种 `worktree` 策略与任务级非阻塞 Gate（`create_task_gate`）。 |
| 上下文水位与自动化/事项 | `fulcrum/core/waterline.py` 实现真实 `ctx_tokens` 3 态水位（`hot_compact` / `hot_rollover` / `cold_zero_token_rollover`）、双层交接（SQLite 实时机器态 + 优先级折叠 `HANDOFF_MEMO`）与 0-Token 本地 `HANDOFF_MEMO` 持久化（按 `scope_key` 物理隔离）；`fulcrum/core/session_guard.py` 实现 `.jsonl` 0-进展字节快照原子回滚与 `compact_boundary` 精确水位；`fulcrum/core/sleep_gate.py` 实现 macOS DarkWake 双时钟休眠检测与唤醒后网络稳态门禁；`fulcrum/core/artifact_gc.py` 实现 5 重安全门禁 Worktree GC、分级产物 GC、原子日志轮转与测试态生产目录硬熔断（I-12）；`fulcrum/core/projection.py` 实现单向只读 Markdown 工作区投影（如 Obsidian Vault）与 L3 脱敏全池活跃度采样；`fulcrum/core/automations.py` 实现标准库 5 字段 Cron、Interval、`--precheck` 0-Token 门控与签名 Webhook；`fulcrum/core/items.py` 实现四态事项分流（`in_progress` / `waiting` / `needs_you` / `done` + CAS 乐观锁）。 |
| 聊天斜杠命令与快捷交互 | `fulcrum/core/commands.py` 实现 0-token 斜杠命令（`/board`、`/team`、`/done`、`/projects`、`/watch`、`/steer`、`/status`、`/workers`、`/agents`、`/goal`、`/goals`、`/items`、`/topics`、`/todo`、`/approve`、`/reject`、`/inject`、`/gateway`、`/stop`、`/new`）与 `#N <选项/拒绝>` 0-Token L2 秒批（对 `external_readonly` 仅开放 `/agents` 与公开 `/topics`，禁读 `/board`/`/team`/`/done`/`/projects`/`/watch` 及主人私密任务/决策/实例状态，严禁 `/steer`/`/inject`）。 |
| 治理、多身份与防打架协调 | `fulcrum/core/decision.py`（L1/L2 三级 Scope 治理、5 段自包含 L2 卡片与 `external_readonly` 禁批）、`fulcrum/core/guardrails.py`（L3 规则、Claude `PreToolUse` Hook、非 Hook CLI 流式拦截、`readonly_dirs` 只读工作区写阻断与 `external_readonly` 只读策略集）、`fulcrum/core/topic_coordinator.py`（`TopicCoordinator` 读在途订阅复用、独占写锁、僵尸锁自愈与脱敏公共黑板）、`fulcrum/core/tool_permissions.py`（stdio 工具权限卡）、`fulcrum/core/gateway.py`（有序 N-Gateway 容灾与伪 200 限流识别）、`fulcrum/core/worktree.py`（隔离工作树、项目仓库解析、`subdir` 消歧与快照回并）。 |
| 持久化与事件总线 | `fulcrum/core/store.py` 使用 SQLite WAL 持久化（含 `leaders`、`automations`、`automation_runs`、`items`、`topics`、`topic_subscribers` 等 16 张表），并在启动时通过 `_migrate_schema_locked` 幂等追加增量列（`sessions` 的 `instance_id`/`agent_id`/`model`/`effort`/`keep_open`/`profile_id`/`ctx_tokens`/`compact_count`/`session_scope`/`leader_key`/`caller_leader_key`/`exec_mode`/`trigger_message_id`/`workspace`/`required_checks_json`/`project_id`/`linked_projects_json` 及索引 `idx_sessions_project_id`，`decisions` 的 `scope`/`dispatch_id`/`short_no`/`initiator`/`source_channel`/`origin_quote`/`impact_summary`）；`stream_events` 支持单调自增主键 `after_id` 游标增量拉取。`fulcrum/core/event_bus.py` 分发进程内实时事件（`stream.event` 携带 DB `id` 与 `instance_id`）。 |
| Web 控制台 | HTTP API 与 SSE 在 `fulcrum/adapters/web/server.py`（含 `/api/projects`、`POST /api/projects/<id>`、`/api/projects/<id>/workspaces`、`/api/projects/<id>/toggle-workspace`、`GET /api/fs/browse`、`POST /api/fs/pick-directory`、`/api/leaders`、`/api/leaders/<leader_key>/stop`、`/api/leaders/stop`、`/api/workbench/{board,team,done}`、`/api/recall`、`/api/agents`、`/api/instances`〔支持 `?project=<id>`〕、`/api/instances/<id>/{stop,release,keep-open,inject,guide}`、`/api/dispatch`〔支持 `project_id`/`linked_projects`/`exec_mode`/`required_checks`/`topic_key`/`caller_leader_key` 及 `external_readonly` 防伪造鉴权〕、`/api/automations`、`/api/webhooks/<id>`、`/api/items`、`/api/topics`）。页面、脚本和样式在同目录 `static/` 下，修改后直接刷新浏览器生效，无需前端构建。 |
| 消息渠道与插件 | 实现 `fulcrum/adapters/base.py` 的 `ChannelAdapter`（内置 `wechat.py`、`feishu.py`，支持可选 `edit_message` / `react_message`；`feishu.py` 支持单人模式 `owner_only` 及同租户团队多人私聊/群 `@` 触发 `tenant_readonly` / `allowlist` 分级 Leader 授权与消息撤回急停，示例见 `examples/custom_adapter_example.py`）。内核使用 `fulcrum/core/types.py` 的公共类型（含 `DispatchSpec`）。 |

修改排队、并发回收或锁相关逻辑时，务必验证：
1. 不同渠道（Web / 微信 / 飞书）与不同 Leader 分片的对话队列相互隔离，且不与后台动态 Worker 互相阻塞；
2. 锁顺序不违背 `_setup_lock -> _dispatch_lock -> gateway._lock`，`LeaderPool` 持久化、Git worktree 与子进程拉起/终止不持有内核调度锁；
3. `keep_open=True` 或存在未决工具授权的实例不会被 `reclaim_one_idle()` / `reap_idle()` 误回收。

## 运行与验证

在仓库根目录执行以下命令即可运行与验证：

```sh
python3 -m fulcrum --help                                                   # 查看 CLI 命令
python3 -m fulcrum doctor                                                   # 检查本机配置与运行环境
python3 -m fulcrum agents list                                              # 查看已注册 Agent CLI 适配器
python3 -m fulcrum board                                                    # 查看三层工作台实时态势板
python3 -m fulcrum serve                                                    # 启动控制台，默认 http://127.0.0.1:7788
python3 -m unittest discover -s tests -p 'test_leader_pool.py' -v           # 验证多实例 LeaderPool 与公开滑窗
python3 -m unittest discover -s tests -p 'test_three_layer_workbench.py' -v # 验证三层协同、撤回急停、读写闸门与验收熔断
python3 -m unittest discover -s tests -p 'test_cli_adapters.py' -v          # 验证 CLI 适配器 SPI 与注册表
python3 -m unittest discover -s tests -p 'test_worker_pool.py' -v           # 验证 WorkerPool 预算、keep_open 与回收
python3 -m unittest discover -s tests -p 'test_dynamic_dispatch.py' -v      # 验证动态派发、工作树策略与任务级 Gate
python3 -m unittest discover -s tests -p 'test_detached_runner.py' -v       # 验证 Detached Worker 重连与双阈值看门狗
python3 -m unittest discover -s tests -p 'test_waterline.py' -v             # 验证 ctx_tokens 三态水位与 0-Token 冷轮转
python3 -m unittest discover -s tests -p 'test_automations.py' -v           # 验证 Cron/Webhook/--precheck 与四态 Items
python3 -m unittest discover -s tests -p 'test_interactive_ux.py' -v        # 验证活进度卡、5段 L2 卡、#N 秒批与热注入
python3 -m unittest discover -s tests -p 'test_topic_coordinator.py' -v     # 验证 SessionScope 隔离与 TopicCoordinator
python3 -m unittest discover -s tests -p 'test_cli_chat.py' -v              # 验证 fulcrum chat REPL 与单次模式
python3 -m unittest discover -s tests -p 'test_role_prompts.py' -v          # 验证按角色分层 Prompt、Tier 分级、领域微清单与 CR 硬熔断
python3 -m unittest discover -s tests -p 'test_service_manager.py' -v      # 验证 launchd/systemd 后台常驻服务与打包规范
python3 -m unittest discover -s tests -p 'test_v06_resilience.py' -v       # 验证 v0.6 韧性护城河（session_guard/sleep_gate/GC/模型路由/双层交接/波次/只读投影）
python3 -m unittest discover -s tests -p 'test_worker_observer.py' -v       # 验证 Worker 观测台、5态健康灯、直接指导、一步直派与安全边界
python3 -m unittest discover -s tests -p 'test_projects.py' -v              # 验证一等项目、多仓独立 Worktree、一键选目录、owner:project 分片与只读防写护栏
python3 -m unittest discover -s tests -p 'test_review_regressions.py' -v    # 验证并发锁、stdio 权限与回归用例
python3 -m unittest discover -s tests                                       # 运行全套测试（共 32 个测试模块）
```

涉及真实子进程、跨渠道排队、多 CLI / 第三方自定义 CLI 或会话恢复时，参考 `tests/test_end_to_end_scenarios.py` 与 `tests/test_dynamic_dispatch.py`；它们使用临时目录与模拟 CLI 脚本验证真实进程交互，无需模型密钥即可运行。

## 本地配置

配置路径按 `--config`、`FULCRUM_CONFIG`、已有的 `./config.json`、`~/.fulcrum/config.json` 的顺序选取。修改配置保存逻辑时，保留网关密钥的 `${ENV_VAR}` 占位符和配置文件的 `0600` 权限，并确保旧版 `fleet.workers` 配置继续兼容迁移。真实密钥和运行数据库只保存在本机。
