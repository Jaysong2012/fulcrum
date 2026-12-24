# Fulcrum 仓库协作指南

## 协作方式

- 默认用中文讨论需求、解释改动和报告验证结果。命令、路径、代码标识符和报错保留原文，方便对照。
- 如果两种理解会产生不同的用户可见行为，先说明差异并确认。修复缺陷时，优先用现有测试或最短操作路径复现，再做能通过验证的最小改动。

## 产品定位

Fulcrum 是单工作站 Agent Kernel，采用 **Coordinator（`fleet.chief`）+ 动态多 Agent CLI 实例池（`WorkerPool`）+ 可选角色预设（`profiles`）** 架构。用户把目标、资料与授权边界委托给个人助理，助理在 `execution.max_concurrent_workers` 并发预算内按需拉起并编排本机多类编程 CLI（内置 Claude Code、OpenAI Codex、Google Gemini CLI，并支持自定义 `AgentCliAdapter` 插件），自行分派、协调、核验和跟进。

已有事实和用户标准足以决定时，助理直接办理；影响结果的取舍、核实后仍有的关键疑点、用户尚未接受的风险或保留的决定，交回用户拍板（支持 `goal` 委托级、`task` 任务级非阻塞 Gate 与 `tool` 原生工具授权三种 L2 Scope）。遇到明确禁令或 L3 护栏就停止该动作，禁止换工具、换 CLI 引擎或用签批绕过。

Web 仅监听本机回环地址，提供 5 个视图（**助理对话**、**执行记录**、**动态实例**、**决策与授权**、**设置**）；手机通过微信扫码或飞书机器人绑定接入，仅接收已绑定负责人的文字私聊。完整状态机、协议与安全边界见 [助理内核设计与能力盘点](docs/ASSISTANT_KERNEL.zh-CN.md) 与 [架构设计](docs/ARCHITECTURE.md)。

## 从哪里改起

Fulcrum 仅依赖 Python 3.9+ 标准库即可编排本机异构 Agent CLI。Web 控制台、CLI、微信与飞书共享同一个内核与 SQLite WAL 状态库。

| 改动涉及 | 入口与约定 |
| --- | --- |
| CLI 与配置加载 | 子命令入口在 `fulcrum/cli.py`（`init` / `setup` / `doctor` / `serve` / `status` / `todo` / `agents` / `worker` / `goal` / `dispatch` / `worktree` / `worktree-clean` / `decision` / `gateway` / `automation`）。配置 schema（含 `execution.detached_workers` / `worker_idle_timeout_sec` / `worker_max_wall_sec` / `multi_identity_enabled` / `waterline`）、环境变量展开、旧版 `fleet.workers` 无损迁移与 `0600` 持久化在 `fulcrum/config.py`，示例配置在 `config.example.json`。 |
| 配置变更与热更新 | `fulcrum/core/config_service.py` 统一掌管 Quick Setup、Web 设置表单、网关 CRUD 与自然语言配置写入，严格遵循 `_setup_lock -> _dispatch_lock -> gateway._lock` 锁序并拦截 `external_readonly` 写配置。`fulcrum/core/config_changes.py` 负责字段路径校验、脱敏与敏感变更 L2 审批协议。 |
| CLI 适配器 SPI 与注册表 | `fulcrum/core/cli_adapters/`：`base.py` 定义 `AgentCliAdapter`、`AgentCapabilities`、`LaunchSpec`/`LaunchPlan`/`TurnOutcome`；`registry.py` 实现线程安全 `AgentCliRegistry` 与并发探活；`claude.py`、`codex.py`、`gemini.py` 为内置适配器实现。接入新 CLI 只需实现 SPI 并注册。 |
| 调度、动态实例池与 Detached Runner | `fulcrum/core/orchestrator.py` 负责按 `(source_adapter, channel_id[, session_scope])` 独立排队、并发预算排队、活进度卡原地编辑与 0-Token 热注入；`fulcrum/core/runtime.py` 实现 `WorkerPool` / `WorkerInstance` 生命周期、双阈值看门狗（`worker_idle_timeout_sec` / `worker_max_wall_sec` + 权限等待暂停）、`keep_open` 与空闲回收保护；`fulcrum/core/detached_runner.py` 实现与控制面解耦的独立子进程监督器（`<data_dir>/runs/<instance_id>/` 重启自动重连/结果补采）；`fulcrum/core/goals.py` 负责多批次 Goal 规划、四种 `worktree` 策略与任务级非阻塞 Gate（`create_task_gate`）。 |
| 上下文水位与自动化/事项 | `fulcrum/core/waterline.py` 实现真实 `ctx_tokens` 3 态水位（`hot_compact` / `hot_rollover` / `cold_zero_token_rollover`）与 0-Token 本地 `HANDOFF_MEMO` 持久化（按 `scope_key` 物理隔离）；`fulcrum/core/automations.py` 实现标准库 5 字段 Cron、Interval、`--precheck` 0-Token 门控与签名 Webhook；`fulcrum/core/items.py` 实现四态事项分流（`in_progress` / `waiting` / `needs_you` / `done` + CAS 乐观锁）。 |
| 聊天斜杠命令与快捷交互 | `fulcrum/core/commands.py` 实现 0-token 斜杠命令（`/status`、`/workers`、`/agents`、`/goal`、`/goals`、`/items`、`/topics`、`/todo`、`/approve`、`/reject`、`/inject`、`/gateway`、`/stop`、`/new`）与 `#N <选项/拒绝>` 0-Token L2 秒批（对 `external_readonly` 仅开放 `/agents` 与公开 `/topics`，禁读主人私密任务/决策/实例状态）。 |
| 治理、多身份与防打架协调 | `fulcrum/core/decision.py`（L1/L2 三级 Scope 治理、5 段自包含 L2 卡片与 `external_readonly` 禁批）、`fulcrum/core/guardrails.py`（L3 规则、Claude `PreToolUse` Hook、非 Hook CLI 流式拦截与 `external_readonly` 只读策略集）、`fulcrum/core/topic_coordinator.py`（`TopicCoordinator` 读在途订阅复用、独占写锁、僵尸锁自愈与脱敏公共黑板）、`fulcrum/core/tool_permissions.py`（stdio 工具权限卡）、`fulcrum/core/gateway.py`（有序 N-Gateway 容灾与伪 200 限流识别）、`fulcrum/core/worktree.py`（隔离工作树与快照回并）。 |
| 持久化与事件总线 | `fulcrum/core/store.py` 使用 SQLite WAL 持久化（含 `automations`、`automation_runs`、`items`、`topics`、`topic_subscribers` 等表），并在启动时通过 `_migrate_schema_locked` 幂等追加增量列（`sessions` 的 `instance_id`/`agent_id`/`model`/`effort`/`keep_open`/`profile_id`/`ctx_tokens`/`compact_count`/`session_scope` 与 `decisions` 的 `scope`/`dispatch_id`/`short_no`/`initiator`/`source_channel`/`origin_quote`/`impact_summary`）。`fulcrum/core/event_bus.py` 分发进程内实时事件。 |
| Web 控制台 | HTTP API 与 SSE 在 `fulcrum/adapters/web/server.py`（含 `/api/agents`、`/api/instances`、`/api/instances/<id>/{stop,release,keep-open}`、`/api/dispatch`、`/api/automations`、`/api/webhooks/<id>`、`/api/items`、`/api/topics`）。页面、脚本和样式在同目录 `static/` 下，修改后直接刷新浏览器生效，无需前端构建。 |
| 消息渠道与插件 | 实现 `fulcrum/adapters/base.py` 的 `ChannelAdapter`（内置 `wechat.py`、`feishu.py`，支持可选 `edit_message` / `react_message`，示例见 `examples/custom_adapter_example.py`）。内核使用 `fulcrum/core/types.py` 的公共类型（含 `DispatchSpec`）。 |

修改排队、并发回收或锁相关逻辑时，务必验证：
1. 不同渠道（Web / 微信 / 飞书）的对话队列相互隔离，且不与后台动态 Worker 互相阻塞；
2. 锁顺序不违背 `_setup_lock -> _dispatch_lock -> gateway._lock`，Git worktree 与子进程拉起/终止不持有内核调度锁；
3. `keep_open=True` 或存在未决工具授权的实例不会被 `reclaim_one_idle()` / `reap_idle()` 误回收。

## 运行与验证

在仓库根目录执行以下命令即可运行与验证：

```sh
python3 -m fulcrum --help                                              # 查看 CLI 命令
python3 -m fulcrum doctor                                              # 检查本机配置与运行环境
python3 -m fulcrum agents list                                         # 查看已注册 Agent CLI 适配器
python3 -m fulcrum serve                                               # 启动控制台，默认 http://127.0.0.1:7788
python3 -m unittest discover -s tests -p 'test_cli_adapters.py' -v     # 验证 CLI 适配器 SPI 与注册表
python3 -m unittest discover -s tests -p 'test_worker_pool.py' -v      # 验证 WorkerPool 预算、keep_open 与回收
python3 -m unittest discover -s tests -p 'test_dynamic_dispatch.py' -v # 验证动态派发、工作树策略与任务级 Gate
python3 -m unittest discover -s tests -p 'test_detached_runner.py' -v  # 验证 Detached Worker 重连与双阈值看门狗
python3 -m unittest discover -s tests -p 'test_waterline.py' -v        # 验证 ctx_tokens 三态水位与 0-Token 冷轮转
python3 -m unittest discover -s tests -p 'test_automations.py' -v      # 验证 Cron/Webhook/--precheck 与四态 Items
python3 -m unittest discover -s tests -p 'test_interactive_ux.py' -v   # 验证活进度卡、5段 L2 卡、#N 秒批与热注入
python3 -m unittest discover -s tests -p 'test_topic_coordinator.py' -v # 验证 SessionScope 隔离与 TopicCoordinator
python3 -m unittest discover -s tests -p 'test_review_regressions.py' -v # 验证并发锁、stdio 权限与回归用例
python3 -m unittest discover -s tests                                  # 运行全套测试（共 21 个测试模块）
```

涉及真实子进程、跨渠道排队、多 CLI / 第三方自定义 CLI 或会话恢复时，参考 `tests/test_end_to_end_scenarios.py` 与 `tests/test_dynamic_dispatch.py`；它们使用临时目录与模拟 CLI 脚本验证真实进程交互，无需模型密钥即可运行。

## 本地配置

配置路径按 `--config`、`FULCRUM_CONFIG`、已有的 `./config.json`、`~/.fulcrum/config.json` 的顺序选取。修改配置保存逻辑时，保留网关密钥的 `${ENV_VAR}` 占位符和配置文件的 `0600` 权限，并确保旧版 `fleet.workers` 配置继续兼容迁移。真实密钥和运行数据库只保存在本机。
