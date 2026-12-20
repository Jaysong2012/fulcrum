# Fulcrum 仓库协作指南

## 协作方式

- 默认用中文讨论需求、解释改动和报告验证结果。命令、路径、代码标识符和报错保留原文，方便对照。
- 如果两种理解会产生不同的用户可见行为，先说明差异并确认。修复缺陷时，优先用现有测试或最短操作路径复现，再做能通过验证的最小改动。

## 产品定位

Fulcrum 的 Agent Kernel 让用户把目标委托给助理（配置中的 `fleet.chief`）。助理管理任务全程，在授权范围内自行分派、协调、决策和跟进。已有事实和用户标准足以决定时，助理直接办理。影响结果的取舍、核实后仍有的关键疑点、用户尚未接受的风险或保留的决定，交回用户拍板。遇到明确禁令就停止该动作，禁止换工具、换席位或用签批绕过。用户可以随时询问进度。

Web 仅监听本机回环地址，用于配置、直接聊天和查看执行记录。手机通过微信扫码或飞书机器人绑定接入，微信、飞书适配器只接收已绑定负责人的文字私聊。配置就绪后，Web 的默认入口是与个人助理的对话。用户用自然语言交代目标和补充要求，侧栏的“执行记录”供按需查看过程。席位可独立设置提示词和工作目录。委托内的工单结果保存在执行记录中，助理负责处理。状态和权限边界见 [助理内核设计与能力盘点](docs/ASSISTANT_KERNEL.zh-CN.md)。

## 从哪里改起

Fulcrum 用 Python 3.9+ 标准库编排本地 Claude Code 和 Codex CLI。Web 控制台和其他消息渠道共用同一个内核。

| 改动涉及 | 入口与约定 |
| --- | --- |
| CLI 与配置 | 子命令在 `fulcrum/cli.py`。配置的默认值、加载和保存逻辑在 `fulcrum/config.py`，仓库中的配置示例是 `config.example.json`。 |
| 调度与会话 | `fulcrum/core/orchestrator.py` 负责消息路由和任务分派，`fulcrum/core/runtime.py` 管理 CLI 子进程与会话。修改排队或恢复逻辑时，检查同一席位上不同渠道的对话及后台工单是否仍然隔离。 |
| 持久化与事件 | `fulcrum/core/store.py` 将状态写入 SQLite，`fulcrum/core/event_bus.py` 分发进程内事件。 |
| Web 控制台 | HTTP API 和 SSE 在 `fulcrum/adapters/web/server.py`。页面、脚本和样式在同目录的 `static/` 下，修改后可直接刷新页面查看，无需前端构建。 |
| 新消息渠道 | 实现 `fulcrum/adapters/base.py` 的 `ChannelAdapter`，示例见 `examples/custom_adapter_example.py`。渠道特有的消息格式在适配器中转换，内核使用 `fulcrum/core/types.py` 中的公共类型。 |

## 运行与验证

在仓库根目录执行以下命令即可使用源码。

```sh
python3 -m fulcrum --help                          # 查看 CLI 命令
python3 -m fulcrum doctor                          # 检查本机配置和运行环境
python3 -m fulcrum serve                           # 启动控制台，默认 http://127.0.0.1:7788
python3 -m unittest discover -s tests -p 'test_gateway.py'  # 只验证网关逻辑
python3 -m unittest discover -s tests              # 运行全套测试
```

涉及子进程、跨渠道排队或会话恢复时，参考 `tests/test_end_to_end_scenarios.py`。它用临时目录和模拟 CLI 脚本覆盖真实子进程交互，可以在没有模型密钥的环境中验证。

## 本地配置

配置路径按 `--config`、`FULCRUM_CONFIG`、已有的 `./config.json`、`~/.fulcrum/config.json` 的顺序选取。修改配置保存逻辑时，保留网关密钥的 `${ENV_VAR}` 占位符和配置文件的 `0600` 权限。真实密钥和运行数据库只保存在本机。
