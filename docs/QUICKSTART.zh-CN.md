# ⚡ Fulcrum 3 分钟上手指南（个人超级 Agent 工作台）

> **支持平台**：**macOS** / **Linux** / **Windows WSL2 (Ubuntu/Debian)**（暂不支持原生 Windows）。
> **前提条件**：Python 3.9+；本机已安装并登录至少一个编程 CLI（**Claude Code** / **OpenAI Codex** / **Gemini CLI**），或手头有一个兼容 Anthropic Messages / OpenAI Responses 的 API 网关。

---

## 1. 一键安装（3 条命令跑起来）

### 方式 A：`uv` / `pipx` 一键安装（推荐，无需手管虚拟环境）

```sh
# 使用 uv（推荐，速度最快；如需微信/飞书绑定，安装带 [all] 扩展）
uv tool install "fulcrum-os[all] @ git+https://github.com/Jaysong2012/fulcrum.git"

# 仅安装纯核心（无外部依赖，直接用 Web + fulcrum chat）：
uv tool install "git+https://github.com/Jaysong2012/fulcrum.git"

# 如果已安装 pipx，也可以用 pipx：
pipx install "fulcrum-os[all] @ git+https://github.com/Jaysong2012/fulcrum.git"
```

### 方式 B：从源码安装（方便随时 `git pull` 更新）

```sh
git clone https://github.com/Jaysong2012/fulcrum.git ~/workspace/fulcrum
cd ~/workspace/fulcrum
python3 -m pip install -e ".[all]"   # 仅用 Web 与终端对话可改为 pip install -e .
```

### 启动并设为开机后台常驻（关掉终端也不掉线）

```sh
# 1) 环境自检（自动复用本机已登录的 claude / codex / gemini）
fulcrum doctor

# 2) 安装并启动系统后台服务（macOS 写 LaunchAgent，Linux 写 systemd --user）
fulcrum service install

# 3) 打开本机 Web 驾驶舱（仅监听 127.0.0.1，安全不对外暴露）
open http://127.0.0.1:7788   # Linux 用 xdg-open 或浏览器打开
```

> 随时查看后台服务状态与日志：`fulcrum service status`、`fulcrum service logs -f`、`fulcrum service restart`、`fulcrum service uninstall`。
> 如果只想临时在前台跑一次：`fulcrum serve`。

---

## 2. 60 秒连上模型与手机

1. **复用本机 CLI 登录态（最省事）**
   - 只要你的终端里直接敲 `claude` 或 `codex` 能正常对话，Fulcrum 启动时会自动复用本机已有登录态，**不需要重新填 API Key**。
2. **或者配托管网关 / 故障切换池**
   - 打开 `http://127.0.0.1:7788` → **设置 → 模型连接**，填入 Base URL、API Key、模型名并点击 **保存并准备环境**。
   - 支持配置多个备用网关，主网关限流/429 时自动冷却并无缝切到备用网关；所有密钥仅以 `0600` 权限保存在本机 `~/.fulcrum/config.json`。
3. **手机绑定与飞书团队多人授权（可选，强烈推荐）**
   - 在 **设置 → 微信 / 飞书** 点一次绑定：飞书个人机器人首次绑定会弹出 **2 次二维码**（第 1 次注册机器人应用，第 2 次二次确认你的账号与团队 `tenant_key` 身份，属正常安全校验）；微信支持扫码配对；默认仅接收你本人私聊。
   - 飞书发消息后会立刻在你的消息上贴一个 `👀` 表情回执，表示内核已收到并正在思考/执行。
   - 如需在**新建的飞书团队里让团队所有成员都能私聊机器人**，在 **设置 → 高级设置** 中开启 `execution.multi_identity_enabled`，并将 `adapters.feishu.team_mode` 设为：
     - `tenant_readonly`：同飞书团队（同一 `tenant_key`）全员私聊自动路由到独立只读 Leader 分片（`ext:feishu:*`），可问答/查仓/看脱敏公共黑板，但严禁改码、改配置或批 L2；
     - `allowlist`：按 `owner_open_ids`（额外信任负责人，各享独立 `owner:topic:feishu-*` 分片）与 `readonly_open_ids`（只读成员）精确分级授权；
     - 也可勾选允许同团队飞书群 `@机器人` 触发（非 `@` 消息静默沉淀脱敏群公开滑窗）。

---

## 3. 最常用的 7 个日常场景

### 场景 1：终端随时对话 + 多话题并行（不互相阻塞）

```sh
# 进入交互式终端对话（自动连上后台运行的 fulcrum service，离线也能单机跑）
fulcrum chat

# 开一条独立话题分片（owner:topic:auth-refactor），与主对话并行不串上下文
fulcrum chat --topic auth-refactor

# 单次提问 / 接入 Shell 管道（脚本友好，支持 --json）
fulcrum chat -m "帮我总结今天 /done 的所有已完成事项"
(echo "快速帮我看看这段 diff 有没有边界 bug："; git diff) | fulcrum chat -
```

在 `fulcrum chat` REPL 里：输入 `/topic <名>` 热切话题、`/channel web:chief` 与浏览器同屏同步、按 `Ctrl+C` 仅中止当前轮次不退出。

### 场景 2：0-Token 随时看全局态势（不花一分钱模型费）

在 Web 对话框、`fulcrum chat` 或手机飞书/微信里直接发送：
- `/board` — 三层态势总览（活跃 Leader 分片、总并发/写配额占用、待拍板 `#N`、活跃 Topic 锁）
- `/team` — `Leader → Worker` 归属层级树
- `/done` — 今日自主闭环台账
- `/todo` — 查看所有待拍板的 L2 事项

### 场景 3：手机委派改代码 + 机器验收自动修复 + `#1 1` 秒批

- 直接告诉助理：「帮我修一下 `~/workspace/my-app` 的登录超时 bug，跑通 `pytest`，别动公开 API，改完汇报。」
- 助理会自动拉起隔离 Git Worktree 里的动态 Worker 改码，并在改完后运行 `required_checks` 验收命令；**失败自动带报错打回修复（最多 2 轮）**，超过上限自动熔断发一张 **5 段式 L2 决策卡** 给你。
- 手机或终端收到 `#1` 卡片后，直接回 **`#1 1`** 采纳推荐方案，或 **`#1 拒绝 换方案 B`**，0-Token 即时生效。
- 发现任务跑偏？在支持撤回的渠道撤回触发消息，或发 `/stop`，立即急停并级联收敛未决项。

### 场景 4：工程三权分立（Architect → Coding → Adversarial CR）

在 Web **动态实例 → 手动动态派发**（支持 **🔍 预览渲染 Prompt**）或 CLI 按角色精准派单：

```sh
# 1) 独立只读架构师先出设计合同（不占写配额、不建 worktree）
fulcrum worker spawn --role architect --tier t2 --domain database --title "设计订单幂等表" --prompt "..."

# 2) 编码 Worker 落地实现 + 绑定机器验收
fulcrum worker spawn --role coding --tier t2 --worktree new_child --repo my-app \
  --require-check "python3 -m unittest discover -s tests" --title "实现订单幂等" --prompt "..."

# 3) 独立只读对抗评审（首轮五刀全量，次轮自动增量复审，超轮次自动 L2 熔断）
fulcrum worker spawn --role review --tier t2 --cr-round 1 --domain security --repo my-app --title "CR 订单幂等" --prompt "..."
```

### 场景 5：0-Token 前置门控定时巡检（Cron / Interval / Webhook）

```sh
# 每 30 分钟先跑一次轻量 Shell precheck；没有新失败（返回非 0）就 0 Token 直接跳过，不唤醒大模型
fulcrum automation add \
  --name "CI 失败巡检" \
  --trigger interval:30m \
  --precheck "test -f /tmp/ci_failed.flag" \
  --prompt "分析 /tmp/ci_failed.flag 记录的最新失败日志并给出修复建议"
```

也可以在 Web 左侧 **自动化与黑板** 里可视化管理定时规则、四态事项与公共黑板。

### 场景 6：实时观测 Worker 进度并现场直接指导（Web / 终端 / 飞书）

- **Web 独立分屏「👁️ Worker 观测台」**：打开左侧 **Worker 观测台**（或在「助理对话」底部实时状态条 /「动态实例」卡片点击 **👁️ 实时观测**），左侧一眼看到全部活跃 Worker（及规划中的 Goal Planner）的 **5 态健康灯**（🟢 活跃推进 / 🟡 静默思考 / 🟠 等待授权 / 🔵 机器验收 / 🔴 疑似卡住）与每秒跳动的已跑/静默计时，右侧实时滚动展示 `CLI 就绪`、思考心跳、可展开的工具参数/输出与 `stderr` 尾部。
- **随时现场插话改向**：
  - **Claude 运行中**：在底部输入框直接输入指导按 `Cmd+Enter`（**⚡ 实时热注入**），0-Token 无中断切入原上下文，时间线同步亮出琥珀色「现场指导」卡片；
  - **Codex 运行中（或跑偏/疑似卡住时）**：点击 **🔄 打断并改向续跑**，优雅中止当前轮次并保留同一个隔离 Git Worktree 与会话上下文立刻按新指导继续；
  - **已完工 / 暂停的实例**：直接输入即可原会话追单续跑。
- **终端与飞书快捷观测**：
  ```sh
  fulcrum worker watch <instance_id>                     # 类似 tail -f 实时滚动观测
  fulcrum worker guide <instance_id> "优先补齐并发单测"   # 直接指导（Codex 运行中加 --interrupt）
  ```
  在飞书/微信里可随时发 `/watch`、`/watch <instance_id>` 与 `/steer <instance_id> [--interrupt] <指导>`（0-Token 直出，不刷屏）。

### 场景 7：Orca 风格一等「项目（Projects）」与多仓联合隔离开发

Fulcrum 保留自己的全局运行目录（`~/.fulcrum` 与 `workspace_root`），同时支持把散落在硬盘各处的多个代码仓库或文档目录注册为一等 **项目（Projects）**（持久化在 `~/.fulcrum/config.json`）：

- **一键选目录，零表单注册**：在 Web 左侧 **「📁 项目」** 栏点击 **`+`**，直接弹出 macOS Finder / Linux 文件夹选择器，选中目标目录即自动识别名称与 Git 分支完成注册；点击目录芯片上的 `[git:master · 读写]` 可一键切换 `读写 / 只读`。
- **全局可感知 + 每项目独立并发**：在「助理对话」里全局 `owner:main` 天然知道你有哪些项目（也可发 `/projects` 0-Token 速查）；点进左侧任意项目则展开专属 **`owner:project:<id>`** 对话与 Worker 看板，多个项目可同时推进、互不阻塞。
- **单 Worker 联合改多仓（每仓自动建独立 Worktree）**：在项目空间「🚀 向本项目派发」勾选关联项目，或用 CLI 一次挂接多仓，内核自动为**每个可写 Git 仓库**创建独立隔离 Worktree（绝不直接改动各仓库的 `master`/`main`），并对只读目录施加 L3 写拦截：
  ```sh
  fulcrum project add backend ~/code/order-service --desc "订单后端服务"
  fulcrum project add frontend ~/code/order-web --desc "订单前端"
  fulcrum chat --project backend                         # 进入 backend 专属并发对话
  fulcrum worker spawn --project backend --link-project frontend \
    --role coding --title "联调退款字段" --prompt "在后端新增字段并同步更新前端类型"
  ```

---

## 4. 常见问题排查（FAQ）

- **Q：macOS 后台服务启动后找不到 `claude` / `codex` / `node`？**
  - 先确认你在当前终端能 `which claude` / `which node`，然后重跑一次 `fulcrum service install`——它会自动把当前完整 `PATH`（含 nvm / Homebrew / `~/.local/bin`）和代理环境变量写入 LaunchAgent plist。
- **Q：端口 `7788` 被占用了怎么办？**
  - `fulcrum service install --port 7799`（或 `fulcrum serve --port 7799`），或在 `~/.fulcrum/config.json` 修改 `adapters.web.port`。
- **Q：如何查看后台报错日志？**
  - `fulcrum service logs --stderr -n 100` 或 `fulcrum service logs -f`。
- **Q：怎么彻底卸载、不留垃圾？**
  - 执行 `fulcrum service uninstall`，然后按需删除 `~/.fulcrum`（配置/数据库/日志）并用 `pipx uninstall fulcrum-os` 卸载包。
- **Q：Windows 用户能用吗？**
  - 请在 **Windows WSL2 (Ubuntu/Debian)** 中按本文 Linux 步骤安装，浏览器依然可以直接访问 `http://127.0.0.1:7788`。
