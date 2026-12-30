# 我用纯 Python 标准库，把本机 Claude Code 和 Codex 编排成了一套 24 小时待命的「超级 Agent 工作台」

> 项目地址：**https://github.com/Jaysong2012/fulcrum**（MIT 开源，当前版本 `v0.7.3`）
> 支持平台：**macOS / Linux / Windows WSL2** · 核心零第三方依赖（Python 3.9+ 标准库）

---

## 一、为什么我要造 Fulcrum？

如果你已经深度用过 **Claude Code** 或 **OpenAI Codex CLI**，大概一定经历过这几个让人抓狂的瞬间：

1. **单会话越聊越傻**：开一个终端既做方案调研、又改代码、又顺手让同一个会话自审，聊到 50 轮上下文发胀，模型开始失忆、产生确认偏见，自己写出来的 bug 自己死活审不出来；
2. **一并行就打架**：开 3 个终端同时改同一个仓库，分支撞车、工作区脏成一团、不知道哪个终端卡死了；
3. **人必须守在屏幕前**：刚跑起一个复杂重构想出门吃个饭，中间弹一个权限或方案确认，回来发现 Agent 干等了一小时；或者合上 MacBook 盖子再打开，后台进程全断、网络报错把网关打进冷却；
4. **各种“套壳 Agent 平台”太重了**：动辄 Docker + Redis + Postgres + 前端构建链，还要把自己的 API Key 交出去重配一遍——**明明我电脑上 `claude` 和 `codex` 都已经登好、直接能用了！**

所以我做了 **Fulcrum**（支点）——不造新模型壳子、不收你的 API Key，**只用 Python 标准库 + 单文件 SQLite WAL，把你电脑上已有的 Claude Code 和 Codex 编排成一支 7×24 小时在线、有章法、能抗打的研发团队**。

---

## 二、核心设计：三层分立的超级 Agent 工作台

Fulcrum 没有把所有逻辑塞进一个大 Prompt，而是把工作台拆成三个职责清晰、互相解耦的层面：

```text
Layer 1 · 全渠道入口 & 0-Token 快速面
  Web 6 视图驾驶舱 · 终端 fulcrum chat · 飞书（支持团队多人分级授权）· 微信
  └─ /board /team /done /waves · #1 1 秒批决策 · 撤回消息急停 · 秒级表情回执
                                    │
                                    ▼
Layer 2 · 多实例 LeaderPool 编排面
  owner:main（常驻主控）· owner:topic:*（多话题并行）· ext:feishu:*（团队只读分片）
  └─ 并发上限信号量 · 闲置温回收 + SQLite --resume · 分片物理隔离 HANDOFF_MEMO
                                    │
                                    ▼
Layer 3 · 读写分级动态 WorkerPool & 机器验收面
  Claude Code + Codex 异构混跑（可扩展自定义 CLI）
  └─ 总并发 + 写配额双闸门 · Detached 独立托管 · Git Worktree 隔离 · TopicCoordinator 防打架
  └─ Architect → Coding → Adversarial CR 三权分立 · required_checks 40位 SHA 证据链 + 2 轮自修熔断
```

![Fulcrum 三层态势驾驶舱](assets/cockpit-instances.png)

这张驾驶舱图把三层架构直接摊在了眼前：
- 顶部一眼看清 **Layer 2 多 Leader 占用**、**Layer 3 总并发 / 写配额**、以及 **待拍板 L2 `#N`**；
- 中间是 **`Leader → Worker` 实时归属树**：常驻主控 `owner:main`、你新开的并行话题分片 `owner:topic:auth-v2`（正带着一个写 Worker 在跑 `required_checks`），以及飞书团队同事的外部只读分片 `ext:feishu:*`（紫色标，正跑在只读沙箱里）互不干扰、物理隔离。

---

## 三、市面上很少见、但用过就回不去的 5 个硬核特性

### 1. 工程三权分立 + 跨模型对抗 CR + 40 位 SHA 机器证据链

让写代码的同一个模型自己 Review，本质上是确认偏见。Fulcrum 在内核层原生内置了 **Role-Based 分层 Prompt 路由** 与 **T0 / T1 / T2 分级治理**：

- **`architect`（强制只读）**：带 0 号前置实证门禁，先查源码核实事实、允许直接证伪错误前提，输出唯一推荐设计与 `READY_FOR_CODING` / `NEED_OWNER_DECISION` 机器契约；
- **`coding`（隔离 Git Worktree · 写模式）**：自带反熵增契约、7 项高危自检、Stop Rule（发现设计契约与真实源码矛盾必须停下反向质疑，绝不硬凑 hack）；
- **`review`（强制只读 · 推荐配 Codex 交叉审查）**：首轮全量五刀正交审查，第 2 轮自动切换 `--cr-scope incremental` 增量复审，输出三态裁决 `LGTM / LGTM_WITH_NITS / REQUEST_CHANGES`，超过分层轮次上限（T0/T1=2 轮，T2=3 轮）自动熔断转交人工，绝不陷入死循环。

更关键的是 **机器验收门禁（`required_checks`）**：写任务交付前，内核在剥离敏感凭据的洁净环境中自动跑验收命令与轻量卫生检查（`@python-syntax-hygiene` / `@java-diff-hygiene`），失败时精准抽取 Traceback/报错摘要打回同会话自修（最多 2 轮）；通过后锁定 **40 位 `HEAD` Commit SHA + `worktree_clean`** 证据链，自动注入给下游只读 CR。

![异构动态 Worker 与三权分立裁决流](assets/cockpit-workers.png)

（看图里：Claude Opus 4.6 当 `architect` 输出 `READY_FOR_CODING`，Claude Sonnet 4.5 当 `coding` 跑 `required_checks`，Codex `gpt-5-codex` 当 `review` 给出 `LGTM_WITH_NITS` 并带 `HEAD=a024c68 clean=true`——各司其职。）

---

### 2. 把 80% 的运维查询和审批降到「0 Token」

不是所有交互都要花十几秒等大模型吐字。Fulcrum 在 Layer 1 专门切出了一条 **0-Token 快速面**：

- **10 毫秒查全局态势**：在 Web、终端 `fulcrum chat` 或手机飞书/微信里直接发 `/board`（三层总览）、`/team`（归属树）、`/done`（今日战果台账）、`/waves`（多仓波次）、`/todo`（待决队列），直接直读 SQLite 秒出，**0 Token 消耗**；
- **手机端 `#1 1` 秒批 L2 决策**：Fulcrum 遵循 **L1 / L2 / L3 三层治理原则**——低风险事项 L1 静默闭环；高危命令/受保护路径 L3 硬护栏直接拦截（Claude 走同步 `PreToolUse` Hook，Codex 走流式监控 + 进程组强杀）；只有真正影响结果的关键取舍，才会弹出 **5 段式自包含 L2 决策卡**（含前因、影响与默认推荐）。你在手机上直接回 **`#1 1`** 即可 0-Token 秒批放行，助理自动续跑；
- **撤回消息一键急停**：发现发错了需求或任务跑偏？在飞书里撤回那条消息，内核 0-Token 触发 `handle_recall`，立刻终止在途任务并级联收敛未决项。

![Web 助理对话与 0-Token 面板](assets/cockpit-chat.png)

![L2 例外驱动决策收件箱](assets/cockpit-decisions.png)

---

### 3. 飞书绑定 + 同团队多人私聊分级授权

个人用着爽，团队怎么蹭？在 Fulcrum `v0.7` 里，你可以在飞书新建一个团队并绑定机器人：
- **默认 `owner_only`**：仅你本人私聊可用，外人完全拒收；
- **一键开启 `tenant_readonly`**：同飞书团队（严格校验 `tenant_key` 一致，跨租户 100% 拦截）的所有同事都能直接私聊机器人，系统自动把每个人路由到物理隔离的 `ext:feishu:*` 只读 Leader 分片——同事可以问架构、查仓库、看脱敏公共黑板，但**绝对改不了你电脑上的代码、改不了配置、批不了 L2、也看不到你私密的 `/board` 与 `/done`**；
- **精细 `allowlist` + 群 `@机器人`**：可额外授权信任负责人（各自拥有独立 `owner:topic:feishu-*` 分片不串台），也支持在同团队群里 `@机器人` 触发并自动维护脱敏群公开上下文滑窗。

---

### 4. 为主力机 7×24 长跑焊死的工程韧性

个人电脑不是理想机房——会合盖休眠、会重启进程、会遇网关 429、跑久了会爆盘。我们在内核层把这些坑全填平了：

- **Detached 独立进程托管**：动态 Worker 由独立监督器托管，Fulcrum 主进程重启甚至升级后，自动重连仍在跑的 Worker 或补采离线期间已完工的结果；
- **macOS DarkWake 休眠门禁**：双时钟（`time.time` vs `CLOCK_UPTIME_RAW`）+ `ioreg` 探测笔记本合盖唤醒，等待网络稳态后再放行请求，防止开盖瞬间瞬时断网误把健康网关打进冷却；
- **`.jsonl` 0-进展原子回滚 & `compact_boundary` 精确水位**：故障轮次写进会话文件的垃圾行在退出后持 `LOCK_EX` 原子截断；真实 `ctx_tokens` 三态水位支持热缓存窗内趁热 `/compact` 或双层交接，缓存已冷时直接走 **0-Token 本地冷换班**，绝不为换班多花一分模型费；
- **自动自洁与防误伤**：5 重门禁 Worktree GC（绝不删活跃/未提交/未合入分支）+ 分级产物 GC + 测试态生产目录硬熔断；
- **自动化、四态事项与单向只读投影**：纯标准库内置 Cron / Interval / 签名 Webhook（支持 0-Token Shell `--precheck` 前置门控），并支持把 `HANDOFF_MEMO.md` 和今日战报单向脱敏投影到你的 Obsidian Vault。

![自动化、四态事项看板与 Topic 防打架锁](assets/cockpit-ops.png)

---

### 5. 零配置复用本机 CLI + 多端无缝切换

- **不用交 API Key**：只要你电脑上 `claude` 或 `codex` 原本就能正常用，Fulcrum 首次启动会自动并发探活并直接复用本机已有登录态（当然，也支持随时配置多网关高可用故障切换池，自动识别伪 HTTP 200 限流与单模型 404 隔离）；
- **Web / CLI / 手机共享同一真源**：浏览器开 `http://127.0.0.1:7788` 看全局；在任意终端敲 **`fulcrum chat`** 即可交互式对话或接入 Shell 管道（`fulcrum chat --topic auth-v2` 秒切话题分片）；出门在外切飞书/微信无缝接力。

---

## 四、3 分钟装在自己电脑上试试

> 支持 **macOS / Linux / Windows WSL2**（纯 Python 3.9+ 标准库核心）

```sh
# 1. 一键安装（推荐 uv；如用微信/飞书带上 [all]，纯 Web+CLI 可去掉 [all]）
uv tool install "fulcrum-os[all] @ git+https://github.com/Jaysong2012/fulcrum.git@v0.7.3"
# （没装 uv 也可用 pipx install 或直接 pip install GitHub Release 里的 .whl）

# 2. 安装并启动开机自启后台常驻服务（macOS launchd / Linux systemd --user）
fulcrum service install

# 3. 浏览器打开本机驾驶舱，或随时终端开聊
open http://127.0.0.1:7788
fulcrum chat
```

> 装完不知道怎么玩？仓库里准备了一份 [3 分钟上手速查卡](QUICKSTART.zh-CN.md)，列了最常用的 5 个日常场景。

---

## 附：朋友圈 / 即刻 / X 短推介文案（可直接复制）

> 折腾了一套开源的个人「超级 Agent 工作台」**Fulcrum (`v0.7.3`)**，终于彻底闭环了，分享给已经在用 Claude Code / Codex 的朋友：
>
> - **零第三方核心依赖**：纯 Python 标准库 + SQLite WAL，不用重填 API Key，直接复用你本机已登录的 Claude Code & Codex；
> - **三层分立架构**：多 Leader 话题并行分片 + 读写双闸门动态 Worker 池 + Architect→Coding→Codex 对抗 CR 三权分立，带隔离 Git Worktree 和 40 位 SHA 机器验收自动修复；
> - **0-Token 交互闭环**：Web 6 视图驾驶舱 + 终端 `fulcrum chat` + 飞书/微信远程指挥，`/board` 10ms 看态势、`#1 1` 手机秒批 L2、撤回急停，还支持飞书同团队多人私聊只读隔离；
> - **7×24 主力机韧性**：`fulcrum service install` 一键装 macOS launchd / Linux systemd 常驻，重启自动重连在途 Worker，合盖唤醒不误杀网关，自动 GC 不爆盘。
>
> 一行 `uv tool install` 就能跑起来，欢迎试用和提 Issue：
> https://github.com/Jaysong2012/fulcrum
