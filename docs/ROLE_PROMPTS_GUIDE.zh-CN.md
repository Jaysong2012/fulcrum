# Fulcrum 角色分层 Prompt 使用与扩展指南

[English](ROLE_PROMPTS_GUIDE.md) · 简体中文

> **定位**：日常查阅、复用、调试与扩展 Fulcrum 全部角色 Prompt、分级治理（`T0`/`T1`/`T2`）、领域微清单（`domains`）、三权分立研发流水线与 CR 止停熔断机制的专题手册。
>
> **核心分层原则**：Fulcrum 内核自动注入的公共底座、角色工程规范、五刀 / 增量 CR 框架与分级预算**无需在每次 `--prompt` 中重复粘贴**；业务提示词应聚焦于「本次任务的业务事实、明确验收标准（DoD）、显式不做项与约束条件」，避免上下文稀释与规则双源漂移。

---

## 一、角色全景速查表与分层装配链路

### 1. 全景速查表

| # | 角色 | 触发方式 / 关键参数 | 自动注入基线（稳定模块与符号） | 权限与安全边界 | 典型场景 | 任务 Prompt 聚焦重点 |
|---|---|---|---|---|---|---|
| 1 | **个人助理协调器（Coordinator）** | `fleet.chief`（Web / 微信 / 飞书 `owner` 会话） | `FulcrumKernel._builtin_prompt()` + `CHARTER` / `SOLO_CHARTER` (`fulcrum/core/goals.py`) | `owner` 全权编排，L1 自主闭环、L2 `DecisionCenter` 拍板、L3 硬护栏 | 委托拆解、多 Worker 并发调度、三权分立推进、L2 `#N` 快捷签批 | 目标、可用资料、验收命令（`--require-check`）与保留的 L2 边界 |
| 2 | **外部只读会话（External Read-Only）** | `session_scope="external_readonly"`（需显式开启 `execution.multi_identity_enabled: true`） | `[SessionScope: external_readonly]` 隔离提示 + 脱敏公共黑板（`TopicCoordinator`） | 物理隔离：锁死 `read_only`，严禁写配置/批 L2/读主人私密交接单，硬拦截 `coding`/`write`/`requires_write` 提权 | 多身份只读答疑、受限协同核查、需负责人确认时上报 L2 | 明确核查问题、`topic_key` 复用与只读信息边界 |
| 3 | **独立架构师 Worker（`architect`）** | `--role architect --tier t0\|t1\|t2 [--domain ...]` 或 `--profile architect` | `ARCHITECT_POLICY_PROMPT` + `ARCHITECT_TIER_RULES[tier]` (`fulcrum/core/role_prompts.py`) | 强制只读（拒绝 `--exec-mode write`，不建 worktree）；自动解析两态 `READY_FOR_CODING` / `NEED_OWNER_DECISION` | 改码前方案收敛、SSOT/状态机设计、输出下游 Coding 零歧义契约 | 问题症状、相关仓库/表/配置线索、已拍板前提与发布窗口约束 |
| 4 | **独立开发者 Worker（`coding`）** | `--role coding --tier t0\|t1\|t2 [--domain ...] [--require-check ...]` 或 `--exec-mode write` | `CODING_STANDARD_PROMPT` + `CODING_TIER_RULES[tier]` + `format_required_checks_prompt_block()` | 独立 Git worktree 写权限；支持 `Stop Rule`、Review 意见三分流与 `Next-Step Handoff` | 按架构契约改码、CR 返工修复、多阶段断点推进 | 架构契约摘要/报告路径、修改边界、禁止触碰区与定向验证项 |
| 5 | **独立代码审查者 Worker（`review` / `cr`）** | `--role review --tier t0\|t1\|t2 --cr-round N [--cr-scope full\|incremental] [--base-ref <ref>] [--domain ...]` | `CR_ARCHITECT_PROMPT`（全量五刀）或 `CR_INCREMENTAL_PROMPT`（轻量增量）+ `CR_TIER_GATING_RULES[tier]` | 强制只读（不建 worktree）；超 `max_cr_rounds` 调度层硬熔断自动转 L2；自动解析三态裁决并 fail-closed 拦截冲突 | 第 1 轮全量五刀审查；第 2+ 轮增量复审收敛 | 目标路径/分支/SHA、需求验收对照点、上轮阻塞清单与验证证据 |
| 6 | **只读调研 / 审计 Worker（`research` / `audit`）** | `--role research` / `--exec-mode read` / `--role audit [--domain ...]` | `RESEARCH_POLICY_PROMPT` 或 `AUDIT_POLICY_PROMPT` + 可选 `DOMAIN_MICRO_CHECKLISTS` | 强制只读（不建 worktree）；`research` 配合 `TopicCoordinator` 可做在途读去重，`audit` 适合独立第三方审计 | 故障根因排查、跨仓依赖调研、独立安全/合规/质量审计 | 现象时间窗、关键日志/ID 线索、待证假设与期望输出粒度 |

> **向后兼容零侵入**：当派发任务既未指定 `worker_role`/`exec_mode`/`domains`，所选 `profile` 也未配置角色字段时，Fulcrum 严格返回 `strategy="base_only"`，**100% 保持原底座 Prompt 零额外注入**。

### 2. 分层装配链路

```text
System Prompt 装配（FulcrumKernel.build_system_prompt）
├── 1. Profile / Seat 自定义提示词（system_prompt 或 system_prompt_file，受受保护路径校验）
├── 2. 不可变内核底座（Base Prompt：权限边界 / Worktree 规范 / L3 隐私红线 / SessionScope 隔离）
└── 3. 正交角色策略层（compose_role_prompt_section，仅非 chief Worker 生效）
    ├── strategy == "architect"                    → ARCHITECT_POLICY_PROMPT + ARCHITECT_TIER_RULES[tier]
    ├── strategy == "coding"                       → CODING_STANDARD_PROMPT + CODING_TIER_RULES[tier]
    ├── strategy == "review" && cr_scope=="full"   → CR_ARCHITECT_PROMPT + CR_TIER_GATING_RULES[tier]
    ├── strategy == "review" && cr_scope=="incremental"
    │                                              → CR_INCREMENTAL_PROMPT + CR_TIER_GATING_RULES[tier]
    ├── strategy == "research"                     → RESEARCH_POLICY_PROMPT
    ├── strategy == "audit"                        → AUDIT_POLICY_PROMPT
    ├── strategy == "custom"                       → prompts.roles.<id> 自定义角色模板
    └── (可选) + DOMAIN_MICRO_CHECKLISTS / prompts.domains 专项微清单

Per-Turn 任务数据块（绝不污染 System Prompt，防 Prompt/占位符注入）
├── [Required Acceptance Checks]  ← format_required_checks_prompt_block(required_checks)
└── [Review Task Data]            ← format_review_task_data_block(cr_round, cr_scope, base_ref, prior_review_summary, verification_evidence)
```

---

## 二、何时单步派发 vs 何时启用三权分立

合理的流程分级能同时兼顾质量与 Token/耗时成本：

| 变更特征 | 推荐编排方式 | 推荐 Tier |
|---|---|---|
| 纯文档/注释/单行显而易见的笔误、纯只读问答 | 单步 `research` 或直接 `coding`（无需 Architect） | 省略或 `t0` |
| 线上 P0/P1 紧急止血（≤ 150 行补丁、不动 DDL） | `architect (t0, ≤10行裁剪)` → `coding (t0)` → `review (t0, full)` | `t0` |
| 常规功能开发、缺陷修复、接口调整 | `architect (t1, ≤1500字契约)` → `coding (t1)` → `review (t1, full)` → 如有返工走 `review (t1, incremental)` | `t1` |
| 跨模块/并发锁/状态机/安全/在线 Schema 迁移 | `architect (t2, 完整RFC)` → `coding (t2)` → 异构 CLI `review (t2, full/incremental)`（如 Claude 编码 + Codex 审查） | `t2` |

---

## 三、分级治理矩阵（`T0` / `T1` / `T2`）

### 1. Architect 篇幅与勘察预算

| 分级 | `--tier` | 篇幅 / 时限预算 | 勘察深度 | 核心交付形态 |
|---|---|---|---|---|
| **紧急止血** | `t0` | 限时 `≤ 3 分钟`、`≤ 10 行 / ≤ 400 字` | 只读直接相关 1~3 个文件 | 5 要素裁剪单：决策状态 / 触发路径与止血切点 / 最小补丁边界（`≤ 150` 行）/ 显式不做项 / 回滚开关与验证命令 |
| **常规需求** | `t1` | 硬篇幅 `≤ 1,500 字`（≤ 1 页） | 现状代码 + 关键存储/配置元数据 | 紧凑设计契约：SSOT + 不变式 + 唯一推荐方案 + 淘汰一语死因 + Non-Goals + 推荐调度参数与量化 DoD |
| **核心基建** | `t2` | 目标 `≤ 4,500 字`（硬顶 `6,000 字`）+ 顶部 `≤ 600 字`《核心结论与待确认假设卡》 | 真实表结构/索引/量级/配额水位/调用拓扑 | 完整 RFC 根因闭环方案：状态机 + 最坏故障边界矩阵 + Expand-Contract 在线迁移 + 一键回滚 + 上线顺序 |

**两态自动解析与回调指引**（`parse_architect_status` + `format_architect_callback_guidance`）：
- `### 决策状态：READY_FOR_CODING`：方案已收敛，提醒协调器核对顶部《核心结论与待确认假设卡》无待确认假设后直接派发 `coding` Worker；
- `### 决策状态：NEED_OWNER_DECISION`：严禁直接改码，立即提炼 1~2 个聚焦问题通过 `DecisionCenter` 转 L2 请负责人拍板；
- 存在互相矛盾的状态行或无法识别时，按 **fail-closed** 降级为 `UNKNOWN`，严禁自动进入编码。

### 2. Coding 变更规模与门禁约束

| 分级 | 净增约束 | 关键要求 |
|---|---|---|
| `t0` | 业务代码净增硬目标 `≤ 150` 行 | 严禁新增非必需热配、Schema/DDL 变更或搭车重构；超限触发 Stop Rule 上报 |
| `t1` | 业务代码净增建议 `≤ 400` 行 | 高内聚低耦合、边界测试完整、3 项语义 Self-Diff、不做无关存量重构 |
| `t2` | 严格按已拍板方案实施 | 无已拍板方案须先输出 `≤ 1` 页极简方案；必附故障注入单测（超时/中断/拒绝/停机/并发竞态） |

所有 Coding 任务自动内建：
- **Stop Rule**：遇到关键业务歧义、必须破红线/改 DDL、或同一根因连修 2 轮仍失败时立即停下上报转 L2；
- **Review 意见三分流（「有则改之、无则加勉，坚守底线」）**：真缺陷立即最小化修复补单测；无依据或违背契约礼貌给 `file:line` 说明不采纳；原方案确有漏洞立即上报 L2 对齐；
- **免双跑全量构建**：挂载耗时全量 `required_checks` 时，开发期先跑定向单测，变更定型后再执行全量验收命令；
- **`Next-Step Handoff`**：跨审批 / 跨阶段断点任务在交付报告第 4 节填写 3~5 行续接凭据（前置单号 + 一行校验命令 + 下一步动作）。

### 3. Code Review 止停门禁与硬熔断

| 分级 | 默认 `max_cr_rounds` | 默认 `nit_cap` | 阻塞打回条件（`REQUEST_CHANGES`） | 放行条件（`LGTM` / `LGTM_WITH_NITS`） | 超轮熔断行为 |
|---|---|---|---|---|---|
| `t0` | `2` | `3` | 仅 `P0` 及确证导致生产故障/漏跑/核心需求遗漏的 `P1` | 阻塞项为 0 一律放行；最终轮 `P0 == 0` 直接 `LGTM_WITH_NITS` | `cr_round > max_cr_rounds` 时调度层硬拦截，不启动 Worker，自动生成任务级 L2 决策卡 |
| `t1` | `2` | `5` | `>= 1` 条 `P0` 或 `P1` | 仅 `Nit` / `Pre-existing` 一律 `LGTM_WITH_NITS`，严禁因 Nit 返工 | 同上，转 L2 交负责人拍板 |
| `t2` | `3` | `5` | `>= 1` 条 `P0` 或 `P1`（含 3 类客观过度工程化与未验证最坏故障上界） | 仅 `Nit` / `Pre-existing` 仍 `LGTM_WITH_NITS` | 同上，强制转 L2 人工架构评审 |

**增量模式（`--cr-scope incremental`）与防误放行保障**：
- 第 1 轮使用默认 `--cr-scope full`（完整五刀正交审查）；第 2+ 轮返工复审推荐显式传 `--cr-scope incremental --base-ref <prev_sha>`，切换为精简 `CR_INCREMENTAL_PROMPT`，聚焦上轮阻塞闭环与增量 diff 回归；
- 报告第 4 节「外部上线前置门禁提示」独立于 Nit 编号列表，不计入 `nit_cap`；
- `parse_cr_verdict()` 严格行首锚定，并交叉校验：**跨层级冲突裁决（如标题 `LGTM` 但正文独立行 `REQUEST_CHANGES`）**、**`LGTM*` 配 `blocking_count > 0`**、以及**未计数但正文存在具体 `[P0]` 或 `BLOCKING` 节 `[P1]` 缺陷条目**均一律 **fail-closed 降级为 `UNKNOWN`**，严禁误放行。

---

## 四、7 大内置领域微清单（`--domain`）

可重复传参或逗号分隔多选，自动去重并兼容常见别名：

| 规范名称 | 兼容别名 | 核心核验焦点 |
|---|---|---|
| `python` | `py` | 全局锁序防 AB-BA 死锁、不持调度锁做阻塞 I/O、`subprocess`/句柄显式超时与 `with` 回收、`realpath+commonpath` 防路径穿越、Python 3.9+ 兼容 |
| `java` | `java-concurrency`, `jvm` | `System.nanoTime()` 单调截止时间、`@PreDestroy` `volatile` 停机位与中断位恢复、JMM 可见性、`AtomicBoolean` 守恒、连接池水位与 MDC 隔离、禁 `concurrency==1` 双轨 |
| `go` | `golang` | `context.Context` 透传超时与取消、防 goroutine 与无缓冲 channel 泄漏、一致 `Mutex` 锁序、`error` `%w` 显式处理、`http.Client` 超时与 `Body.Close()` |
| `frontend` | `web`, `ui` | `AbortController`/请求序号防竞态与卸载清理、稳定列表 `key`、后端可选字段空值防御、防未转义 HTML（XSS）、首屏与包体积控制 |
| `database` | `db`, `db-tx`, `sql` | 严禁事务内外部 RPC、多表/多行固定加锁顺序防死锁、唯一索引/CAS 乐观锁幂等、禁 N+1 与无上限全量查、新增条件核验索引 |
| `security` | `security-auth`, `auth` | 身份认证 + 资源归属鉴权（防 IDOR）、白名单与根边界防路径穿越/注入/SSRF、密钥与隐私零明文落日志、高危开关 fail-closed |
| `distributed` | `distributed-consistency`, `consistency`, `migration` | 唯一权威真源 SSOT（禁无补偿双写）、显式终态状态机 + 幂等键 + 可重入补偿、Expand-Contract 在线演进与滚动双向兼容/一键回滚 |

---

## 五、实战命令模板（可直接复制运行）

> 所有示例均可直接用于 `python3 -m fulcrum worker spawn` 或 `python3 -m fulcrum dispatch`（两者共享同一套角色参数）。

### 1. 独立架构师（T1 紧凑设计契约）

```sh
python3 -m fulcrum worker spawn \
  --role architect --tier t1 \
  --domain python,distributed-consistency \
  --repo my-service \
  --title "T1 架构设计：幂等状态机收敛" \
  --prompt "$(cat <<'EOF'
【需求目标】
- 核心诉求：将订单回调与定时补单收敛到单一权威状态机，消除重复扣款风险。
- 已拍板前提：保持既有外部 HTTP 回调响应格式向后兼容，不引入新中间件。

【重点勘察清单】
1. 核对回调入口、服务层与数据库表结构/唯一索引现状（给出精确 file:line）；
2. 输出 <= 1,500 字紧凑设计契约：SSOT、状态迁移不变式、改动与禁止触碰边界、推荐调度参数及量化 DoD。
EOF
)"
```

### 2. 独立开发者（按契约编码 + 前置验收门禁）

```sh
python3 -m fulcrum worker spawn \
  --role coding --tier t1 \
  --domain python,database \
  --repo my-service --branch feat/idempotent-state-machine \
  --worktree new_child \
  --require-check "python3 -m unittest discover -s tests -p 'test_order*.py'" \
  --title "开发实现：幂等状态机收敛" \
  --prompt "$(cat <<'EOF'
【上游架构契约（已收敛 READY_FOR_CODING）】
- 核心改动边界：仅修改 order/state_machine.py、order/repository.py 及对应单测。
- 明确禁止触碰：payment/ 目录及现有对外 API 路由路径。

【验收标准（DoD）】
1. 补齐并发重入与重复回调的真实边界单测（禁止 Mock 短路核心事务路径）；
2. 提交前完成 3 项语义 Self-Diff，并在交付报告中附 Commit SHA、净增行数与实跑退出码。
EOF
)"
```

### 3. 独立代码审查者（第 1 轮全量五刀 + 异构 CLI 交叉审查）

> **多 CLI 与无 Bash 只读沙箱提示**：
> - 当 `agent=claude` 运行在 `read_only` 模式时，Claude CLI 自动附加 `--disallowedTools Bash,Edit,Write,NotebookEdit`，Fulcrum 会自动将第 6 节验证规则切换为「核验协调器通过 `--verification-evidence` 提供的 HEAD SHA / 工作区状态 / 测试记录」，避免提示词与工具权限冲突；
> - 若希望审查者同时具备只读命令执行能力（例如异构审查：Claude 编码 + Codex 审查），可直接指定 `--agent codex` 或 `--profile reviewer`。

```sh
python3 -m fulcrum worker spawn \
  --profile reviewer \
  --role review --tier t1 --cr-round 1 --cr-scope full \
  --base-ref origin/main \
  --domain python,database \
  --repo my-service \
  --verification-evidence "HEAD=a1b2c3d4 clean=true unittest=48/48 exit=0" \
  --title "CR1 全量五刀审查：幂等状态机收敛" \
  --prompt "$(cat <<'EOF'
【审查对照要点】
1. 核验是否严格收敛在架构契约约定边界内，无无关搭车改动；
2. 核验并发重入、事务锁序与异常退出路径是否存在静默吞错；
3. 首行输出标准三态裁决 `### 最终裁决：<LGTM|LGTM_WITH_NITS|REQUEST_CHANGES>`。
EOF
)"
```

### 4. 第 2+ 轮增量复审（轻量收敛）

```sh
python3 -m fulcrum worker spawn \
  --profile reviewer \
  --role review --tier t1 --cr-round 2 --cr-scope incremental \
  --base-ref a1b2c3d4 \
  --prior-review-summary "[P1 | db-tx] order/repository.py:88 事务内存在外部通知调用" \
  --verification-evidence "HEAD=e5f6g7h8 clean=true unittest=50/50 exit=0" \
  --repo my-service \
  --title "CR2 增量复审：幂等状态机收敛" \
  --prompt "仅核验上轮 P1 缺陷是否真闭环及 a1b2c3d4..HEAD 增量 diff 是否引入新回归。"
```

### 5. 只读调研 / 独立安全审计

```sh
python3 -m fulcrum worker spawn \
  --role audit --domain security,python \
  --repo my-service \
  --title "独立安全审计：鉴权与路径边界" \
  --prompt "纯只读核查所有 HTTP/CLI 文件读写与管理接口：逐条给出 file:line、触发输入、影响分级（P0/P1/Nit）与最小整改建议，区分存量 Pre-existing。"
```

---

## 六、配置扩展、Dry-Run 预览与运行态热更新

### 1. 在 `config.json` 中扩展 `profiles` 与 `prompts`

Fulcrum 启动或加载配置（`config_from_dict`）时会**提前强校验**所有 `profiles.<id>` 的角色、分级、领域及权限组合（例如拒绝 `architect + write`、`coding + read_only`、未知 `tier`），并自动规范化别名（`cr -> review`、`db-tx -> database`）。

```json
{
  "profiles": {
    "architect": {
      "agent": "claude",
      "effort": "high",
      "permission_mode": "read_only",
      "worker_role": "architect",
      "tier": "t1"
    },
    "reviewer": {
      "agent": "codex",
      "effort": "high",
      "permission_mode": "read_only",
      "worker_role": "review",
      "tier": "t1",
      "domains": ["python", "security"]
    }
  },
  "prompts": {
    "roles": {
      "coding": "### 团队追加约束\n所有新增公开接口必须补齐类型注解与边界单测。",
      "release_auditor": {
        "mode": "replace",
        "file": "~/workspace/prompts/release_auditor.md",
        "requires_write": false
      }
    },
    "domains": {
      "rust": "### [Domain: rust] Rust 并发与内存安全微清单\n- 严禁未经审查的 `unsafe` 块，异步锁严禁跨 `.await` 持有。"
    },
    "tiers": {
      "t1": { "max_cr_rounds": 2, "nit_cap": 4 },
      "t2": { "max_cr_rounds": 3, "nit_cap": 5 }
    }
  }
}
```

- Built-in 角色在 `prompts.roles` 中传入纯字符串时默认 `mode: "append"`（在内置标准后追加），设为 `"mode": "replace"` 可完全替换内置策略模板；
- 支持安全占位符（单遍渲染，不递归二次展开）：`{tier}`、`{cr_round}`、`{max_cr_rounds}`、`{cr_scope}`、`{nit_cap}`；
- `prompts.roles.<id>.file` 受 L3 `check_protected_file_path` 保护，严禁指向密钥、配置或运行时数据库路径；
- 任何声明 `"requires_write": true` 的角色（含覆盖内置只读角色的模板）都会在 `external_readonly` 会话下被硬拦截。

### 2. Dry-Run 预览与目录自检（无需启动守护进程即可本地验证）

在正式派发或调优 Prompt 前，用 `fulcrum prompts` 所见即所得地核对最终解析策略、权限锁、字符数与估算 Token：

```sh
# 查看全部内置/自定义角色、领域微清单、别名、分级默认阈值与已配置 profiles
python3 -m fulcrum prompts list

# Dry-run 预览某组参数实际装配出的 System Prompt 与任务数据块（加 --full 查看完整含底座文本，加 --json 输出结构化结果）
python3 -m fulcrum prompts preview \
  --profile reviewer \
  --cr-round 2 --cr-scope incremental \
  --base-ref origin/main \
  --domain distributed-consistency \
  --require-check "python3 -m unittest discover -s tests"
```

对应的只读 / 预览 HTTP API：
- `GET /api/prompts`：返回角色、领域、别名、分级阈值与 `profiles` 目录；
- `POST /api/prompts/preview`：按与 `/api/dispatch` 相同的请求体做零副作用 dry-run 解析与渲染。

### 3. 运行中实例 0-Token 热更新 Tier / Domain

对正在运行的 Worker 实例，可通过 `POST /api/instances/<instance_id>/inject` 在热注入指令的同时升级分级、追加领域微清单或验收命令（内核自动拼装 `[Live Governance Update]` 增量规则块并持久化更新 `SessionRecord`）：

```sh
curl -X POST http://127.0.0.1:7788/api/instances/<instance_id>/inject \
  -H "Content-Type: application/json" \
  -d '{
    "instruction": "本次涉及跨服务补偿，请按 T2 故障边界补齐幂等单测。",
    "tier": "t2",
    "domains": ["distributed"],
    "required_checks": ["python3 -m unittest discover -s tests"]
  }'
```

---

## 七、验证与回归测试

修改任何角色 Prompt、配置校验或调度逻辑后，运行以下测试验证：

```sh
# 定向验证角色分层 Prompt、Architect/CR 解析器、熔断、安全隔离与 Dry-Run 预览
python3 -m unittest discover -s tests -p 'test_role_prompts.py' -v

# 运行全套测试套件
python3 -m unittest discover -s tests
```
