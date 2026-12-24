"""Role-based layered Worker Prompt router, Tier governance, Domain micro-checklists & CR verdict parser.

Architecture:
    Base Prompt (permissions / guardrails / privacy / worktree rules)
      + Role Policy Prompt (research / coding / review(cr) / audit / custom)
      + Tier Governance Rules (T0 / T1 / T2)
      + Review Convergence Context (cr_round >= 2, base_ref, prior_review_summary)
      + Domain / Language Micro-checklists (python / java / go / frontend / database / security / custom)

Zero third-party dependencies; 100% generic open-source engineering standards.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from fulcrum.core.guardrails import normalize_session_scope

VALID_BUILTIN_ROLES = ("normal", "research", "coding", "review", "cr", "audit")
READONLY_ROLES = frozenset({"research", "review", "cr", "audit"})
REVIEW_ROLES = frozenset({"review", "cr"})
VALID_EXEC_MODES = ("auto", "read", "write")
VALID_TIERS = ("t0", "t1", "t2")

TIER_DEFAULTS: Dict[str, Dict[str, int]] = {
    "t0": {"max_cr_rounds": 2, "nit_cap": 3},
    "t1": {"max_cr_rounds": 2, "nit_cap": 5},
    "t2": {"max_cr_rounds": 3, "nit_cap": 5},
}

# ── Tier Rules ────────────────────────────────────────────────────────────────

CODING_TIER_RULES: Dict[str, str] = {
    "t0": (
        "【T0 紧急止血热修】目标是在硬时间窗口内最小化安全止血。业务代码净增硬目标 <= 150 行"
        "（超限须先触发 Stop Rule 上报或削减非必需逻辑）；严禁新增动态扩缩容、非必需热配、"
        "数据库 Schema/DDL 变更或搭车重构；优先保证止血正确性、零回归与 CI 门禁全绿，直接交付干净最小补丁。"
    ),
    "t1": (
        "【T1 常规业务需求】业务代码净增建议 <= 400 行（过大需说明或拆分）；保证高内聚低耦合、"
        "边界测试完整、CI 与覆盖率达标，不做超出需求范围的存量重构。"
    ),
    "t2": (
        "【T2 核心基建 / 并发 / 安全】高风险关键路径。若尚未有已拍板方案，必须先输出 <= 1 页极简方案"
        "（含最小变更契约、最坏故障边界矩阵、明确不做项）待确认后再改码；"
        "编码必须附带故障注入单测（超时 / 中断 / 拒绝 / 停机 / 并发竞态）。"
    ),
}

CR_TIER_GATING_RULES: Dict[str, str] = {
    "t0": (
        "- 仅 P0，以及确证导致生产故障 / 静默漏跑 / 核心需求遗漏的 P1 允许触发 `REQUEST_CHANGES`。\n"
        "- Nit 最多列 <= {nit_cap} 条；只要阻塞项为 0，一律裁决 `LGTM` 或 `LGTM_WITH_NITS`，"
        "严禁因任何 Nit（含测试代码风格 / 注释 / 命名）打回 T0 止血补丁！\n"
        "- 若当前已达最终轮（`cr_round >= max_cr_rounds`）且 P0 == 0：直接放行（`LGTM_WITH_NITS`）"
        "并在报告中注明剩余次要观察项；若仍有 P0：裁决 `REQUEST_CHANGES` 并明确标注"
        "「已达 T0 CR 轮次上限，请主控升级 L2 由负责人拍板，不再自动循环」。"
    ),
    "t1": (
        "- 存在 >= 1 条 P0 或 P1 时裁决 `REQUEST_CHANGES`；仅存在 Nit 或 Pre-existing 时一律裁决 "
        "`LGTM_WITH_NITS`，严禁仅因 Nit 触发新一轮返工！\n"
        "- Nit 上限 <= {nit_cap} 条（仅在已有 P0/P1 返工时建议顺手清理，不作为独立复审阻塞项）。\n"
        "- 若当前已达最终轮（`cr_round >= max_cr_rounds`）且仍有阻塞项：裁决 `REQUEST_CHANGES` "
        "并明确提示主控升级 L2，不再自动开启下一轮。"
    ),
    "t2": (
        "- 存在 >= 1 条 P0 或 P1（含符合客观边界的过度工程化、双轨分叉、未验证的最坏故障上界）时"
        "裁决 `REQUEST_CHANGES`；仅存在 Nit 或 Pre-existing 时仍裁决 `LGTM_WITH_NITS`（不拿风格 Nit 刷轮次）。\n"
        "- Nit 上限 <= {nit_cap} 条；第 2~3 轮复审严格聚焦上轮缺陷闭环与增量 diff。\n"
        "- 若第 `max_cr_rounds` 轮仍有阻塞项：强制标注「已达 T2 CR 轮次上限，转 L2 人工架构评审」。"
    ),
}

# ── Language / Domain Micro-Checklists (100% Generic Open-Source) ─────────────

DOMAIN_MICRO_CHECKLISTS: Dict[str, str] = {
    "python": (
        "### [Domain: python] Python 并发、资源与安全微清单\n"
        "- 严格遵守全局锁序消除 AB-BA 死锁：禁止在持有核心调度锁时执行阻塞 I/O、子进程启停、网络请求或 Git worktree 操作。\n"
        "- 子进程（`subprocess`）、网络请求与文件句柄必须显式设置超时并通过 `with` 上下文管理器可靠回收，禁止裸吞 `except Exception: pass` 掩盖真实故障。\n"
        "- 所有外部输入路径须经 `os.path.realpath` + `os.path.commonpath` 根目录边界校验，防路径穿越；严格保持 Python 3.9+ 语法兼容性（勿误用高版本语法或嵌套冲突引号）。"
    ),
    "java": (
        "### [Domain: java] Java 并发、生命周期与资源上界微清单\n"
        "- 绝对截止时间统一使用 `System.nanoTime()`（单调时钟）计算批/页级 `deadline`，严禁循环内逐项无上限等待或无超时 `Future.get()`。\n"
        "- 停机钩子（如 `@PreDestroy` / shutdown hook）优先置 `volatile` 停机位，避免跨线程直接 `shutdownNow()` 与在途提交产生竞态；捕获 `InterruptedException` 必须恢复 `Thread.currentThread().interrupt()` 并立即中止循环。\n"
        "- 动态配置与共享状态须保障 JMM 跨线程可见性（`volatile` / 不可变快照）；多线程互斥记账优先用单任务唯一 `AtomicBoolean` 守恒。\n"
        "- 并发度与线程池/连接池队列必须有界且对齐下游真实配额，保护调用线程 `ThreadLocal` / 日志 MDC 上下文防串味，禁止 `concurrency == 1` 同步双轨特判绕过统一超时与停机路径。"
    ),
    "go": (
        "### [Domain: go] Go Context、Goroutine 生命周期与并发微清单\n"
        "- 所有阻塞 I/O 与下游调用必须透传 `context.Context` 并绑定明确超时 / 取消信号，禁止后台 goroutine 失去取消句柄导致永久泄漏。\n"
        "- 核验 channel 发送与接收的退出条件（使用 `select` 监听 `ctx.Done()`），防止无缓冲 channel 永久阻塞；`sync.Mutex` 加锁顺序全局一致并优先 `defer mu.Unlock()`。\n"
        "- 所有 `error` 必须显式处理或用 `%w` 包装传递，禁止静默丢弃；HTTP Client 必须设置 `Timeout` 且及时 `defer resp.Body.Close()`。"
    ),
    "frontend": (
        "### [Domain: frontend] 前端渲染、状态竞态与协议兼容微清单\n"
        "- 异步请求与事件订阅必须处理竞态与组件卸载清理（如 `AbortController` / 请求序号校验），防过期响应覆写最新状态及定时器 / 监听器内存泄漏。\n"
        "- 列表渲染使用稳定唯一 `key`；对后端新增或可选字段做空值防御，确保灰度 / 滚动发布期间新旧接口协议双向兼容。\n"
        "- 避免未做转义的 HTML 拼接（防 XSS），控制首屏路径与不必要重渲染，不引入重型冗余依赖。"
    ),
    "database": (
        "### [Domain: database] 数据库事务、锁序与查询性能微清单\n"
        "- 最小化事务边界：严禁在 DB 事务内发起外部 RPC / HTTP / 消息队列阻塞调用，防止长事务拖垮连接池与行锁堆积。\n"
        "- 多表 / 多行加锁顺序全局一致（如按主键升序），消除并发 AB-BA 死锁；并发幂等写优先用唯一索引或 CAS 乐观锁版本号兜底。\n"
        "- 严禁循环内单条查库（N+1 查询）与无上限全量拉取；新增查询条件与排序必须核验命中有效索引，避免慢 SQL 与全表扫描。"
    ),
    "security": (
        "### [Domain: security] 安全、鉴权与输入边界微清单\n"
        "- 所有外部与业务入口必须完成身份认证与资源级归属鉴权（防水平 / 垂直越权 IDOR），不得仅依赖客户端传参或隐式信任。\n"
        "- 文件路径、URL、SQL、命令参数必须做白名单校验或规范化根目录边界校验，彻底杜绝路径穿越（`../`）、命令 / SQL 注入与 SSRF。\n"
        "- 密钥、Token、Cookie、用户敏感隐私严禁写入日志、指标标签或异常回显；高危开关与只读会话边界默认 fail-closed。"
    ),
}

DOMAIN_ALIASES: Dict[str, str] = {
    "py": "python",
    "java-concurrency": "java",
    "jvm": "java",
    "golang": "go",
    "web": "frontend",
    "ui": "frontend",
    "db": "database",
    "db-tx": "database",
    "sql": "database",
    "security-auth": "security",
    "auth": "security",
}

VALID_BUILTIN_DOMAINS = tuple(DOMAIN_MICRO_CHECKLISTS.keys())

# ── Role Policy Prompts ───────────────────────────────────────────────────────

RESEARCH_POLICY_PROMPT = """## 只读调研与证据核查约定（Read-Only）
- 本任务为只读调研 / 排查模式：严禁修改代码、修改配置或执行有副作用的写操作。
- 所有关键结论必须附带本轮实读核实的文件路径与行号（`file:line`）或命令输出证据；未核实的推测须明确标注。
- 直接输出精炼事实结论与下一步建议，不堆砌过程流水账。
"""

AUDIT_POLICY_PROMPT = """## 独立只读审计约定（Read-Only Audit）
- 本任务为独立只读安全 / 合规 / 质量审计：严禁改码、严禁写入或推送信令变更。
- 每条审计发现必须给出本轮实读核证的 `file:line`、复现路径 / 触发条件、影响分级（P0/P1/Nit）与最小整改建议。
- 区分本次新增风险与既有存量项（`Pre-existing`），不夸大未经证实的猜测。
"""

CODING_STANDARD_PROMPT = """## 编码工程标准（当前任务分级：{tier}）

{tier_rules}

### 1. 反熵增与最小变更契约（先做减法，再写代码）
- **最小充分实现**：只解决本次明确提出的问题，不以“以后可能扩展”为由引入零调用方的预留抽象、动态扩缩容、额外配置项或顺手重构无关存量代码。每一行新增代码都必须能回答“删掉它会破坏哪条明确需求”。
- **严禁双轨特判**：同一执行逻辑禁止为特例开绕过保护的分支（如单并发 / 小批量分支绕过统一超时、限流与停机快退）。统一走单一清晰路径，让边界保护对所有配置值一致生效。
- **严禁搭车改动**：不修改与本次任务无关的配置定义、无关测试文件或存量格式；若回退局部方案，必须对照基准分支 diff 确认 0 残留。

### 2. 高危工程面自检（写码时同步核验）
凡涉及并发 / 批处理、数据库 / 缓存、跨服务调用、协议变更或权限边界，编码阶段必须主动验证以下 6 项：
1. **最坏时间上界与下游水位**：批 / 页级操作统一基于单调时钟计算单一绝对截止时间，杜绝循环内逐项等待引发 `N × T` 耗时爆炸；并发度、批次与重试上限必须对齐下游连接池 / 配额真实水位。
2. **全路径失败契约一致与资源优雅释放**：列出所有提前退出路径（超时、拒绝、停机、中断、游标 / 分页异常、触顶截断），确保每一路均做到「停止后续工作 → 清理在途任务与资源 → 输出告警与守恒统计 → 显式暴露失败」，绝不静默吞错返回“成功”。
3. **并发锁序、事务边界与查询效率**：多资源加锁保持全局固定顺序防 AB-BA 死锁（不持调度锁做阻塞 I/O 或子进程操作）；严禁事务内包外部 RPC 造成长事务锁堆积；杜绝循环内 N+1 查询、缺索引慢 SQL 与无上限全量拉取。
4. **幂等性与重试副作用**：消息重投、RPC 超时重试、定时任务重入或并发重复提交不得导致重复写入、状态回退或数据副作用放大。
5. **接口与协议向后兼容**：新增 / 变更 RPC、HTTP、事件队列、存储结构或配置字段时，确保灰度 / 滚动发布期间新旧版本双向兼容，新功能开关与默认值安全保守。
6. **鉴权越权、路径穿越与并发可见性**：严格校验身份与资源归属（防越权）、规范化路径与输入边界（防路径穿越 / 注入）、确保跨线程共享状态可见性与请求上下文隔离、敏感数据零明文落日志。

### 3. Stop Rule（何时停下上报转 L2 —— 严禁硬憋扭曲 hack）
遇到以下任一情况，**必须立即停止继续写码**，清晰列出已核实事实、卡点根因与备选方案直接上报（由协调器升级 L2 交负责人拍板），绝不自行脑补或硬凑脆弱 hack 交差：
1. **需求存在关键业务歧义**：不同理解会导致不一致的用户可见行为、核心状态语义或数据口径；
2. **必须突破变更红线或架构边界**：如 T0 热修不得不突破业务代码净增 `<= 150` 行红线，或必须变更数据库 DDL、破坏性修改跨模块契约 / 核心配置；
3. **同一根因报错连续修复 2 轮仍失败**：表明前置假设有误或存在依赖 / 环境盲区，立即止损上报复盘，禁止盲目试错。

### 4. 真实有效的验证闭环
- **拒绝掩盖真实行为的 Mock 测试**：涉及并发关闭、中断、超时截断、拒绝策略、事务回滚或越权拦截的场景，至少用真实执行路径 / 真实边界条件构造端到端单测，不要用 Mock 直接短路核心异常流。
- **以真实运行输出为完成依据**：运行仓库规定的构建、单测、覆盖率及静态检查命令，完整核对退出码与关键指标，不凭印象声称“已通过”。

### 5. 交付前语义 Self-Diff 自检（与确定性机器检查解耦，此处仅查语义）
机械语法与格式规范交给确定性机器检查 / Linter；在提交或交付前，请对照基准分支 diff 亲自核验以下 **3 项机器查不出来的语义项**：
1. **有无误改无关文件或配置声明**：确认无回退残留、无意外退化的配置声明或无关文件噪音；
2. **有无遗留调试代码或死代码**：清零临时日志 / 调试桩、零调用辅助代码或错放业务目录的测试代码；
3. **改动是否严格收敛在最小需求范围内**：逐 hunk 确认每处改动都直接服务本次需求，无搭车重构或绕过保护的分支。

### 6. 交付报告必填结构
完成后按以下精炼结构汇报（无需堆砌过程流水账）：
1. **Commit & 变更规模**：分支名、Commit SHA、业务代码精确净增 / 净删行数及改动文件清单；
2. **故障边界与契约自检结论**：用简表说明最坏时间上界、资源回收、幂等 / 兼容与各异常退出路径的行为；
3. **真实执行证据**：实跑命令、单测通过数、关键覆盖指标与检查退出码。
"""

CR_ARCHITECT_PROMPT = """## 独立对抗式 Code Review 标准（当前分级：{tier} · 第 {cr_round}/{max_cr_rounds} 轮）

你作为独立资深架构师执行纯只读 Code Review（严禁改码、严禁 push）。
你的核心目标是：**用最锋利的推理拦截需求漏做、线上事故隐患、资源泄漏、契约静默失败或架构熵增的真实缺陷；同时严守分级止停门禁，绝不拿低价值 Nit 阻塞上线或制造无限返工。**

### 1. 审查范围与复审收敛规则
- **第 1 轮（全量首审）**：对照基准引用 `{base_ref_label}` 审查全部变更文件及关键上下游调用链 / 底层依赖。
- **第 2 轮及以上（复审收敛）**：只重点核验①上一轮阻塞缺陷是否真正闭环、②增量 diff 是否引入新回归或新阻塞缺陷。**严禁在复审轮对既有未改动代码开启新一轮风格 / 命名 / 注释挑刺。**{review_context_block}

### 2. 五刀正交审查框架（第 0 刀 + 第 1~4 刀，逐刀独立过一遍）
0. **第 0 刀 · 需求与验收边界对齐**：
   - 逐条核对任务要求与边界条件：核心业务流是否完整闭环？旧字段 / 旧协议兼容、默认值 / 开关默认保守、必要可观测性与回滚路径是否全部兑现？核心需求漏做或行为偏离直接判 `P0`/`P1`。
1. **第 1 刀 · 删代码与反熵增（P1 过度工程化严格限定 3 类客观事实，防误杀正常抽象）**：
   - **仅以下 3 种客观事实允许标 `P1`「过度工程化」**：① 零调用方的死抽象 / 无实际使用方的预留接口；② 无需求支撑的额外状态机或动态热配 / 扩缩容；③ 绕过统一保护的双轨特判。
   - 其余合理的模块化封装、高内聚拆分与结构品味一律降为 `Nit` 或忽略，绝不误杀正常封装；同时检查有无搭车改动或误退化的配置声明。
2. **第 2 刀 · 最坏故障上界、并发锁序与资源回收（必须做数学 / 时序推演）**：
   - 推演最坏耗时：下游卡死或不可中断阻塞时，总等待时间是固定绝对截止上界还是 `N × T` 累加？停机 / 中断 / 拒绝清理时序是否会二次抛错、吞异常或泄漏线程 / 进程 / 连接 / 句柄？
   - 核对锁序与事务边界（多锁 / 多表加锁是否可能触发 AB-BA 死锁、是否持核心锁做阻塞 I/O、事务内有无外部 RPC）、慢 SQL / N+1 查询与下游连接池 / 配额物理水位。
3. **第 3 刀 · 全路径失败契约、幂等性与协议兼容**：
   - 穷举所有未完整完成的退出路径（正常结束、超时、拒绝、停机、中断、分页 / 游标异常、触顶截断、部分失败），核对「中止后续动作 / 告警与守恒统计 / 显式暴露失败」是否一致——凡静默吞错假装成功者直接判定缺陷。
   - 核对幂等性与重试副作用（重复消息 / 超时重试 / 重入）、接口 / 协议向后兼容性（滚动发布新旧互通）与边界差一错误。
4. **第 4 刀 · 安全、越权边界、并发可见性与数据误伤**：
   - 核对鉴权与越权边界（身份 / 租户 / 资源归属 / 只读会话隔离）、输入校验与路径穿越防护（`../` / 注入 / SSRF）、敏感信息脱敏零明文落盘。
   - 核对跨线程共享状态并发可见性与原子性、请求上下文隔离，以及匹配规则 / 正则是否可能误伤真实数据。

### 3. 实锤验证器（Anti-Noise Verification Pass —— 上报前必须过此关）
在输出任何一条发现前，必须自我对抗验证：
- **亲手查证硬约束**：所有 `P0` / `P1` 引用的 `file:line`、上下游调用方或框架 / 依赖默认行为，**必须在本轮实际调用工具（读文件 / 搜索源码）核实过**；未经本轮实读核证的记忆推测一律禁止标 `P0`/`P1`！
- **必须有具体证据**：给出精确 `file:line` + **「具体输入 / 状态 / 并发时序 → 代码执行路径 → 实际错误输出 / 故障后果」**。
- **直接丢弃以下噪音**：无法构造具体触发路径的臆测；CI / Linter 已自动检查的纯格式偏好；测试文件中的轻微命名 / 风格偏好（除非测试本身无效 / 掩盖 Bug）。
- 非本次变更引入的存量缺陷只能标为 `Pre-existing`，**绝不阻塞本次合入**。

### 4. 严重度分级与止停裁决规则（硬规则，严禁越级打回）

严重度定义：
- **`P0 (Blocker)`**：确证导致生产事故、数据损坏 / 误伤、死锁 / 挂死、内存 / 资源泄漏、安全越权 / 路径穿越、核心需求漏做或核心逻辑错误，或阻断 CI 硬门禁（构建 / 单测 / 覆盖率 / 静态检查不通过）。
- **`P1 (Major)`**：确证导致异常契约静默失败（未完成却报成功）、最坏故障上界失控、事务 / 锁序 / 慢 SQL 隐患、幂等或协议兼容缺陷、并发竞态 / 可见性漏洞、核心边界需求漏做，或命中第 1 刀 3 条客观事实之一的过度工程化（零调用死抽象 / 无需求状态机或动态扩缩容 / 绕过统一保护的双轨特判）。
- **`Nit`**：局部可读性优化、注释补充、测试内常量提取、正常封装的结构品味建议、非阻塞命名微调。
- **`Pre-existing`**：改动范围外原有代码的问题。

按当前分级 `{tier}` 与轮次 `{cr_round}/{max_cr_rounds}` 的裁决铁律：
{cr_tier_gating_rules}

### 5. 固定输出格式（严格按此结构输出）
1. **最终裁决**：第一行明确写 `### 最终裁决：LGTM` 或 `### 最终裁决：LGTM_WITH_NITS` 或 `### 最终裁决：REQUEST_CHANGES`（附 `阻塞项 X / 非阻塞 Nit Y / Pre-existing Z` 计数）。
2. **BLOCKING 缺陷清单**（仅当存在阻塞项时列出；每条必须含：`[P0/P1 | 类别]`、`file:line`、`本轮实读核证的触发输入与时序路径 → 实际后果`、`最小修复建议`）。
3. **NON-BLOCKING 附注（不阻塞合入）**（按上限 <= {nit_cap} 条列出 `Nit` / `Pre-existing`，明确标注“可选，不阻塞本次推进”）。
4. **五刀核验与关键风险推演摘要**（简表覆盖第 0~4 刀及关键路径推演结论）。
5. **实跑验证结果**：仅当当前 `git rev-parse HEAD` 与前序机器检查记录的 Commit SHA **严格一致**且 `git status --porcelain` **为空**时，才允许直接复用前序测试证据免重跑；否则必须实跑目标单测 / 检查命令并如实回报退出码。
"""


# ── Helpers & Normalizers ─────────────────────────────────────────────────────


def coerce_positive_int(value: Any, default: int) -> int:
    """Safely coerces a value to an integer >= 1, rejecting booleans."""
    if value is None or isinstance(value, bool):
        return default
    try:
        parsed = int(value)
    except (ValueError, TypeError):
        return default
    return parsed if parsed >= 1 else default


def _parse_strict_positive_int(value: Any, field_name: str, default: Optional[int] = None) -> Optional[int]:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        raise ValueError(f"Invalid {field_name}: {value!r} (must be a positive integer >= 1)")
    try:
        parsed = int(value)
    except (ValueError, TypeError) as exc:
        raise ValueError(f"Invalid {field_name}: {value!r} (must be a positive integer >= 1)") from exc
    if parsed < 1:
        raise ValueError(f"Invalid {field_name}: {value!r} (must be >= 1)")
    return parsed


def _custom_roles_map(prompts_config: Any) -> Dict[str, Any]:
    if prompts_config is None:
        return {}
    if isinstance(prompts_config, Mapping):
        raw = prompts_config.get("roles")
    else:
        raw = getattr(prompts_config, "roles", None)
    if not isinstance(raw, Mapping):
        return {}
    return {str(k).strip().lower(): v for k, v in raw.items() if str(k).strip()}


def _custom_domains_map(prompts_config: Any) -> Dict[str, str]:
    if prompts_config is None:
        return {}
    if isinstance(prompts_config, Mapping):
        raw = prompts_config.get("domains")
    else:
        raw = getattr(prompts_config, "domains", None)
    if not isinstance(raw, Mapping):
        return {}
    out: Dict[str, str] = {}
    for k, v in raw.items():
        key = str(k).strip().lower()
        text = str(v or "").strip()
        if key and text:
            out[key] = text
    return out


def _custom_tiers_map(prompts_config: Any) -> Dict[str, Dict[str, int]]:
    if prompts_config is None:
        return {}
    if isinstance(prompts_config, Mapping):
        raw = prompts_config.get("tiers")
    else:
        raw = getattr(prompts_config, "tiers", None)
    if not isinstance(raw, Mapping):
        return {}
    out: Dict[str, Dict[str, int]] = {}
    for k, v in raw.items():
        tk = str(k).strip().lower()
        if tk not in VALID_TIERS or not isinstance(v, Mapping):
            continue
        item: Dict[str, int] = {}
        if "max_cr_rounds" in v:
            item["max_cr_rounds"] = coerce_positive_int(v["max_cr_rounds"], TIER_DEFAULTS[tk]["max_cr_rounds"])
        if "nit_cap" in v:
            item["nit_cap"] = coerce_positive_int(v["nit_cap"], TIER_DEFAULTS[tk]["nit_cap"])
        if item:
            out[tk] = item
    return out


def _role_override_entry(role_key: str, custom_roles: Mapping[str, Any]) -> Tuple[str, str, str, bool]:
    """Extracts (mode, content, file_path, requires_write) from a custom role config entry."""
    raw = custom_roles.get(role_key)
    if raw is None and role_key == "review":
        raw = custom_roles.get("cr")
    if raw is None:
        return "", "", "", False
    if isinstance(raw, str):
        default_mode = "append" if role_key in VALID_BUILTIN_ROLES else "replace"
        return default_mode, raw.strip(), "", False
    if isinstance(raw, Mapping):
        mode = str(raw.get("mode") or ("append" if role_key in VALID_BUILTIN_ROLES else "replace")).strip().lower()
        if mode not in ("append", "replace"):
            mode = "append" if role_key in VALID_BUILTIN_ROLES else "replace"
        content = str(raw.get("content") or "").strip()
        file_path = str(raw.get("file") or "").strip()
        requires_write = bool(raw.get("requires_write", False))
        return mode, content, file_path, requires_write
    return "", "", "", False


def canonical_worker_role(role: str) -> str:
    """Maps compatible aliases (`cr` -> `review`) while preserving custom roles and empty string."""
    norm = str(role or "").strip().lower()
    if norm == "cr":
        return "review"
    return norm


def normalize_worker_role(
    role: Any,
    *,
    prompts_config: Any = None,
    strict: bool = False,
) -> str:
    """Normalizes worker role (`''` if omitted, built-in role, or registered custom role)."""
    raw = str(role or "").strip().lower()
    if not raw:
        return ""
    custom_roles = _custom_roles_map(prompts_config)
    canon = canonical_worker_role(raw)
    if raw in VALID_BUILTIN_ROLES or canon in VALID_BUILTIN_ROLES or raw in custom_roles or canon in custom_roles:
        return canon
    if strict:
        avail = sorted(set(VALID_BUILTIN_ROLES) | set(custom_roles.keys()))
        raise ValueError(f"Invalid worker_role `{role}`; valid roles: {', '.join(avail)}")
    return ""


def normalize_exec_mode(exec_mode: Any, *, strict: bool = False) -> str:
    """Normalizes execution mode (`''` if omitted, or `auto` | `read` | `write`)."""
    raw = str(exec_mode or "").strip().lower()
    if not raw:
        return ""
    if raw in VALID_EXEC_MODES:
        return raw
    if strict:
        raise ValueError(f"Invalid exec_mode `{exec_mode}`; valid modes: {', '.join(VALID_EXEC_MODES)}")
    return ""


def normalize_tier(tier: Any, *, default: str = "t1", strict: bool = False) -> str:
    """Normalizes governance tier to `t0` | `t1` | `t2`."""
    raw = str(tier or "").strip().lower()
    if not raw:
        return default if default in VALID_TIERS else "t1"
    if raw in VALID_TIERS:
        return raw
    if strict:
        raise ValueError(f"Invalid tier `{tier}`; valid tiers: {', '.join(VALID_TIERS)}")
    return default if default in VALID_TIERS else "t1"


def resolve_tier_policy(
    tier: str = "t1",
    *,
    max_cr_rounds: Optional[int] = None,
    nit_cap: Optional[int] = None,
    prompts_config: Any = None,
) -> Dict[str, int]:
    """Resolves effective `(max_cr_rounds, nit_cap)` for a tier, honoring config overrides."""
    t = normalize_tier(tier)
    base = dict(TIER_DEFAULTS[t])
    custom = _custom_tiers_map(prompts_config).get(t) or {}
    base.update(custom)
    eff_max_cr = base["max_cr_rounds"] if max_cr_rounds is None else coerce_positive_int(max_cr_rounds, base["max_cr_rounds"])
    eff_nit = base["nit_cap"] if nit_cap is None else coerce_positive_int(nit_cap, base["nit_cap"])
    return {"max_cr_rounds": eff_max_cr, "nit_cap": eff_nit}


def resolve_max_cr_rounds(
    tier: str = "t1",
    max_cr_rounds: Optional[int] = None,
    *,
    prompts_config: Any = None,
) -> int:
    return resolve_tier_policy(tier, max_cr_rounds=max_cr_rounds, prompts_config=prompts_config)["max_cr_rounds"]


def normalize_domains(
    domains: Any = None,
    *,
    prompts_config: Any = None,
    strict: bool = False,
) -> List[str]:
    """Normalizes domain micro-checklist names (accepts comma-separated string or iterable)."""
    if not domains:
        return []
    custom_domains = _custom_domains_map(prompts_config)
    available = set(DOMAIN_MICRO_CHECKLISTS.keys()) | set(custom_domains.keys())
    raw_items: Iterable[Any] = [domains] if isinstance(domains, str) else list(domains)
    out: List[str] = []
    for item in raw_items:
        for part in str(item or "").split(","):
            key = part.strip().lower()
            if not key:
                continue
            if key not in available and key in DOMAIN_ALIASES:
                key = DOMAIN_ALIASES[key]
            if key not in available:
                if strict:
                    raise ValueError(f"Invalid domain `{part.strip()}`; valid domains: {', '.join(sorted(available))}")
                continue
            if key not in out:
                out.append(key)
    return out


# ── Effective Execution Resolution & Security Enforcement ─────────────────────


def resolve_effective_execution(
    *,
    worker_role: str = "",
    exec_mode: str = "",
    tier: str = "",
    cr_round: Any = 1,
    max_cr_rounds: Any = None,
    domains: Any = None,
    session_scope: str = "owner",
    has_repo: bool = False,
    permission_mode: str = "",
    prompts_config: Any = None,
    strict: bool = True,
) -> Dict[str, Any]:
    """Validates and resolves role-based execution policy, enforcing `external_readonly` boundaries.

    Returns a structured dict containing:
      - `blocked`: bool (`True` if rejected by security boundary such as `external_readonly` write attempt)
      - `error`: str (machine-readable error code when `blocked=True`)
      - `worker_role`: canonical role (`""`, `"normal"`, `"research"`, `"coding"`, `"review"`, `"audit"`, or custom)
      - `exec_mode`: effective execution mode (`""`, `"read"`, `"write"`)
      - `strategy`: `"base_only"` | `"research"` | `"coding"` | `"review"` | `"audit"` | `"custom"`
      - `tier`: normalized tier (`"t0"` | `"t1"` | `"t2"`, or `""` when completely unconfigured base_only)
      - `cr_round`: int >= 1
      - `max_cr_rounds`: int >= 1
      - `nit_cap`: int >= 1
      - `domains`: List[str]
      - `force_read_only`: bool (True when permission_mode should be locked to `read_only`)
    """
    eff_scope = normalize_session_scope(session_scope)
    custom_roles = _custom_roles_map(prompts_config)

    norm_role = normalize_worker_role(worker_role, prompts_config=prompts_config, strict=strict)
    norm_mode = normalize_exec_mode(exec_mode, strict=strict)
    explicit_tier = str(tier or "").strip()
    norm_tier = normalize_tier(tier, default="t1", strict=strict) if explicit_tier else "t1"

    if strict:
        eff_cr_round = _parse_strict_positive_int(cr_round, "cr_round", default=1) or 1
        req_max_cr = _parse_strict_positive_int(max_cr_rounds, "max_cr_rounds", default=None)
    else:
        eff_cr_round = coerce_positive_int(cr_round, 1)
        req_max_cr = coerce_positive_int(max_cr_rounds, 0) or None

    policy = resolve_tier_policy(norm_tier, max_cr_rounds=req_max_cr, prompts_config=prompts_config)
    eff_max_cr = policy["max_cr_rounds"]
    eff_nit_cap = policy["nit_cap"]
    norm_domains = normalize_domains(domains, prompts_config=prompts_config, strict=strict)

    _, _, _, custom_requires_write = _role_override_entry(norm_role, custom_roles)

    # Hard security boundary: external_readonly MUST NEVER elevate into coding / write roles.
    if eff_scope == "external_readonly":
        if norm_role == "coding" or norm_mode == "write" or custom_requires_write:
            return {
                "blocked": True,
                "error": "readonly_scope_cannot_write",
                "session_scope": eff_scope,
                "worker_role": norm_role or "coding",
                "exec_mode": norm_mode or "write",
                "tier": norm_tier,
                "cr_round": eff_cr_round,
                "max_cr_rounds": eff_max_cr,
                "nit_cap": eff_nit_cap,
                "domains": norm_domains,
                "force_read_only": True,
            }

    # Read-only built-in roles MUST NOT run with explicit exec_mode="write".
    if norm_role in READONLY_ROLES and norm_mode == "write":
        if strict:
            raise ValueError(f"Role `{norm_role}` is read-only and cannot be combined with exec_mode=`write`")
        norm_mode = "read"

    # Coding role MUST NOT conflict with explicit exec_mode="read".
    if norm_role == "coding" and norm_mode == "read":
        if strict:
            raise ValueError("Role `coding` requires write capability and cannot be combined with exec_mode=`read`")
        norm_mode = "write"

    # Determine effective exec_mode and prompt routing strategy.
    perm_norm = str(permission_mode or "").strip().lower()
    if eff_scope == "external_readonly":
        eff_mode = "read"
    elif norm_role == "coding":
        eff_mode = "write"
    elif norm_role in READONLY_ROLES:
        eff_mode = "read"
    elif norm_mode in ("read", "write"):
        eff_mode = norm_mode
    elif norm_mode == "auto":
        eff_mode = "write" if (has_repo and perm_norm != "read_only") else "read"
    elif norm_role == "normal":
        eff_mode = "read"
    elif norm_role and norm_role in custom_roles:
        eff_mode = "write" if custom_requires_write else ("write" if (has_repo and perm_norm != "read_only") else "read")
    else:
        eff_mode = ""

    # Determine strategy (keeping 100% backward-compatible base_only when no role/mode/tier/domains specified).
    if norm_role in REVIEW_ROLES:
        strategy = "review"
    elif norm_role == "coding":
        strategy = "coding"
    elif norm_role == "research":
        strategy = "research"
    elif norm_role == "audit":
        strategy = "audit"
    elif norm_role and norm_role not in VALID_BUILTIN_ROLES:
        strategy = "custom"
    elif eff_mode == "write":
        strategy = "coding"
    elif eff_mode == "read" and (norm_role == "normal" or norm_mode == "read"):
        strategy = "research"
    else:
        strategy = "base_only"

    force_read_only = (
        eff_scope == "external_readonly"
        or norm_role in READONLY_ROLES
        or (norm_mode == "read")
    )

    return {
        "blocked": False,
        "error": "",
        "session_scope": eff_scope,
        "worker_role": norm_role,
        "exec_mode": eff_mode,
        "strategy": strategy,
        "tier": norm_tier if (strategy != "base_only" or explicit_tier) else "",
        "cr_round": eff_cr_round,
        "max_cr_rounds": eff_max_cr,
        "nit_cap": eff_nit_cap,
        "domains": norm_domains,
        "force_read_only": force_read_only,
    }


# ── Layered Prompt Composition ────────────────────────────────────────────────


def compose_role_prompt_section(
    *,
    worker_role: str = "",
    exec_mode: str = "",
    tier: str = "",
    cr_round: int = 1,
    max_cr_rounds: Optional[int] = None,
    domains: Optional[Sequence[str]] = None,
    base_ref: str = "",
    prior_review_summary: str = "",
    has_repo: bool = False,
    session_scope: str = "owner",
    permission_mode: str = "",
    prompts_config: Any = None,
    file_loader: Optional[Callable[[str], str]] = None,
) -> str:
    """Renders the orthogonal Role Policy + Tier + Review Context + Domain micro-checklists block.

    Returns an empty string when no role/mode/domains are requested (100% backward compatible).
    """
    resolved = resolve_effective_execution(
        worker_role=worker_role,
        exec_mode=exec_mode,
        tier=tier,
        cr_round=cr_round,
        max_cr_rounds=max_cr_rounds,
        domains=domains,
        session_scope=session_scope,
        has_repo=has_repo,
        permission_mode=permission_mode,
        prompts_config=prompts_config,
        strict=False,
    )
    if resolved["blocked"]:
        raise PermissionError(resolved["error"])

    strategy = resolved["strategy"]
    norm_role = resolved["worker_role"]
    eff_tier = resolved["tier"] or "t1"
    eff_cr_round = resolved["cr_round"]
    eff_max_cr = resolved["max_cr_rounds"]
    eff_nit_cap = resolved["nit_cap"]
    norm_domains = resolved["domains"]

    custom_roles = _custom_roles_map(prompts_config)
    custom_domains = _custom_domains_map(prompts_config)

    def _load_override_text(role_key: str) -> Tuple[str, str]:
        mode, content, file_path, _ = _role_override_entry(role_key, custom_roles)
        if not content and file_path and file_loader is not None:
            content = (file_loader(file_path) or "").strip()
        if content:
            content = (
                content.replace("{tier}", eff_tier.upper())
                .replace("{cr_round}", str(eff_cr_round))
                .replace("{max_cr_rounds}", str(eff_max_cr))
                .replace("{nit_cap}", str(eff_nit_cap))
            ).strip()
        return mode, content

    role_block = ""
    if strategy == "coding":
        role_block = (
            CODING_STANDARD_PROMPT.replace("{tier}", eff_tier.upper())
            .replace("{tier_rules}", CODING_TIER_RULES[eff_tier])
        ).strip()
        ov_mode, ov_text = _load_override_text("coding")
        if ov_text:
            role_block = ov_text if ov_mode == "replace" else f"{role_block}\n\n{ov_text}"
    elif strategy == "review":
        base_ref_label = str(base_ref or "").strip() or "merge-base"
        prior_text = str(prior_review_summary or "").strip()
        review_ctx = ""
        if eff_cr_round >= 2 and prior_text:
            review_ctx = (
                f"\n- **上轮阻塞项摘要（第 {eff_cr_round - 1} 轮）**：\n"
                f"  {prior_text[:1500]}"
            )
        elif eff_cr_round >= 2:
            review_ctx = f"\n- **复审收敛提示**：当前为第 {eff_cr_round} 轮复审，请仅核验上轮阻塞缺陷闭环与最新增量 diff。"
        gating = CR_TIER_GATING_RULES[eff_tier].replace("{nit_cap}", str(eff_nit_cap))
        role_block = (
            CR_ARCHITECT_PROMPT.replace("{tier}", eff_tier.upper())
            .replace("{cr_round}", str(eff_cr_round))
            .replace("{max_cr_rounds}", str(eff_max_cr))
            .replace("{nit_cap}", str(eff_nit_cap))
            .replace("{base_ref_label}", base_ref_label)
            .replace("{review_context_block}", review_ctx)
            .replace("{cr_tier_gating_rules}", gating)
        ).strip()
        ov_mode, ov_text = _load_override_text("review")
        if ov_text:
            role_block = ov_text if ov_mode == "replace" else f"{role_block}\n\n{ov_text}"
    elif strategy == "research":
        role_block = RESEARCH_POLICY_PROMPT.strip()
        ov_mode, ov_text = _load_override_text("research")
        if ov_text:
            role_block = ov_text if ov_mode == "replace" else f"{role_block}\n\n{ov_text}"
    elif strategy == "audit":
        role_block = AUDIT_POLICY_PROMPT.strip()
        ov_mode, ov_text = _load_override_text("audit")
        if ov_text:
            role_block = ov_text if ov_mode == "replace" else f"{role_block}\n\n{ov_text}"
    elif strategy == "custom":
        _, ov_text = _load_override_text(norm_role)
        if ov_text:
            role_block = (
                ov_text.replace("{tier}", eff_tier.upper())
                .replace("{cr_round}", str(eff_cr_round))
                .replace("{max_cr_rounds}", str(eff_max_cr))
                .replace("{nit_cap}", str(eff_nit_cap))
            ).strip()

    sections: List[str] = []
    if role_block:
        sections.append(role_block)

    if norm_domains:
        checklist_blocks: List[str] = []
        for dom in norm_domains:
            text = custom_domains.get(dom) or DOMAIN_MICRO_CHECKLISTS.get(dom, "")
            if text:
                checklist_blocks.append(text.strip())
        if checklist_blocks:
            sections.append(
                f"## 专项核验微清单（按需挂载：{', '.join(norm_domains)}）\n\n"
                + "\n\n".join(checklist_blocks)
            )

    return "\n\n".join(sections).strip()


def render_worker_system_prompt(
    base_prompt: str,
    *,
    worker_role: str = "",
    exec_mode: str = "",
    tier: str = "",
    cr_round: int = 1,
    max_cr_rounds: Optional[int] = None,
    domains: Optional[Sequence[str]] = None,
    base_ref: str = "",
    prior_review_summary: str = "",
    has_repo: bool = False,
    session_scope: str = "owner",
    permission_mode: str = "",
    prompts_config: Any = None,
    file_loader: Optional[Callable[[str], str]] = None,
) -> str:
    """Combines the immutable base prompt with the dynamically routed role prompt section."""
    role_section = compose_role_prompt_section(
        worker_role=worker_role,
        exec_mode=exec_mode,
        tier=tier,
        cr_round=cr_round,
        max_cr_rounds=max_cr_rounds,
        domains=domains,
        base_ref=base_ref,
        prior_review_summary=prior_review_summary,
        has_repo=has_repo,
        session_scope=session_scope,
        permission_mode=permission_mode,
        prompts_config=prompts_config,
        file_loader=file_loader,
    )
    if not role_section:
        return base_prompt
    return f"{base_prompt.rstrip()}\n\n{role_section}\n"


# ── CR Verdict Parser & Callback Guidance ─────────────────────────────────────


def _normalize_verdict_token(raw_token: str) -> str:
    tok = re.sub(r"[\s_\-]+", "_", str(raw_token or "").strip().upper())
    if tok in ("LGTM", "LGTM_WITH_NITS", "REQUEST_CHANGES"):
        return tok
    return "UNKNOWN"


def _extract_verdict_counts(text: str) -> Tuple[Optional[int], Optional[int], Optional[int]]:
    if not text:
        return None, None, None
    m_blk = re.search(r"(?:阻塞项|阻塞缺陷|BLOCKING|P0/P1)\s*[:：=]?\s*(\d+)", text, re.IGNORECASE)
    m_nit = re.search(r"(?:非阻塞\s*Nit|Nits|Nit)\s*[:：=]?\s*(\d+)", text, re.IGNORECASE)
    m_pre = re.search(r"(?:Pre-existing|存量问题)\s*[:：=]?\s*(\d+)", text, re.IGNORECASE)
    return (
        int(m_blk.group(1)) if m_blk else None,
        int(m_nit.group(1)) if m_nit else None,
        int(m_pre.group(1)) if m_pre else None,
    )


def parse_cr_verdict(report_text: str) -> Dict[str, Any]:
    """Parses tri-state CR verdict (`LGTM` / `LGTM_WITH_NITS` / `REQUEST_CHANGES` / `UNKNOWN`) and counts.

    - Supports Markdown headings, bold/code spans, emojis, Chinese/English colons, spaces/hyphens.
    - Prefers explicit verdict headings over generic prose to avoid false matches on rule text.
    - Never raises; safely returns `UNKNOWN` when absent.
    """
    empty: Dict[str, Any] = {
        "verdict": "UNKNOWN",
        "blocking_count": None,
        "nit_count": None,
        "pre_existing_count": None,
        "raw_line": "",
    }
    if not report_text or not isinstance(report_text, str):
        return empty

    verdict_token_pat = r"(LGTM[\s_\-]+WITH[\s_\-]+NITS|REQUEST[\s_\-]+CHANGES|LGTM)"
    strict_labeled_re = re.compile(
        r"(?:最终裁决|审查裁决|审查结论|最终结论|裁决结果|Verdict|Conclusion)\s*[*`\]）】]*\s*[:：][^\w\n]{0,12}"
        + verdict_token_pat
        + r"\b",
        re.IGNORECASE,
    )
    loose_labeled_re = re.compile(
        r"裁决\s*[*`\]）】]*\s*[:：][^\w\n]{0,12}"
        + verdict_token_pat
        + r"\b",
        re.IGNORECASE,
    )
    standalone_re = re.compile(
        r"^\s*(?:#{1,6}\s*)?(?:[-*]\s*)?(?:\d+\.\s*)?[^\w\n]{0,12}"
        + verdict_token_pat
        + r"[*`\]\)）\s]*(?:[（(].*)?$",
        re.IGNORECASE,
    )

    lines = report_text.splitlines()
    matched_verdict = "UNKNOWN"
    matched_line = ""

    # Priority 1a: explicit heading label
    for ln in lines:
        m = strict_labeled_re.search(ln)
        if m:
            matched_verdict = _normalize_verdict_token(m.group(1))
            matched_line = ln.strip()
            break

    # Priority 1b: fallback generic label
    if matched_verdict == "UNKNOWN":
        for ln in lines:
            m = loose_labeled_re.search(ln)
            if m:
                matched_verdict = _normalize_verdict_token(m.group(1))
                matched_line = ln.strip()
                break

    # Priority 2: standalone verdict line
    if matched_verdict == "UNKNOWN":
        for ln in lines:
            m = standalone_re.match(ln)
            if m:
                matched_verdict = _normalize_verdict_token(m.group(1))
                matched_line = ln.strip()
                break

    b_cnt, n_cnt, p_cnt = _extract_verdict_counts(matched_line)
    if b_cnt is None or n_cnt is None or p_cnt is None:
        fb, fn, fp = _extract_verdict_counts(report_text)
        if b_cnt is None:
            b_cnt = fb
        if n_cnt is None:
            n_cnt = fn
        if p_cnt is None:
            p_cnt = fp

    return {
        "verdict": matched_verdict,
        "blocking_count": b_cnt,
        "nit_count": n_cnt,
        "pre_existing_count": p_cnt,
        "raw_line": matched_line,
    }


def format_cr_verdict_callback_guidance(
    verdict_info: Optional[Mapping[str, Any]],
    *,
    tier: str = "t1",
    cr_round: int = 1,
    max_cr_rounds: Optional[int] = None,
    prompts_config: Any = None,
) -> str:
    """Formats structured stop-rule guidance for Coordinator callbacks upon CR worker completion."""
    v = str((verdict_info or {}).get("verdict") or "UNKNOWN")
    tier_u = normalize_tier(tier).upper()
    r = max(1, coerce_positive_int(cr_round, 1))
    m = resolve_max_cr_rounds(tier, max_cr_rounds, prompts_config=prompts_config)
    blk = (verdict_info or {}).get("blocking_count")
    nit = (verdict_info or {}).get("nit_count")
    cnt_parts: List[str] = []
    if blk is not None:
        cnt_parts.append(f"阻塞项 {blk}")
    if nit is not None:
        cnt_parts.append(f"Nit {nit}")
    cnt_hint = f"（{' / '.join(cnt_parts)}）" if cnt_parts else ""

    if v == "LGTM":
        return f"【CR 裁决：`LGTM`{cnt_hint} · {tier_u} 第 {r}/{m} 轮】0 阻塞项，可直接推进下一环交付或回报负责人。"
    if v == "LGTM_WITH_NITS":
        return (
            f"【CR 裁决：`LGTM_WITH_NITS`{cnt_hint} · {tier_u} 第 {r}/{m} 轮】0 阻塞项，仅含非阻塞 Nit。"
            "请直接推进交付，严禁因 Nit 新开返工轮或补跑 CR！"
        )
    if v == "REQUEST_CHANGES":
        if r >= m:
            return (
                f"【CR 裁决：`REQUEST_CHANGES`{cnt_hint} · 已达 {tier_u} 最大轮次 {r}/{m}】"
                "触发分级止停熔断！严禁继续自动开启新一轮 CR，请通过 Fulcrum L2 DecisionCenter 交负责人拍板。"
            )
        return (
            f"【CR 裁决：`REQUEST_CHANGES`{cnt_hint} · {tier_u} 第 {r}/{m} 轮】"
            f"请派编码 Worker 定向修复阻塞项，完成后再发起第 {r + 1}/{m} 轮复审（传 `cr_round={r + 1}`, `tier='{tier_u.lower()}'`）。"
        )
    return f"【CR 裁决：`UNKNOWN` · {tier_u} 第 {r}/{m} 轮】未识别到标准裁决行，请核对下方 CR 报告结论后决策。"
