# MeterGW — AI Coding Agent 协作与工程规范

> 本文档为 AI 编程助手（Claude Code / Codex / DeepSeek Harness 等）在 MeterGW 仓库中的**最高执行准则**。
> 完整架构细节请先阅读同目录下的 `DESIGN.md`。任何代码改动都不得违背本文档中的**核心不变量**与**分阶段交付原则**。

---

## 1. 项目定位与极简边界

**MeterGW** 是一个面向多租户的 OpenAI 兼容 LLM 服务网关与配额计费平台，核心目标是落地高并发后端工程实践，并通过 6 组可复现实验产出量化结论。

### 明确禁止（防需求蔓延）
- **禁止**引入第三方支付网关、复杂多级组织/RBAC 权限树、Prompt 市场、多语言国际化（i18n）。
- **禁止**在未完成当前阶段验收前，跨阶段提前生成大量样板代码或前端页面。
- **禁止**为了“跑通演示”而降级或绕过核心并发控制（例如用内存 Map 替代 Redis Lua 预扣、用 `OFFSET` 替代游标分页、省略背压处理）。

---

## 2. 技术栈与约定目录结构

- **后端（控制面 + 数据面）**：Node.js (20+) + TypeScript + Fastify + `undici` + Prisma + `ioredis` + `prom-client`
- **前端（控制台）**：React + TypeScript + Vite + Tailwind CSS + shadcn/ui + TanStack Query
- **存储与基建**：MySQL 8.4、Redis 7、Docker Compose
- **压测与验证**：`autocannon` + Node.js 自定义故障注入/并发校验脚本

仓库结构（pnpm workspace）：

```text
MeterGW/
├── AGENT.md                  # 本文件
├── DESIGN.md                 # 架构与失败路径设计文档
├── docker-compose.yml        # MySQL 8.4 + Redis 7
├── apps/
│   ├── server/               # Fastify Gateway (数据面) + Admin API (控制面) + Worker
│   │   ├── prisma/           # schema.prisma & seed.ts
│   │   └── src/
│   │       ├── config/       # 环境变量与分层超时配置
│   │       ├── infra/        # mysql(prisma), redis, logger(pino), metrics
│   │       ├── lua/          # Redis Lua 脚本（限流+原子预扣、超时退回）
│   │       ├── gateway/      # 鉴权缓存、undici 代理、SSE 背压、熔断器
│   │       ├── billing/      # stream:billing Worker、事务结算、超时巡检
│   │       ├── admin/        # JWT 双 Token、Key 管理、账单/日志游标查询
│   │       └── mock-llm/     # 可控 Mock 上游（独立进程运行，避免压测与网关争抢事件循环）
│   └── web/                  # React 控制台（Key 管理、看板、SSE Playground）
└── scripts/
    └── bench/                # 5 组可复现量化实验脚本与基线对照工具
```

---

## 3. 不可违背的架构红线（Hard Invariants）

在编写或重构任何代码时，必须严格遵守以下不变量：

### 3.1 资金与计费安全
1. **整数微元与单价快照**：所有金额、余额与模型单价（`input_price_micros_per_1k` / `output_price_micros_per_1k`）在 MySQL（`BIGINT`）、Redis 和 TypeScript（`bigint`）中统一使用**微元**（`1 元 = 1,000,000 微元`），计费公式采用纯 `bigint` 向上取整（`(tokens * price + 999n) / 1000n`），**严禁使用浮点数**；请求预扣时锁定当次模型单价快照（中途改价不影响在途结算）；HTTP JSON 序列化输出 `bigint` 时统一转为字符串，禁止直接交由原生 `JSON.stringify` 抛错。
2. **计费 Fail-Closed**：Redis 不可用或 Lua 执行异常时，数据面必须直接返回 `503 Service Unavailable`，**绝不允许放行无计量请求**。
3. **Lua 严格顺序与 Cluster Hash Tag**：所有同租户参与同一次 Lua 原子执行的 Key 必须统一携带 Redis Cluster Hash Tag **`{t:<tenantId>}`**（防止 `CROSSSLOT`）。单次原子脚本必须严格按以下顺序执行：
   `1. 校验 Key 级与 Tenant 级两级 RPM/TPM 滑动窗口 → 2. 校验并原子预扣余额 → 3. 写入 reserve:{t:<tenantId>}:{reqId} 与 reserve:pending:{t:<tenantId>}`
   触发限流时返回 `429` + `Retry-After`，**不得产生预扣记录**；分布式锁释放必须通过 Lua 校验 `ownerToken` 防误删。
4. **上下文与预扣上限兜底**：进入限流与预扣前必须先校验 `models.context_window_tokens` 与 `capabilities`（超上下文窗口或非法 `reasoning_effort` 等参数直接 `400` Fail-Fast）；请求未传 `max_tokens` 时，网关按 `models.max_output_tokens`（默认 `4096`）作为预扣上限估算。
5. **Exactly-Once 结算与防重复退差**：`stream:billing` 必须使用 Redis Stream Consumer Group（`XREADGROUP`）并严格按序执行两道幂等闸门：① 先提交 MySQL 事务（`ledger_entries` 凭 `UNIQUE(request_id)` 判重 + 更新租户余额）；② 仅首次落库成功时，执行 Redis 结算 Lua（先校验 `EXISTS reserve:{t:<tenantId>}:{reqId}` 存在才退/扣差额并清理预扣单，防崩溃重放重复退钱）；③ 最后 `XACK`。未 ACK 消息通过 `XAUTOCLAIM` 接管，连续失败 5 次转入死信流 `stream:billing:dlq` 并递增 Prometheus 指标；巡检任务通过 `reserve:active_tenants` 精准扫描而非全库 `SCAN`。

### 3.2 流式代理（SSE）与容错语义
1. **响应协议不可逆**：一旦向客户端写出 HTTP `200` 及首个 SSE chunk，**严禁重试或切换备用上游**；若上游中途断流，必须写入标准 SSE error 事件（携带 `request_id`）后结束响应，并全额 `RELEASED` 退回预扣。
2. **客户端断连即时止损**：监听 `res.on('close')` 且 `!res.writableEnded`，立即触发 `AbortController.abort()` 切断上游 `undici` 请求；按已转发给客户端的累计 token 结算，**不计入**上游熔断失败。
3. **背压防 OOM**：每次转发 SSE chunk 必须检查 `res.write()` 返回值；返回 `false` 时立即暂停上游流读取并启动 `BACKPRESSURE_TIMEOUT_MS`（10s）计时器，`drain` 后恢复，超时强制 `res.destroy()` + 中止上游（不计入熔断失败）。
4. **熔断器隔离与会话亲和路由**：仅上游连接失败、TTFT 超时、429/5xx、流中途报错计入熔断失败；客户端 4xx、客户端主动断连、慢客户端背压超时**均不计入**熔断失败。多上游选路必须支持基于 `X-Session-Id`（缺省取 system prompt 前缀哈希）的 **Rendezvous Hash 会话亲和路由**以保上游 KV Cache 命中，仅在首选节点熔断 `OPEN` 时顺延漂移到次优健康节点。

### 3.3 缓存、鉴权与前后端安全
1. **无 L1 鉴权缓存**：API Key 仅使用 Redis 缓存（`auth:key:{sha256}`），**禁止在 Node.js 进程内存中做 L1 缓存**，避免多实例吊销不一致；入口先校验 `mgw_` 前缀格式，非法直接 `401`；空值缓存 `"NULL"` 30s；回源使用进程内 Singleflight 防击穿；TTL 加 `0–60s` 随机抖动防雪崩。
2. **JWT 双 Token 防重放**：Refresh Token 托管在 Redis `jwt:rt:{jti}`，刷新采用一次性 Rotation（删旧签新）；收到已失效的 `jti` 直接 `401` 并打安全告警日志。
3. **前端关键约束**：
   - Token 过期并发请求时，前端 HTTP 客户端**必须实现 Promise Singleflight 锁**，避免并发触发多次 `/refresh` 误伤后端重放检测。
   - SSE Playground **必须使用 `fetch` + `ReadableStream` + `AbortController`**，禁止使用原生 `EventSource`（需携带 `Authorization` 头与 POST body）。
4. **优雅停机（SIGTERM）**：严格按序执行：`/health` 返 `503` 摘流 → `app.close()` 拒新连接 → 等待在途 SSE（上限 15s）→ 超时强制中止并投递结算 → 等待 Worker 当前批次落库并 `XACK` → 关闭 DB/Redis 连接。

---

## 4. 分阶段推进路线（Vertical Slices）

每次只推进**一个阶段**，完成该阶段的验收测试并由人类开发者确认后，再进入下一阶段。

- **阶段 1：基础设施 + Mock LLM + Baseline 对照**
  - 完成 `docker-compose.yml`、Prisma 6 张核心表（含 `models` 定价与路由表）与索引（严格对齐 `DESIGN.md` 第三章）、种子脚本。
  - 实现可控 Mock LLM（独立进程运行，支持 SSE 流式吐字、自定义 TTFT/chunk 间隔、`x-mock-fail: 500`、中途断流模拟）。
  - 实现朴素 Baseline 模式（支持环境变量切换：直连 MySQL 鉴权 + 同步写日志），产出 `scripts/bench/exp1-throughput.ts` 并跑通 Baseline 数据。
- **阶段 2：数据面热路径 + 异步结算与补偿**
  - 实现 API Key / Model 路由 Redis 缓存（穿透/击穿/雪崩/主动失效）。
  - 实现 Redis Lua 原子限流（支持 ZSet 滑动日志基线与 O(1) 加权滑动窗口计数器切换）+ 预扣 + `reserve:pending` 记录。
  - 实现 `stream:billing` Consumer Group Worker、MySQL 事务幂等结算、DLQ 与 30s 超时预扣补偿巡检。
  - 验收：复跑**实验 1**（对比 Baseline）、**实验 2**（`scripts/bench/exp2-concurrency-billing.ts`：余额仅够 10 次、200 并发压测 + Worker `kill -9` 恢复验证）与**实验 6**（`scripts/bench/exp6-ratelimit-evolution.ts`：ZSet 滑动日志 vs 加权窗口内存与 P99 对照）。
- **阶段 3：SSE 代理硬核能力 + 熔断 + 优雅停机**
  - 升级为 `undici` Keep-Alive 连接池 + 分层超时（连接 / TTFT / 流式空闲）。
  - 实现 SSE 背压控制、`AbortController` 断连取消、主备熔断器状态机（`CLOSED/OPEN/HALF_OPEN`）、优雅停机与 `/metrics` 指标。
  - 验收：跑通**实验 3**（`scripts/bench/exp3-backpressure-oom.ts`：50 慢客户端内存曲线对比）与**实验 5**（`scripts/bench/exp5-circuit-breaker-abort.ts`：故障切 Backup + 客户端断连毫秒级中止）。
- **阶段 4：深分页调优 + 控制面 API + 极简 React 控制台**
  - 实现 `scripts/bench/exp4-deep-pagination.ts`（灌入 50 万行 `request_logs`，输出 `OFFSET 400000` vs `(created_at, id)` 游标分页耗时及 `EXPLAIN` 结果）。
  - 实现控制面 Admin API（JWT 双 Token 轮换与主动吊销、Key 管理、余额查看、用量统计）。
  - 实现 React 控制台（含前端刷新 Singleflight 锁、Key 管理、日志游标翻页、用量看板、SSE Playground）。
- **阶段 5：可复现实验归档与文档收敛**
  - 整理 `scripts/bench/` 一键复现入口，补充 `README.md` 架构图与真实压测结论。

---

## 5. AI 协作工作流约定（极其重要）

为了保证开发者能够真正掌控核心代码与底层认知，AI 在本仓库工作时必须遵守以下互动规则：

1. **小步快跑**：每次改动聚焦单一子模块（单次改动尽量控制在 1–3 个核心文件内），严禁一次性生成整个项目。
2. **核心热路径强制解释与边界自查**：
   每当编写或修改以下 4 类核心代码时，**除了给出代码，必须在回复末尾主动列出**：
   - `apps/server/src/lua/*`（Lua 原子脚本）
   - `apps/server/src/gateway/*`（SSE 背压、断连取消、熔断器）
   - `apps/server/src/billing/*`（Stream Consumer Group、事务结算、补偿巡检）
   - `apps/web/src/lib/*`（JWT Singleflight 刷新锁、SSE 流式解析）
   > **必答项**：① 这段代码在并发竞争或进程突然崩溃时，最容易出问题的 2–3 个边界场景是什么？② 我应该如何写一个复现命令或测试脚本，亲手验证它不会出 Bug？
3. **结构化日志与全链路追踪**：所有数据面日志统一使用 Pino JSON 格式，必须携带 `requestId`、`tenantId`、`upstream` 等关键字段，便于实验排查。
4. **先测后改，拒绝猜测**：定位性能或并发问题时，优先编写复现脚本、采集 `EXPLAIN` / `process.memoryUsage()` / `/metrics` 真实数据，再基于证据修改代码。
