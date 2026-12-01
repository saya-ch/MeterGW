# MeterGW 产品与架构设计文档

> 核心原则：**不做功能堆砌，只围绕真实 LLM 网关场景，系统落地高并发后端核心工程知识，并产出可复现的量化实验结论。**

---

## 一、产品设计（极简边界）

### 1.1 产品定位
**MeterGW** 是一个面向多租户的 OpenAI 兼容 LLM 服务网关与配额计费平台，解决团队接入大模型时的**统一鉴权、流量与成本控制、上游高可用容灾、流式计费对账与可观测性**问题。

### 1.2 核心功能范围（只做 4 个闭环）
1. **控制台认证**：用户登录、Access/Refresh 双 Token 刷新、登出主动吊销。
2. **API Key 与配额管理**：创建 Key（明文仅展示一次）、配置 RPM/TPM 限流阈值、查看租户余额、一键吊销 Key。
3. **LLM 流式代理与计费（数据面）**：兼容 `/v1/chat/completions`（流式 SSE 与非流式），支持主备上游故障切换、并发余额预扣、流式结束后按真实 `usage` 多退少补结算。
4. **用量观测与调试台**：按时间/Key 游标翻页查看调用日志与计费流水、用量趋势图表、在线 SSE Playground、`/metrics` Prometheus 指标。

### 1.3 明确不做（防需求蔓延）
- 不接真实第三方支付（余额通过管理员充值接口/种子脚本初始化）。
- 不做复杂多级组织/RBAC 权限树（聚焦单用户-租户映射与 Key 级隔离）。
- 不做 Prompt 模板市场、多语言切换等纯前端展示功能。

---

## 二、总体系统架构（数据面与控制面分离）

```mermaid
flowchart LR
  subgraph ControlPlane["控制面（低频管理）"]
    Web["React 控制台\n(TS + Tailwind + shadcn/ui + TanStack Query)"]
    AdminAPI["Fastify Admin API\n(JWT 双 Token + 主动失效缓存)"]
  end

  subgraph DataPlane["数据面（高并发热路径）"]
    Client["业务调用方 / SDK"]
    GW["Fastify Gateway\n(Keep-Alive + SSE 背压 + AbortController)"]
    CB["熔断器 + 主备 Fallback"]
    Worker["异步结算 & 日志批量 Worker"]
  end

  subgraph Storage["存储与基础设施"]
    Redis["Redis 7\n(Key 缓存 / Lua 限流&预扣 / 队列 / RT 托管)"]
    MySQL["MySQL 8.4\n(账本事务 / 复合索引 / 游标分页)"]
  end

  subgraph Upstream["上游模型池"]
    Primary["Primary LLM (Mock / Real)"]
    Backup["Backup LLM (Mock / Real)"]
  end

  Web --> AdminAPI
  AdminAPI --> MySQL
  AdminAPI -. "吊销/改配额主动 DEL" .-> Redis

  Client -->|"POST /v1/chat/completions"| GW
  GW -->|"1. Key 缓存鉴权\n2. Lua 限流 & 原子预扣"| Redis
  GW --> CB
  CB --> Primary
  CB -. "5xx/超时熔断切换" .-> Backup
  GW -->|"3. 异步投递用量事件"| Redis
  Redis --> Worker
  Worker -->|"4. 事务多退少补 & 批量落库"| MySQL
```

### 关键请求生命周期（数据面）
1. **接入与追踪**：生成/透传 `X-Request-Id`，贯穿结构化日志、上游请求、异步队列与 MySQL 账本。
2. **缓存鉴权与能力校验（Fail-Fast）**：对 `Authorization: Bearer <key>` 计算 SHA-256，先查 Redis `auth:key:{hash}`；未命中回源 MySQL 并回填缓存（随机 TTL 防雪崩；非法 Key 缓存短时 `NULL` 防穿透；并发回源加轻量互斥防击穿）。随后查询 `route:model:{modelName}`，在进入限流与预扣前完成**硬边界与能力 Fail-Fast 校验**：若 `estimated_prompt_tokens + max_tokens > context_window_tokens` 或客户端传入了模型 `capabilities` 不支持的参数（如非法 `reasoning_effort` 档位），直接返回 `400`，不消耗限流配额与上游连接。
3. **原子限流与预扣**：执行 Redis Lua 脚本，在单次原子操作内校验 RPM/TPM 滑动窗口，并按 `max_tokens` 预估额度扣减租户可用余额（防并发透支），记录 `RESERVED` 状态。
4. **流式代理、亲和路由与容错**：读取 `X-Session-Id`（缺省时对首条 system prompt 前缀哈希），在健康上游集合中采用 **Rendezvous Hash（最高随机权重一致性哈希）** 稳定路由到同一上游节点，最大化上游 **Prefix KV Cache / Prompt Cache** 命中率；通过 `undici` Keep-Alive 连接池（上游支持时启用 HTTP/2 多路复用）请求上游，区分连接超时、TTFT 首字超时与流式空闲超时；首选节点熔断（`OPEN`）时自动顺延漂移到次优健康节点。
5. **背压与断连保护**：向客户端转发 SSE chunk 时检查 `res.write()` 返回值，触发背压时暂停上游流读取等待 `drain`；客户端提前断连时触发 `AbortController.abort()` 立即中止上游生成并按已产出 Token 结算。
6. **异步结算与补偿**：兼容上游返回的 `prompt_tokens_details.cached_tokens` 折价计费，将 `{ requestId, tenantId, reservedMicros, actualMicros, status }` 写入 Redis 异步队列，Worker 批量消费并在 MySQL 事务中以 `request_id` 唯一索引保障 Exactly-Once 多退少补；后台巡检任务定期回收超时未结算的 `RESERVED` 预扣单。
7. **无状态水平扩展**：数据面不保留进程内鉴权/余额状态（全外置 Redis + MySQL），单实例扛千级并发 SSE，前置负载均衡水平扩展多实例即可线性突破万级并发。

---

## 三、数据模型与索引设计

### 3.1 MySQL 核心表（6 张表，金额统一用整数微元 `BIGINT`，杜绝浮点精度误差）

1. **`users`**
   - `id`, `email` (UNIQUE), `password_hash`, `tenant_id`, `created_at`
2. **`tenants`**
   - `id`, `name`, `balance_micros` (`BIGINT`, 1 元 = 1,000,000 微元), `rpm_limit` (`INT`), `tpm_limit` (`INT`), `version` (乐观锁版本号), `updated_at`
3. **`api_keys`**
   - `id`, `tenant_id`, `name`, `key_prefix` (前 8 位明文便于展示), `key_hash` (UNIQUE, SHA-256), `status` (`ACTIVE`/`REVOKED`), `rpm_limit`, `tpm_limit`, `created_at`
   - 索引：`UNIQUE(key_hash)`, `INDEX(tenant_id, status)`
4. **`models`**（模型定价、能力与多上游路由）
   - `id`, `name` (UNIQUE, 如 `mock-gpt-4o-mini` / `deepseek-chat`), `upstreams` (`JSON` 有序上游节点列表，供 Rendezvous Hash 亲和路由与熔断漂移), `context_window_tokens` (`INT`, 最大上下文窗口), `max_output_tokens` (`INT`, 最大输出上限，默认 `4096`), `capabilities` (`JSON`, 如 `{ streaming, tools, vision, prompt_cache, reasoning: { supported, efforts } }`), `input_price_micros_per_1k` (`BIGINT`), `cached_input_price_micros_per_1k` (`BIGINT`, Prompt Cache 命中输入单价), `output_price_micros_per_1k` (`BIGINT`), `status` (`ACTIVE`/`DISABLED`), `updated_at`
   - 索引：`UNIQUE(name)`
   - 参数分层原则：硬边界与计费字段用强类型列；易变的模型能力矩阵（含思考档位）存 `capabilities JSON`（避免频繁 `ALTER TABLE`）；常规推理参数（`temperature`、`top_p`、`stop` 等）仅做范围校验后白名单透传。
5. **`ledger_entries`**（不可变计费账本）
   - `id`, `request_id` (UNIQUE, 幂等键), `tenant_id`, `api_key_id`, `model`, `status` (`RESERVED`/`SETTLED`/`RELEASED`), `reserved_micros`, `actual_micros`, `prompt_tokens`, `cached_prompt_tokens`, `completion_tokens`, `reasoning_tokens`, `created_at`, `settled_at`
   - 索引：`UNIQUE(request_id)`, `INDEX(status, created_at)`（支撑超时预扣补偿扫描）
6. **`request_logs`**（调用明细与分析）
   - `id`, `request_id`, `tenant_id`, `api_key_id`, `model`, `upstream`, `http_status`, `ttft_ms`, `latency_ms`, `total_tokens`, `cached_prompt_tokens`, `reasoning_tokens`, `cost_micros`, `created_at`
   - 索引：**`INDEX(tenant_id, created_at DESC, id DESC)`**（专门支撑无回表深分页的游标分页与时间区间查询）

**纯 `bigint` 向上取整计费公式（零浮点，支持 Prompt Cache 折价）**：
- `uncachedPrompt = max(0n, promptTokens - cachedPromptTokens)`
- `cost_micros = (uncachedPrompt * inputPrice + 999n) / 1000n + (cachedPromptTokens * cachedInputPrice + 999n) / 1000n + (completionTokens * outputPrice + 999n) / 1000n`
- **在途单价快照**：请求预扣时即锁定本次请求的输入/缓存输入/输出单价并随 `reserve:{reqId}` 传递，管理员中途改价不影响已在途请求结算。

### 3.2 Redis Key 设计（原生兼容 Redis Cluster）

> **Cluster 分片防坑（Hash Tag）**：Redis Cluster 中单次 Lua 脚本操作的多 Key 必须落入同一个 Hash Slot（16384 槽），否则触发 `CROSSSLOT`。凡同租户参与同一次 Lua 原子执行的 Key 统一携带 Hash Tag **`{t:<tenantId>}`**，确保单机开发与未来迁移 Redis Cluster 代码零改动。

| Key 格式 | 结构 | TTL | 用途与一致性策略 |
| --- | --- | --- | --- |
| `auth:key:{keyHash}` | String (JSON / `"NULL"`) | 300s + 随机 0–60s（空值 30s） | Key 鉴权缓存；吊销/改配额时更新 DB 后主动 `DEL` |
| `route:model:{modelName}` | String (JSON / `"NULL"`) | 300s + 随机 0–60s（空值 30s） | 模型定价、能力与多上游路由缓存；改价/下线时更新 DB 后主动 `DEL` |
| `quota:{t:<tenantId>}` | String (整数微元) | 持久化 + DB 对账 | Lua 原子预扣与退回；余额充值时同步更新 |
| `rl:{rpm\|tpm}:tenant:{t:<tenantId>}` | ZSet（基线）→ 双桶 Counter（演进） | 65s / 130s | Tenant 级滑动窗口限流（防多 Key 绕过） |
| `rl:{rpm\|tpm}:key:{t:<tenantId>}:{keyId}` | ZSet（基线）→ 双桶 Counter（演进） | 65s / 130s | Key 级滑动窗口限流（隔离单业务爆炸半径），与同租户 Key 共享 `{t:<tenantId>}` Slot |
| `reserve:{t:<tenantId>}:{reqId}` | Hash | 180s | 记录单笔预扣金额与单价快照，供结算/超时退回 |
| `reserve:pending:{t:<tenantId>}` | ZSet | 持久 | 按过期时间戳记录待结算预扣单，支撑崩溃补偿巡检 |
| `reserve:active_tenants` | Set | 持久 | 登记存在未结算预扣单的 `tenantId`（预扣后独立 `SADD`，不进租户 Lua 防跨槽），供巡检精准遍历而非全库 `SCAN` |
| `lock:quota:{t:<tenantId>}` / `lock:reconcile` | String (`ownerToken`) | 3s / 25s | 分布式锁（`SET NX PX` + Lua 校验 `ownerToken` 释放防误删），仅作防惊群/防重复巡检，资金正确性由 MySQL 唯一索引与事务兜底 |
| `jwt:rt:{jti}` | String (`userId`) | 7d | Refresh Token 托管，登出或轮换即 `DEL` 主动吊销 |
| `stream:billing` | Stream | 消费后修剪 | 异步计费结算与日志批量落库削峰 |

---

## 四、关键失败路径、不变量与恢复设计（Failure Modes & Recovery）

> 设计文档的核心价值不在 Happy Path，而在**任意环节崩溃、超时、乱序、并发竞争时，系统是否仍满足核心不变量**。

### 4.1 核心不变量（Invariants）
1. **资金安全**：正常路径下租户可用余额不得被并发刷穿；同一 `request_id` 最多结算一次（Exactly-Once）。
2. **计费 Fail-Closed**：计费与限流核心依赖 Redis 不可用时，数据面直接返回 `503`，**绝不放行无计量请求**。
3. **响应协议正确**：一旦向客户端写出 HTTP `200` 及首个 SSE chunk，**禁止再重试或切换上游**，只能通过 SSE 错误事件体面终止。

### 4.2 计费与预扣失败路径（Redis ↔ Worker ↔ MySQL）

```mermaid
stateDiagram-v2
  [*] --> RESERVED: Lua 原子预扣成功\n写 reserve:{reqId} + reserve:pending
  RESERVED --> SETTLED: 正常结束/客户端断连\nWorker 事务结算多退少补 + XACK
  RESERVED --> RELEASED: 上游报错/流中途中断/超时巡检\nLua 原子退回预扣 + 落账本
  SETTLED --> [*]
  RELEASED --> [*]
```

| 失败场景 | 风险 | 精确处理与恢复机制 |
| --- | --- | --- |
| **F1. Lua 预扣成功，但发上游前或流式中 Gateway 崩溃** | Redis 已扣款，但 `stream:billing` 无结算事件，预扣额度永久冻死 | Lua 预扣脚本内**同一次原子执行**：`DECRBY quota` + `HSET reserve:{t:id}:{reqId}` + `ZADD reserve:pending:{t:id} <expireAt> <reqId>`（默认 120s 过期），随后独立 `SADD reserve:active_tenants <tenantId>`。后台补偿巡检每 30s 通过 `SMEMBERS reserve:active_tenants` 精准扫描到期项：查 MySQL `ledger_entries` 若不存在，则执行原子 Lua（先校验 `EXISTS reserve:{t:id}:{reqId}`）退回 Redis 余额、清理预扣记录并在 MySQL 幂等写入 `RELEASED`；租户 pending 归零后顺手 `SREM`。 |
| **F2. 实际消耗 `actual > reserved`** | 预扣低估导致差额透支 | 预扣按 `prompt_tokens + max_tokens` 估算（未传 `max_tokens` 时网关强制注入上限 `4096`）。若仍出现 `actual > reserved`，MySQL 事务按实际扣减并同步 `DECRBY` Redis 差额；余额若短暂微负，下一次请求预扣直接返回 `402` 拦截，阻断透支扩大。 |
| **F3. Worker 消费中途崩溃或 MySQL 瞬断** | 账单漏落库、重复扣费或重复退差（凭空印钱） | `stream:billing` 采用 **Consumer Group (`XREADGROUP`)** + **严格两道幂等闸门**：① 先提交 MySQL 事务（插入 `ledger_entries` 凭 `UNIQUE(request_id)` 判重 + 更新 `tenants.balance_micros`）；② 仅首次落库成功时，执行 Redis 结算 Lua（**先校验 `EXISTS reserve:{t:id}:{reqId}`**，存在才原子退/扣差额并删预扣单，否则跳过）；③ 最后 `XACK`。未 ACK 消息由 `XAUTOCLAIM` 接管重试，连续失败 5 次转入死信流 `stream:billing:dlq` 并递增 `metergw_billing_dlq_total`。 |
| **F4. Redis 重启/主从异步切换导致 `quota` 缺失或锁失效** | 余额缓存为空、短暂丢预扣或主从切主锁失效 | 数据面先 Fail-Closed 返回 `503`；重建 `quota:{t:<tenantId>}` 时加分布式短锁（`SET lock:quota:{t:<tenantId>} <ownerToken> NX PX 3000`，Lua 校验 `ownerToken` 释放）单飞读取 MySQL `tenants.balance_micros` 并扣除活跃 `reserve:pending` 总额回填。**主从异步复制边界**：分布式锁仅用于降压/防重复巡检，资金最终正确性永远由 MySQL `UNIQUE(request_id)` 与事务乐观锁兜底。 |

### 4.3 流式代理（SSE）、背压与上游容错失败路径

| 失败场景 | 精确处理规则 | 计费与熔断语义 |
| --- | --- | --- |
| **F5. 客户端收到部分 chunk 后主动断连** | 监听 `res.on('close')` 且 `!res.writableEnded` → 立即调用 `abortController.abort()` 切断上游 `undici` 请求，记录 `CLIENT_ABORTED (499)`。 | 按**已转发给客户端的累计 token** 结算（退回剩余预扣）；**不计入**上游熔断失败。 |
| **F6. 慢客户端触发背压超时** | `res.write()` 返回 `false` → 暂停上游流读取并启动 `BACKPRESSURE_TIMEOUT_MS`（10s）计时器；`drain` 触发则恢复并清计时器；超时未恢复则强制 `res.destroy()` + 中止上游，记 `SLOW_CLIENT_TIMEOUT`。 | 按已发送 token 结算；**不计入**上游熔断失败；防止 V8 堆内存持续堆积 OOM。 |
| **F7. 上游建立连接失败 / TTFT 超时 / 返回 429 或 5xx（未发响应头）** | 尚未向客户端写出任何字节 → 计入主上游熔断失败 → 若 Backup 可用，**无感切换 Backup 重试 1 次**；若主备全挂，返回 `503`。 | 若切 Backup 成功，按 Backup 实际用量结算；若全挂，**全额 `RELEASED` 退回预扣**。 |
| **F8. 上游已返回 200 且已吐部分 chunk，中途断流/报错** | 不可再切换上游，也无法改 HTTP 状态码 → 向客户端写一条标准 SSE error 事件（含 `request_id`）后 `res.end()`。 | **全额 `RELEASED` 退回预扣**（不向用户收取半截坏响应费用），并**计入**上游熔断失败。 |
| **F9. 客户端自身 4xx 错误（400/401/403）** | 原样透传错误给客户端，**禁止重试/切 Backup**。 | 全额 `RELEASED` 退回预扣；**不计入**上游熔断失败。 |

**熔断器状态机（单上游独立维护）**：
- `CLOSED` →（连续 5 次上游失败，或 30s 窗口失败率 ≥ 50% 且样本 ≥ 10）→ `OPEN`（冷却 30s，流量直切 Backup）→ `HALF_OPEN`（放行 1 个探测请求：成功回 `CLOSED`，失败立刻回 `OPEN`）。

### 4.4 限流、缓存一致性与安全失败路径
- **Lua 严格执行顺序**：`1. 校验 RPM/TPM 滑动窗口 → 2. 校验并原子预扣余额 → 3. 写入 reserve:pending`。限流触发直接返回 `429 Too Many Requests` + `Retry-After`，**绝不产生预扣单**。
- **鉴权缓存防穿透/击穿/不一致**：
  - 入口先正则校验 Key 格式（`mgw_` 前缀 + 固定长度），非法格式直接 `401` 不碰 Redis/DB；
  - 合法格式但 DB 不存在写 `"NULL"` 缓存（30s）；
  - 热点 Key 过期回源使用**进程内 Singleflight**（复用同一 Promise）防止并发打穿 MySQL；
  - 吊销 Key 时先改 MySQL 再 `DEL auth:key:{hash}`（失败重试 2 次）；**不设进程内 L1 鉴权缓存**，避免多实例吊销延迟。
- **JWT Refresh Token 重放检测与前端并发防误杀**：采用一次性 Rotation；若收到签名合法但 Redis 中已不存在的 `jti`，直接拒绝 `401` 并记录安全告警（防被盗 Refresh Token 静默续期）；前端 HTTP 客户端对并发 401 必须加 **Promise Singleflight 刷新锁**，防止多个并发请求同时触发 `/refresh` 误伤重放检测。
- **前端 SSE 与金额序列化约束**：SSE Playground 必须使用 `fetch` + `ReadableStream` + `AbortController`（支持 `Authorization` 头与 POST body，禁用原生 `EventSource`）；后端 HTTP JSON 响应中的 `bigint` 微元金额统一序列化为字符串。

### 4.5 优雅停机（Graceful Shutdown）失败边界
收到 `SIGTERM` 后按严格顺序执行：
1. 标记 `draining = true`，`/health` 立即返回 `503`（摘流）；
2. 调用 `app.close()` 停止接收新连接；
3. 等待在途 SSE 请求自然结束，设硬上限 `SHUTDOWN_GRACE_MS = 15s`；
4. 超时仍未结束的在途 SSE 主动 `abort()` 上游并投递结算事件到 `stream:billing`；
5. 等待异步 Worker 完成当前批次 MySQL 事务并 `XACK`；
6. 关闭 Prisma 与 Redis 连接池，退出进程。

---

## 五、后端八股考点全景映射

| 领域 | 核心考点 | 在 MeterGW 中的具体落点 |
| --- | --- | --- |
| **Redis** | 穿透/击穿/雪崩、缓存一致性、Lua 原子性、滑动窗口限流、Stream 队列 | Key 鉴权缓存、吊销主动失效、Lua 限流+预扣、异步落库 |
| **MySQL** | 事务隔离、唯一索引幂等、复合索引、`EXPLAIN`、游标分页防深分页 | 账本 Exactly-Once 结算、`(tenant_id, created_at, id)` 游标分页 |
| **高可用** | 熔断器状态机、Fallback 降级、超时补偿对账、优雅停机 | 主备上游自动切换、`RESERVED` 超时回收、`SIGTERM` 排空 |
| **Node.js & 计网** | 异步事件循环、Stream 背压防 OOM、HTTP Keep-Alive 连接池、分层超时、SSE vs WS | `undici` 池化代理、慢客户端背压、`AbortController` 断连取消 |
| **安全与观测** | JWT 双 Token 主动吊销、Key 哈希存储、全链路追踪、Prometheus 指标 | `jwt:rt:{jti}` 吊销、`key_hash`、`X-Request-Id`、`/metrics` |

---

## 六、6 组可量化实验（最终直接回填简历的硬核数据）

所有实验脚本均保存在 `scripts/bench/`，确保面试前可随时一键复现：

1. **实验 1：高并发吞吐与异步削峰对比**
   - 工具：`autocannon`（100 并发，持续 30s）
   - 对照：Baseline（同步直连 MySQL 鉴权 + 同步写日志） vs Optimized（Redis 缓存 + Keep-Alive + 异步批量落库）
   - 产出：**QPS 提升倍数、P50/P99 延迟下降幅度**。
2. **实验 2：高并发防透支与崩溃补偿验证**
   - 场景：租户余额仅够 10 次调用，瞬间并发发起 200 个请求；同时模拟 Worker 中途强杀。
   - 产出：**成功数严格 = 10、余额透支 = 0、重复扣费 = 0**，补偿任务准确释放超时预扣单。
3. **实验 3：慢客户端背压防 OOM 实验**
   - 场景：50 个限速消费客户端同时拉取大文本 SSE 流。
   - 产出：对比无背压 vs Stream 背压控制下的 **Node.js `heapUsed` 峰值内存曲线**。
4. **实验 4：50 万行数据深分页调优**
   - 场景：向 `request_logs` 灌入 50 万条记录，对比 `OFFSET 400000 LIMIT 20` 与 `(created_at, id)` 游标分页。
   - 产出：**查询耗时对比（ms）+ `EXPLAIN` 扫描行数与索引命中截图**。
5. **实验 5：上游故障熔断与客户端断连取消**
   - 场景：主 Mock LLM 注入 `x-mock-fail: 500`；另起测试在收到第 2 个 SSE chunk 后强制断开连接。
   - 产出：连续失败阈值后**熔断跳开并自动切备用上游（可用率恢复）**；客户端断连后**上游毫秒级中止生成并按实际已吐 Token 结算**。
6. **实验 6：限流算法演进对照（ZSet 滑动日志 vs O(1) 加权滑动窗口计数器）**
   - 场景：模拟大租户高 RPM/TPM 负载（如单 Key 5,000 RPM + 变长 TPM 扣减），通过环境变量切换两套 Lua 脚本对照。
   - 产出：通过 `MEMORY USAGE` 对比单 Key **Redis 内存占用降幅（O(N) → O(1)）**，以及高负载 TPM 限流的 **Lua 执行耗时 / P99 延迟对比**，并记录边界估算误差 Trade-off。
