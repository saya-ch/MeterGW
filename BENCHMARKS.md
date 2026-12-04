# MeterGW 性能评测与工程权衡报告

本文档记录 MeterGW 依据工业界 LLM 网关评测口径（`ai-gateway-bench` / Kong / LiteLLM 标准：Direct-to-Mock 基线差值、1 vCPU 同算力对照、真实体量 Payload、5–60s 长流并发与内存效率、有状态全链路压测）完成的全部实测结果与工程结论。

> **测试底座**：Windows 11（32 逻辑核）、Node.js v24.13、Go 1.26、原生 MySQL 9.6（临时隔离实例，开启持久化事务）与原生 Redis / Docker MySQL 8.4 + Redis 7。所有测试均开启**完整有状态逻辑**（API Key 鉴权缓存 + Redis 限流与预扣 + SSE 逐行解析 + 异步落库，非裸透传）。

---

## 一、1 vCPU 同算力标准评测：MeterGW vs New API vs Direct-to-Mock

### 1.1 测试口径
- **严格同算力（Deployment Parity）**：MeterGW 单进程（1 核）vs New API 单进程（`GOMAXPROCS=1` 锁 1 核，开启 `MEMORY_CACHE_ENABLED=true` 与 `BATCH_UPDATE_ENABLED=true`）；
- **真实体量负载**：每请求 1,800 字符中英+JSON 混合上下文（~500 input tokens）+ 50 个标准 OpenAI SSE 输出块（20ms TTFT + 5ms/块，单请求直连耗时 ~295ms）；
- **纯网关附加开销**：$\Delta\text{Latency} = \text{Gateway 实测} - \text{Direct-to-Mock 基线}$。

### 1.2 实测结果（每档持续 12s）

| 并发 VU | 目标 | 吞吐 (RPS) | 错误数 | TTFT P50 / P99 (`Δ` 纯附加) | Total P50 / P99 (`Δ` 纯附加) | CPU (1核%) | 峰值 RSS |
| :---: | --- | ---: | ---: | --- | --- | ---: | ---: |
| **50** | Direct-to-Mock 基线 | `162.5` | `0` | `20.8 / 60.3 ms` | `294.2 / 403.0 ms` | — | — |
| **50** | **MeterGW (1 vCPU)** | **`166.7`** | **`0`** | **`+5.7 / +47.3 ms`** | **`~0 / ~0 ms`** | `68%` | `255 MB` |
| **50** | **New API (1 vCPU)** | `119.7` | `0` | `+32.8 / +85.9 ms` | `+47.6 / +1507.8 ms` | `42%` | **`96 MB`** |
| **200** | Direct-to-Mock 基线 | `666.3` | `0` | `20.7 / 37.7 ms` | `294.9 / 311.7 ms` | — | — |
| **200** | **MeterGW (1 vCPU)** | **`599.4`** | **`0`** | **`+39.0 / +62.3 ms`** | **`+32.8 / +57.6 ms`** | `108%` | `280 MB` |
| **200** | **New API (1 vCPU)** | `284.7` | `0` | `+249.8 / +615.9 ms` | `+364.5 / +724.5 ms` | `93%` | **`136 MB`** |
| **500** | Direct-to-Mock 基线 | `1,602.9` | `6,065`* | `20.8 / 251.3 ms` | `299.7 / 527.5 ms` | — | — |
| **500** | **MeterGW (1 vCPU)** | **`1,054.8`** | `17,966`* | `+147.7 / +615.2 ms` | `+139.0 / +591.7 ms` | `105%` | `312 MB` |
| **500** | **New API (1 vCPU)** | `261.8` | `41,096`* | `+778.2 / +3859.6 ms` | `+1185.5 / +4493.7 ms` | `90%` | **`181 MB`** |

> *注：500 VU 下单机回环短连接（~295ms/req）已触发 Windows 临时端口上限，有效对比区间以 `50 VU` 与 `200 VU`（零错误）为准。*
>
> **核心结论**：在严格 **1 vCPU 同算力** 下，MeterGW 在 `200 VU` 满载时的有效吞吐是 New API 的 **`2.1x`**（`599.4` vs `284.7 RPS`），首包附加延迟仅为 New API 的 **`1/6`**（`+39ms` vs `+250ms`）；而 Go 编写的 New API 在该负载下基础内存占用更低（`96～136 MB` vs `255～280 MB`）。

### 1.3 4 vCPU 同算力扩展对照（`4 × MeterGW 副本` vs `New API GOMAXPROCS=4`，同负载 12s）

| 并发 VU | 目标（4 vCPU） | 吞吐 (RPS) | 错误数 | TTFT P50 / P99 | Total P50 / P99 | 实测 CPU | 总峰值 RSS |
| :---: | --- | ---: | ---: | --- | --- | ---: | ---: |
| **200** | **MeterGW (4 副本)** | **`652.7`** | **`0`** | **`33.3 / 83.9 ms`** | **`302.8 / 353.8 ms`** | `3.59 核` | `874 MB` |
| **200** | **New API (`GOMAXPROCS=4`)** | `484.1` | `0` | `86.5 / 157.9 ms` | `388.8 / 868.0 ms` | `2.52 核` | **`146 MB`** |
| **400** | **MeterGW (4 副本)** | **`1,211.8`** | **`0`** | **`55.2 / 119.0 ms`** | **`326.5 / 389.3 ms`** | `3.95 核` | `943 MB` |
| **400** | **New API (`GOMAXPROCS=4`)** | `696.3` | `63` | `209.8 / 295.8 ms` | `559.9 / 645.2 ms` | `3.41 核` | **`209 MB`** |

> **4 核结论**：MeterGW 4 副本无锁吃满 `3.95/4.0` 核，在 `400 VU` 下吞吐仍领先重功能 4 核 New API **`1.74x`**（零报错）、TTFT 快 **`3.8x`**；但 4 份独立 V8 进程带来 `874–943 MB` 基础内存占用，中低并发短流下 Go 单进程（`146–209 MB`）内存优势明显。

---

## 二、真实 5–60s 左偏分布长流并发与 HTTP/2 多路复用实测

真实大模型推理耗时长（5–60 秒），由**利特尔法则**（$\text{活跃长连接数} = \text{QPS} \times \text{平均耗时}$）可知，长流场景的真正瓶颈是**同时在线活跃长连接数、内存效率与上游 TCP 复用率**。

### 2.1 测试口径
- Go 超理想上游模拟 **`[5s, 60s]` 左偏分布（`Beta(5.0, 1.8)`：众数 ~48s、中位数 ~43s、均值 ~41.5s）**，首包 `20ms`，每 `500ms` 吐 1 个标准 OpenAI SSE chunk；
- 分别在 `1,000 / 3,000 / 6,000` 同时在线长流下持续压测 `60s`。

### 2.2 实测结果（MeterGW 单进程 1 核 HTTP/1.1 & HTTPS HTTP/2 vs New API 单进程多核）

| 并发长流数（稳态等效 QPS） | MeterGW（1 核 · HTTP/1.1） | MeterGW（1 核 · HTTPS HTTP/2） | New API（单进程 Go · 32 核） |
| :---: | --- | --- | --- |
| **`1,000` 流** (`~24 QPS`) | `0` 错 · 完成 `928` · TTFT P50/P99 `22/35ms` · RSS `296 MB` | **`0` 错** · 完成 `929` · TTFT `23/38ms` · **RSS `269 MB`** · **上游仅 `10` 条 TLS** | `0` 错 · 完成 `928` · TTFT `524/549ms` · RSS `363 MB` |
| **`3,000` 流** (`~72 QPS`) | `0` 错 · 完成 `2,756` · TTFT `23/100ms` · RSS `395 MB` | **`0` 错** · 完成 `2,750` · TTFT `27/2339ms` · **RSS `363 MB`** · **上游仅 `30` 条 TLS** | `0` 错 · 完成 `2,757` · TTFT `523/534ms` · RSS `955 MB` |
| **`6,000` 流** (`~145 QPS`) | 单核过载（完成 `3,742`，出现报错，RSS `511 MB`） | 单核过载（完成 `3,508`，上游 `64` 条 TLS，RSS `493 MB`） | **`0` 错** · 完成 **`5,465`** · TTFT `523/550ms` · RSS **`1,882 MB`** |

### 2.3 关键发现
1. **单进程极限 vs 多副本扩展**：单核 Node.js 无错长流上限在 **`3,000～4,000` 条**；Go 多核单进程 New API 稳扛 `6,000` 条 0 错。但每条长流增量内存 MeterGW 仅 **~50 KB/流**，New API 约 **~300 KB/流**——因此 **2 个 MeterGW 无状态副本（合计 ~726 MB）即可稳扛 6,000 条长流 0 错，总内存不到单进程 New API（1,882 MB）的一半**。
2. **首包零缓冲**：MeterGW 收到上游首包后立即 `res.write` 透传（TTFT `22–23ms`，附加延迟仅 `+2–3ms`）；New API 在首块与次块间存在约 `500ms` 缓冲（TTFT `523ms`）。
3. **HTTP/2 多路复用实测避坑**：`undici` v7 的 `client-h2.js:197` 默认对非幂等 `POST` 禁用 H2 多路复用，且 `client.js:251` 默认 `pipelining = 1`。我们在 `upstream-pool.ts` 中对 HTTPS 池显式配置 `allowH2: true` + `pipelining: 100` + `maxConcurrentStreams: 100`，并在 `optimized.ts` 仅对 HTTPS 请求传 `idempotent: true`（HTTP/1.1 保持 `false`），实测 **`1,000` 条长流仅用 `10` 条 TLS、`3,000` 条长流仅用 `30` 条 TLS（上游 TCP 连接直降 99%）**。

---

## 三、水平扩展与三层容量边界（Gateway × Redis × Worker/MySQL）

### 3.1 无上游瓶颈同口径扩展对照（8 个独立 Mock 上游 + 8 租户 + 1 独立 Worker `SHARDS=6` + 原生 MySQL 9.6）

| 网关副本 | 原生单机 Redis (`6380`) | 原生 3 主分片 Cluster (`7101/7102/7103`) | Cluster 相对单机收益 |
| :---: | --- | --- | --- |
| **1x** | `2,871 QPS` · P99 `35ms` · Redis `93k/s` | **`3,181 QPS`** · P99 **`28ms`** · Redis `97k/s` | 持平略优 |
| **2x** | `5,152 QPS` · P99 `56ms` · Redis `133k/s` | **`5,632 QPS`** (`1.77x`) · P99 **`36ms`** · Redis `156k/s` | `+9% QPS`，P99 **`-36%`** |
| **4x** | `6,032 QPS` · P99 `189ms` · Redis `152k/s`（**单核触顶**） | **`8,633 QPS`** (`2.71x`) · P99 **`42ms`** · Redis `229k/s` · MySQL **`3,813 rows/s`** | **`+43% QPS`**，P99 **`-78%`** |
| **8x** | `6,729 QPS` · P99 `494ms` · Redis `158k/s`（**完全锁死**） | **`10,636 QPS`** (`3.34x`) · P99 **`169ms`** · Redis **`280k/s`** `[64k/128k/87k]` | **`+58% QPS`**，P99 **`-66%`** |

### 3.2 异步落库解耦与分片流演进（原生 MySQL 9.6 + 3 主分片 Cluster）
- **多 Worker 争抢行锁的倒 U 型退化**：8 个网关各带 1 个竞争 Worker 同时写同一批租户余额时，InnoDB 行锁争抢导致 MySQL 落库从 `3,391 rows/s` 反跌至 `450～893 rows/s`；
- **正确解法（`DISABLE_BILLING_WORKER=1` + `BILLING_STREAM_SHARDS=6` + 批内 `Promise.all` 结算）**：网关纯无状态扩展，独立 Worker 按 `tenantId % 6` 消费 `stream:billing:{s:0..5}`，同一 `tenantId` 永不同时出现在两个 MySQL 事务中，单独立 Worker 持续落库稳达 **`4,719 rows/s`**（单机低争抢突发峰值 `5,459 rows/s`）。

---

## 四、核心机制与工程权衡验证（Exp 2 – Exp 7）

| 实验脚本 | 验证目标 | 实测结果与核心结论 |
| --- | --- | --- |
| [`exp2-concurrency-billing.ts`](scripts/bench/exp2-concurrency-billing.ts) | 200 并发瞬间抢占 10 次请求预算（`8,120` 微元） | 严格 **`HTTP 200=10 / 402=190 / Other=0`**，账本 `10` 条，DB 与 Redis 余额一致（`7,258` 微元），**`0` 透支、`0` 重复扣费** |
| [`exp3-backpressure-oom.ts`](scripts/bench/exp3-backpressure-oom.ts) | 50 慢客户端订阅 ~156 MB 大块 SSE 流并暂停消费 4.5s | `50/50` 超时安全掐断，V8 `heapUsed` 峰值仅 **`40.1 MB`（增量 `+10.6 MB`）**，`/health` 零阻塞 |
| [`exp4-deep-pagination.ts`](scripts/bench/exp4-deep-pagination.ts) | 50 万行 `request_logs` 深分页（`OFFSET 400,000` vs 游标） | **`369.63 ms → 1.05 ms`（-99.72%）**，20 行 ID 完全一致。**实测踩坑**：MySQL 8.4 混合序复合索引 `(tenant_id ASC, created_at DESC, id DESC)` 上元组比较 `(created_at, id) < (?, ?)` 会退化为 `type=ref, key_len=4`（358ms），必须改写为 `(created_at < ? OR (created_at = ? AND id < ?))` 才能命中 `type=range, key_len=19, Using index condition`（ICP） |
| [`exp5-circuit-breaker-abort.ts`](scripts/bench/exp5-circuit-breaker-abort.ts) | 会话亲和 + 主节点故障切备熔断 + 客户端中途断连 + `/metrics` | 同 `X-Session-Id` 100% 命中同一节点（KV Cache `7/8`）；主节点 5 次 `500` **5/5 首包前切备**并跳开 `OPEN`；客户端收 2 块强断，立刻 abort 上游、记 **`499`** 且 **`0` 误熔断** |
| [`exp6-ratelimit-evolution.ts`](scripts/bench/exp6-ratelimit-evolution.ts) | 限流算法演进（ZSet 滑动日志 vs O(1) 加权滑动窗口） | 单 Key Redis 内存 **`557.0 KB → 288 B`（-99.95%）**，Lua P99 **`3.41 → 1.58 ms`（2.2x）**；常规泊松流量偏差仅 **`-2.40%`**（60s 峰值 `102/100`）；59.5s 边界突发峰值 **`1.5x`**（优于固定窗口 `2.0x`）；早突发后静默保守误拒仅 **`1.50%`** |
| [`exp7-token-estimation.ts`](scripts/bench/exp7-token-estimation.ts) | 预扣 Token 估算权衡（真实 `auto/deepseek-v4.1-flash`，5 类语料 18 组真值） | 朴素 `len/4` 低估穿仓率 **`88.9%`**（纯中文最低 `0.26x`）；粗暴 `len*1.0` 紧预算假 402 误拒率 **`54.4%`**；校准后 O(N) 分字符集加权（`1.15x` 安全冗余）将**低估穿仓率压至 `0%`**、假 402 误拒率降至 **`20.6%`**，16K 字符耗时仅 **`0.24 ms`** |

---

## 五、本机压测 vs 生产边界与超万级演进路线

1. **网络与 TLS**：生产中公网 HTTPS 上游单次 TCP+TLS 握手需 100–200ms，`undici` HTTP/2 多路复用与 Rendezvous Hash（保上游 KV Cache）的真实收益远高于本机回环。
2. **超越 10,000 持续 QPS 的演进路径**：
   - **只读配置本地短缓存**：对只读 `model:cfg:*` 加 5s 进程内缓存，消除 Redis Cluster 中单个热门模型槽位的热点（当前 2 号分片偏高成因）；
   - **日志与账本冷热分离**：`request_logs` 超过 ~5,000 rows/s 持续写入后拆至 **ClickHouse / Kafka**，MySQL 仅保留账本与租户余额（或按 `tenant_id` 分库）；
   - **单超级大租户破万**：对单个超过单 Redis 分片上限（~10,000 QPS）的大租户引入**网关本地额度租约（Local Quota Leasing）**。
