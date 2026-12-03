# MeterGW — Multi-tenant LLM API Gateway & Quota Metering Platform

面向多租户的高并发 LLM API 网关与配额计费全栈系统，覆盖 OpenAI `/v1/chat/completions` 与 `/v1/responses` 双协议透明透传（兼容 DeepSeek 思考流 `reasoning_content`、工具调用增量流 `delta.tool_calls` 与 Prompt Cache 折价计费）。

- 架构与失败路径设计：[DESIGN.md](DESIGN.md)
- 性能压测、瓶颈定位与架构权衡报告：[BENCHMARKS.md](BENCHMARKS.md)
- 分阶段工程规范：[AGENT.md](AGENT.md)

---

## 系统架构

```mermaid
flowchart LR
  C["Client / React Console"] -->|"/v1/* (API Key)"| GW["Fastify Data Plane (3800)"]
  C -->|"/admin/* (JWT + RT)"| CP["Control Plane API (3800)"]
  GW -->|"1. Cache + Lua 原子限流预扣"| R["Redis 7 (Hash Tag {t:id})"]
  GW -->|"2. undici Pool + Rendezvous Hash + 熔断"| U1["Upstream Primary (4801)"]
  GW -->|"Fallback"| U2["Upstream Backup (4802)"]
  GW -->|"3. XADD stream:billing"| R
  R -->|"XREADGROUP COUNT 100"| W["BillingWorker + ReserveReconciler"]
  W -->|"按租户聚合单事务 + 唯一索引幂等"| M["MySQL 8.4"]
  CP --> M
  CP --> R
```

### 核心工程特性

- **数据面高并发与高可用**：Redis 缓存（`mgw_` 前缀过滤 + `"NULL"` 30s 防穿透 + 进程内 Singleflight 防击穿 + TTL 抖动 + 吊销主动失效）、`undici` Keep-Alive 连接池与三层超时、Rendezvous Hash 会话亲和（最大化 KV Cache 命中）、单上游三态熔断器与首包前无感切备、SSE 背压控流（`res.write` + `drain` 超时掐断）与客户端断连 `AbortController` 毫秒级止损。
- **并发计费与强一致性**：纯整数微元（`BIGINT`，1 元 = 1,000,000 微元）+ Redis Cluster 兼容 `{t:<tenantId>}` Lua 原子限流与最坏额度预扣；Redis Stream 异步批量聚合落库，双闸门幂等（Lua 预扣态 + MySQL `ledger_entries.request_id` 唯一索引）+ 超时预扣补偿巡检 `ReserveReconciler`。
- **控制面与前端控制台**：JWT HS256 双 Token + Redis `GETDEL` 一次性 Refresh Token 轮换与重放家族吊销；前端 `React + TypeScript + Vite + Tailwind CSS + TanStack Query`，实现并发 401 **Promise Singleflight 刷新锁**、50 万行游标分页日志看板与 `fetch + ReadableStream + AbortController` SSE Playground。

---

## 6 组可复现量化压测结果

所有压测脚本均位于 `scripts/bench/`，均在本机 Docker MySQL 8.4 + Redis 7 环境下实测产出：

| 实验 | 对比 / 压测场景 | 核心实测结果 | 复现命令 |
| --- | --- | --- | --- |
| **Exp 1** | 50 并发 × 10s 全链路流式代理吞吐（Baseline → Phase 2 → 最终版） | **`91.4 → 865.8 → 2,007.1 QPS`**，P99 **`1088 → 107 → 55 ms`**，`20,068 / 0` 全 2xx 零报错（纯限流拦截 `5,967 QPS`） | `pnpm bench:exp1` |
| **Exp 2** | 200 并发瞬间抢占 10 次请求预算（8,120 微元）防透支 | 精确 **`200=10 / 402=190 / Other=0`**，账本 `10` 条，DB 与 Redis 余额完全一致（`7,258` 微元），**`0` 透支、`0` 重复扣费** | `pnpm bench:exp2` |
| **Exp 3** | 50 慢客户端拉取 ~156 MB SSE 流且暂停消费 4.5s（背压防 OOM） | 50/50 超时安全掐断，V8 `heapUsed` 峰值仅 **`40.1 MB`（+10.6 MB）**，RSS 峰值 **`151.5 MB`（+23.4 MB）**，`/health` 零阻塞 | `pnpm bench:exp3` |
| **Exp 4** | 50 万行 `request_logs` 深分页（`OFFSET 400,000` vs 游标） | **`369.63 ms → 1.05 ms`（快 351.6x，-99.72%）**；`EXPLAIN` 从 `ref (key_len=4)` 降至 `range (key_len=19, ICP)` | `pnpm bench:exp4` |
| **Exp 5** | 会话亲和 + 主节点故障切备熔断 + 客户端中途断连 + `/metrics` | 同会话 **100% 命中主节点**（KV Cache 命中 7/8）；5 次 `500` **5/5 无感切备**并跳开熔断 `OPEN`；断连记 **`499`** 且 **0 误熔断** | `pnpm bench:exp5` |
| **Exp 6** | 限流算法演进与精度权衡（ZSet 滑动日志 vs O(1) 加权窗口） | 单 Key 内存 **`557.0 KB → 288 B`（-99.95%）**，Lua P99 **`3.41 → 1.58 ms`（2.2x）**；常规泊松流量偏差仅 **`-2.4%`**（峰值 `102/100`），边界突发峰值 **`1.5x`**（优于固定窗口 `2.0x`） | `pnpm bench:exp6` |
| **Exp 7** | 预扣 Token 估算权衡（真实 `auto/deepseek-v4.1-flash` 18 组多语料） | 相比 `len/4` 将**低估穿仓率从 `88.9%` 压至 `0%`**；相比保守 `len*1.0` 将**假 402 误拒率从 `54.4%` 降至 `20.6%`**，16K 字符耗时仅 **`0.24 ms`** | `pnpm bench:exp7` |

### 原生全栈三维扩展矩阵（网关副本 × Redis 拓扑 × Worker 分片，原生 MySQL 9.6 + 原生 Redis，全程 0 报错）

- **单实例基线（`1 GW + Single Redis + W=6`）**：**`4,122 QPS`**，`P50 11ms / P99 24ms`，MySQL `2,195 rows/s`。
- **Redis Cluster 破墙（`8 GW + 3-Master Cluster`）**：吞吐突破单核 Redis 上限（`~6,500 QPS`），扩展至 **`9,729 QPS（P99 86ms）`**（纯数据面峰值实测达 **`14,259 QPS / P99 45ms`**）。
- **租户分片 Stream + 批内并发结算（`BILLING_STREAM_SHARDS=6`）**：消除单流热点与 InnoDB 行锁争抢，单独立 Worker 的 MySQL 落库速率从 `423 rows/s` 提升至 **`4,719 rows/s（11.2x）`**。

---

## 本地快速启动

```powershell
# 1. 启动 MySQL 8.4 + Redis 7
pnpm infra:up

# 2. 初始化数据库结构与演示数据（demo@metergw.dev / metergw123，Key: mgw_dev_000000000000000000000001）
pnpm db:migrate
pnpm db:seed

# 3. 分别启动双 Mock 上游节点（4801 / 4802）
pnpm dev:mock-primary
pnpm dev:mock-backup

# 4. 启动优化模式网关与控制面 API（3800）
$env:GATEWAY_MODE='optimized'; pnpm dev:server

# 5. 启动 React 控制台（http://localhost:5173）
pnpm dev:web
```
