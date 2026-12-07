# MeterGW — Multi-tenant LLM API Gateway & Quota Metering Platform

面向多租户的高并发 LLM API 网关与配额计费全栈系统，支持 OpenAI `/v1/chat/completions` 与 `/v1/responses` 双协议透明透传（兼容 DeepSeek 思考流 `reasoning_content`、工具调用增量流 `delta.tool_calls` 与 Prompt Cache 折价计费）。

## 核心文档

- 架构与失败路径设计：[DESIGN.md](DESIGN.md)
- 完整性能评测、对照与权衡报告：[BENCHMARKS.md](BENCHMARKS.md)
- 工程约束与分阶段规范：[AGENT.md](AGENT.md)

---

## 系统架构

```mermaid
flowchart LR
  C["Client / React Console"] -->|"/v1/* (API Key)"| GW["Fastify Data Plane (Stateless)"]
  C -->|"/admin/* (JWT + RT)"| CP["Control Plane API"]
  GW -->|"1. Cache + Lua 原子限流预扣"| R["Redis / Redis Cluster ({t:id})"]
  GW -->|"2. undici Pool (H2 ALPN) + Rendezvous Hash + 熔断"| U1["Upstream Primary"]
  GW -->|"Fallback"| U2["Upstream Backup"]
  GW -->|"3. XADD stream:billing:{s:id%K}"| R
  R -->|"XREADGROUP (Shard-Isolated)"| W["Dedicated BillingWorker + ReserveReconciler"]
  W -->|"按租户聚合单事务 + 唯一索引幂等"| M["MySQL 8.4+"]
  CP --> M
  CP --> R
```

### 核心特性

- **高并发流式数据面**：Redis 鉴权与模型缓存（前缀拦截 + `"NULL"` 防穿透 + Singleflight 防击穿 + 吊销主动失效）、`undici` 连接池（HTTPS 自动 HTTP/2 ALPN 多路复用，`3,000` 长流仅占 `30` 条 TLS）、Rendezvous Hash 会话亲和、单上游三态熔断切备、SSE 背压控流防 OOM 与客户端断连 `499` 即时止损。
- **并发计费与强一致性**：纯整数微元（`BIGINT`）+ 校准后 O(N) 分字符集预扣估算 + Cluster 兼容 `{t:<tenantId>}` Redis Lua 原子限流（O(1) 加权滑动窗口）与预扣；租户分片 Redis Stream + 独立解耦 Worker（`DISABLE_BILLING_WORKER=1`）+ MySQL 唯一索引双闸门幂等账本 + 超时预扣补偿巡检。
- **控制面与 React 控制台**：多租户自助注册/登录、JWT HS256 双 Token + Redis `GETDEL` 一次性 Refresh Token 轮换与重放家族吊销；前端 `React + TypeScript + Vite + Tailwind CSS + TanStack Query`，内置并发 401 **Promise Singleflight 刷新锁**、50 万行 ICP 游标分页日志看板与 `fetch + ReadableStream + AbortController` SSE Playground。

---

## 核心评测摘要（详见 [BENCHMARKS.md](BENCHMARKS.md)）

- **1 vCPU 同算力对照（500-tok / 50-chunk 真实 SSE，200 VU 零错误）**：MeterGW **`599.4 RPS`**（`ΔTTFT +39ms`）vs New API (`GOMAXPROCS=1`) `284.7 RPS`（`ΔTTFT +250ms`），同核吞吐 `2.1x`、首包附加延迟 `1/6`。
- **真实 5–60s 左偏长流并发**：单核 MeterGW 在 HTTPS HTTP/2 下 **`1,000` 路长流 `0` 报错（TTFT P50/P99 `23/38ms`，RSS `269 MB`，仅占 `10` 条上游 TLS，较 HTTP/1.1 1:1 长连接降 `99%`）**；**`3,000` 路长流 `0` 报错**（HTTP/1.1 下 TTFT P50/P99 `23/100ms`；HTTP/2 下仅占 `30` 条 TLS、RSS `363 MB`、TTFT P50 `27ms` / P99 `2.3s`）。
- **水平扩展与分片落库**：8 副本 + 3 主分片 Redis Cluster 扩展至 **`10,636 QPS`**（零 `CROSSSLOT`）；租户分片 Stream + 批内并发结算消除行锁争抢，单独立 Worker 持续落库 **`4,719 rows/s`**。
- **正确性与演进验证**：200 并发抢 10 次预算 **`0` 透支 / `0` 重复扣费**；50 路 156 MB 慢流背压堆增量仅 **`+10.6 MB`**；限流 ZSet → O(1) 单 Key 内存 **`557 KB → 288 B`（-99.95%）**、泊松偏差 **`-2.4%`**；50 万行深分页改写命中 ICP **`369.6 → 1.05 ms`**。

---

## 本地快速启动

```powershell
# 1. 启动 MySQL 8.4 + Redis 7
pnpm infra:up

# 2. 初始化表结构与演示数据（demo@metergw.dev / metergw123，Key: mgw_dev_000000000000000000000001）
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
