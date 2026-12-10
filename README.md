# MeterGW

[English](README.en.md) · 简体中文

基于 Node.js 的多租户 LLM 网关基础框架。仅覆盖网关内核：并发转发、计费与容灾；外围业务流程保持最小形态。

> **不是开箱即用的计费平台。** 上游适配以 Mock + OpenAI 兼容协议为主，充值 / 支付 / 对账未纳入，RBAC / 审计未展开，接入生产前需按自身业务补齐。

## 核心能力

- **流式数据面**：OpenAI `/v1/chat/completions` + `/v1/responses` 双协议透传（兼容 DeepSeek 思考流、工具增量流、Prompt Cache 折价），`undici` 连接池自动 HTTP/2 ALPN，Rendezvous Hash 会话亲和，三层超时。
- **SSE 容错**：`res.write()` 背压控流 + `drain` + 10s 掐断防 OOM；断连时 `AbortController` 中止上游并记 `499`；首包前切备，首包后只发 SSE error 不再换上游。
- **计费一致性**：整数微元 `BIGINT` + Lua 原子限流与预扣、租户分片 Stream + 独立 Worker、MySQL 唯一索引幂等账本 + 超时补偿。
- **三态熔断**：`CLOSED / OPEN / HALF_OPEN`；仅建连失败 / TTFT 超时 / 429 / 5xx / 流中断计入，客户端 4xx / 断连 / 背压超时永不计入。

## 快速开始

需要 Node.js 20+、pnpm、Docker。

```powershell
pnpm infra:up                                    # MySQL 8.4 + Redis 7
pnpm db:migrate && pnpm db:seed                  # 建表 + 演示数据
pnpm dev:mock-primary                            # Mock 上游 4801
pnpm dev:mock-backup                             # Mock 上游 4802
$env:GATEWAY_MODE='optimized'; pnpm dev:server   # 网关 3800
pnpm dev:web                                     # 控制台 5173
```

演示账号 `demo@metergw.dev / metergw123`，Key `mgw_dev_000000000000000000000001`。

```powershell
curl http://127.0.0.1:3800/v1/chat/completions `
  -H "Authorization: Bearer mgw_dev_000000000000000000000001" `
  -H "Content-Type: application/json" `
  -d '{"model":"mock-gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"ping"}]}'
```

## 失败路径

| 失败 | 处理 | 计费与熔断 |
| --- | --- | --- |
| 建连失败 / TTFT 超时 / 429 / 5xx（未吐首包） | 计入熔断，Backup 重试 1 次；全挂 `503` | 按实扣，全挂全额 `RELEASED` |
| 已吐 chunk 后断流 | 不再换上游，写 SSE error 后 `end()` | 全额 `RELEASED`，计入熔断 |
| 客户端断连 | `abort()` 上游，记 `499` | 按已转发 token 结算，**不计入** |
| 慢客户端背压超时 | 暂停拉流等 `drain`，10s 掐断 | 按已发送 token 结算，**不计入** |
| 客户端 4xx | 原样透传，禁重试禁切备 | 全额 `RELEASED`，**不计入** |

同一 `request_id` 最多结算一次；Redis 不可用时计费 Fail-Closed 返回 `503`；`actual > reserved` 按实扣减，下次预扣 `402`。

## 评测

- **1 vCPU 同算力（200 VU 零错误）**：`599.4 RPS`（ΔTTFT `+39ms`）vs New API `284.7 RPS`（`+250ms`），吞吐 `2.1x`。
- **5–60s 长流**：单核 HTTP/2 下 `1,000` 路 `0` 报错仅占 `10` 条 TLS；`3,000` 路 `0` 报错占 `30` 条 TLS。
- **水平扩展**：8 副本 + 3 主分片 Cluster 达 `10,636 QPS`，独立 Worker 落库 `4,719 rows/s`。
- **正确性**：200 并发抢 10 次预算 `0` 透支 / `0` 重复扣费；50 路 156 MB 慢流堆增量 `+10.6 MB`。

## 文档

[DESIGN.md](DESIGN.md) 架构与失败路径 · [BENCHMARKS.md](BENCHMARKS.md) 评测口径与实测 · [AGENT.md](AGENT.md) 协作红线

Apache-2.0，详见 [LICENSE](LICENSE)。
