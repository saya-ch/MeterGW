# MeterGW

A multi-tenant LLM gateway core framework built on Node.js. Covers the gateway internals only: concurrent forwarding, metering, and failover. Peripheral business flows stay minimal.

> **Not a turnkey billing platform.** Upstream support centers on a Mock server plus the OpenAI-compatible protocol; top-up, payment, and reconciliation are out of scope, as are RBAC and auditing. Fill these in before production use.

## Core capabilities

- **Streaming data plane**: transparent passthrough for OpenAI `/v1/chat/completions` and `/v1/responses` (DeepSeek reasoning streams, incremental tool calls, and discounted Prompt Cache pricing included), `undici` connection pool with automatic HTTP/2 ALPN, Rendezvous Hash session affinity, and three layered timeouts.
- **SSE resilience**: `res.write()` backpressure control with `drain` and a 10s cutoff to prevent OOM; on client disconnect the `AbortController` aborts the upstream request and records `499`; failover happens before the first byte, after which a standard SSE error event is sent and the upstream is not switched.
- **Metering consistency**: integer micro-yuan `BIGINT` amounts, Lua-based atomic rate limiting and reservation, tenant-sharded Stream plus a dedicated Worker, a MySQL unique-index idempotent ledger, and timeout compensation.
- **Three-state circuit breaker**: `CLOSED / OPEN / HALF_OPEN`. Only connection failures, TTFT timeouts, 429/5xx, and mid-stream interruptions count as failures; client 4xx, client disconnects, and backpressure timeouts never do.

## Quick start

Requires Node.js 20+, pnpm, and Docker.

```powershell
pnpm infra:up                                    # MySQL 8.4 + Redis 7
pnpm db:migrate && pnpm db:seed                  # schema + demo data
pnpm dev:mock-primary                            # Mock upstream 4801
pnpm dev:mock-backup                             # Mock upstream 4802
$env:GATEWAY_MODE='optimized'; pnpm dev:server   # gateway on 3800
pnpm dev:web                                     # console on 5173
```

Demo account `demo@metergw.dev / metergw123`, key `mgw_dev_000000000000000000000001`.

```powershell
curl http://127.0.0.1:3800/v1/chat/completions `
  -H "Authorization: Bearer mgw_dev_000000000000000000000001" `
  -H "Content-Type: application/json" `
  -d '{"model":"mock-gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"ping"}]}'
```

## Failure paths

| Failure | Handling | Metering and breaker |
| --- | --- | --- |
| Connect failure / TTFT timeout / 429 / 5xx (no first byte yet) | Counts toward the breaker, retries the backup once; `503` if all upstreams fail | Charged on actual usage; full `RELEASED` if all fail |
| Stream interrupted after bytes were sent | No upstream switch; writes an SSE error event then `end()` | Full `RELEASED`, counts toward the breaker |
| Client disconnect | Aborts the upstream request, records `499` | Settled on tokens already forwarded, **not counted** |
| Slow client hits the backpressure timeout | Pauses reading and waits for `drain`, cuts off after 10s | Settled on tokens already sent, **not counted** |
| Client 4xx | Passed through as-is, no retry and no failover | Full `RELEASED`, **not counted** |

Each `request_id` settles at most once. If Redis is unavailable, metering fails closed with `503`. When `actual > reserved`, the difference is deducted and the next reservation returns `402`.

## Benchmarks

- **1 vCPU parity (200 VU, zero errors)**: `599.4 RPS` (ΔTTFT `+39ms`) vs New API `284.7 RPS` (`+250ms`) — `2.1x` throughput.
- **5–60s long streams**: on a single core over HTTP/2, `1,000` concurrent streams finish with `0` errors using only `10` upstream TLS connections; `3,000` streams finish with `0` errors using `30`.
- **Horizontal scale**: 8 gateway replicas against a 3-shard Redis Cluster reach `10,636 QPS`, with the dedicated Worker writing `4,719 rows/s`.
- **Correctness**: 200 concurrent requests racing for a budget of 10 produce `0` overdrafts and `0` duplicate charges; 50 slow clients moving 156 MB raise the heap by only `+10.6 MB`.

## Documentation

[DESIGN.md](DESIGN.md) architecture and failure paths · [BENCHMARKS.md](BENCHMARKS.md) methodology and measurements · [AGENT.md](AGENT.md) engineering rules

Apache-2.0, see [LICENSE](LICENSE).
