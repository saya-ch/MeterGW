import http from 'node:http'
import { PrismaClient } from '@prisma/client'

// =========================================================================
// 实验 5：Rendezvous Hash 亲和性 + 主上游熔断切备 + 客户端断连止损 + /metrics 校验
//
// 前置条件：
//   - mock-primary (4801) 与 mock-backup (4802) 同时运行
//   - MeterGW 服务运行在 GATEWAY_MODE=optimized (3800)
//   - mock-gpt-4o-mini 的 upstreams 配置包含 ["http://127.0.0.1:4801", "http://127.0.0.1:4802"]
// =========================================================================

const BASE_URL = process.env.TARGET_URL ?? 'http://127.0.0.1:3800'
const API_KEY = process.env.API_KEY ?? 'mgw_dev_000000000000000000000001'
const prisma = new PrismaClient()

function parseMetric(text: string, metricName: string): number {
  let sum = 0
  for (const line of text.split('\n')) {
    if (!line || line.startsWith('#')) continue
    if (line.startsWith(metricName + ' ') || line.startsWith(metricName + '{')) {
      const parts = line.trim().split(/\s+/)
      const val = Number(parts[parts.length - 1])
      if (Number.isFinite(val)) sum += val
    }
  }
  return sum
}

async function getMetricsText(): Promise<string> {
  const res = await fetch(`${BASE_URL}/metrics`)
  if (res.status !== 200) throw new Error(`/metrics returned ${res.status}`)
  return res.text()
}

async function postChat(
  body: Record<string, unknown>,
  extraHeaders: Record<string, string> = {},
): Promise<{ status: number; upstream: string; json: Record<string, unknown> }> {
  const res = await fetch(`${BASE_URL}/v1/chat/completions`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${API_KEY}`,
      ...extraHeaders,
    },
    body: JSON.stringify(body),
  })
  const upstream = res.headers.get('x-metergw-upstream') ?? ''
  const json = (await res.json()) as Record<string, unknown>
  return { status: res.status, upstream, json }
}

function originToMockNodeId(origin: string): string {
  const port = new URL(origin).port
  return `mock-${port}`
}

async function runMidStreamAbort(): Promise<{ status: number; chunksBeforeAbort: number }> {
  return new Promise((resolve, reject) => {
    const url = new URL('/v1/chat/completions', BASE_URL)
    const payload = JSON.stringify({
      model: 'mock-gpt-4o-mini',
      stream: true,
      max_tokens: 400,
      messages: [{ role: 'user', content: 'Please stream 40 chunks so client can abort after 2 chunks' }],
    })

    const req = http.request(
      {
        hostname: url.hostname,
        port: url.port,
        path: url.pathname,
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload),
          Authorization: `Bearer ${API_KEY}`,
          'x-mock-ttft-ms': '5',
          'x-mock-chunk-delay-ms': '60',
          'x-mock-chunk-count': '40',
        },
      },
      (res) => {
        const status = res.statusCode ?? 0
        let chunks = 0
        res.on('data', () => {
          chunks++
          if (chunks >= 2) {
            req.destroy()
            resolve({ status, chunksBeforeAbort: chunks })
          }
        })
        res.on('error', () => {
          resolve({ status, chunksBeforeAbort: chunks })
        })
      },
    )

    req.on('error', (err) => {
      if ((err as NodeJS.ErrnoException).code === 'ECONNRESET') return
      reject(err)
    })
    req.write(payload)
    req.end()
  })
}

async function main() {
  console.log(`\n=== MeterGW Exp 5: Affinity + Circuit Breaker Fallback + Client Abort ===`)

  // 0. 检查双 Mock 节点均在线
  const h1 = (await (await fetch('http://127.0.0.1:4801/health')).json()) as { nodeId: string }
  const h2 = (await (await fetch('http://127.0.0.1:4802/health')).json()) as { nodeId: string }
  console.log(`Mock Nodes Online: ${h1.nodeId} (4801), ${h2.nodeId} (4802)`)

  // -----------------------------------------------------------------------
  // 子实验 A：Rendezvous Hash 会话亲和性 + Prefix KV Cache 命中率
  // -----------------------------------------------------------------------
  const sessionId = `sess-exp5-${Date.now()}`
  const sharedPrefix = `System prompt prefix for KV cache affinity verification ${Date.now()}`
  const affinityUpstreams = new Set<string>()
  let cacheHits = 0

  for (let i = 0; i < 8; i++) {
    const r = await postChat(
      {
        model: 'mock-gpt-4o-mini',
        stream: false,
        max_tokens: 32,
        messages: [{ role: 'user', content: sharedPrefix }],
      },
      { 'x-session-id': sessionId, 'x-mock-ttft-ms': '0' },
    )
    if (r.status !== 200) throw new Error(`Affinity probe #${i} failed with ${r.status}`)
    affinityUpstreams.add(r.upstream)
    const usage = r.json.usage as { prompt_tokens_details?: { cached_tokens?: number } } | undefined
    if ((usage?.prompt_tokens_details?.cached_tokens ?? 0) > 0) cacheHits++
  }

  // 同时测 20 个不同会话，验证流量能均匀分布到 4801 和 4802
  const spreadCounts = new Map<string, number>()
  for (let i = 0; i < 20; i++) {
    const r = await postChat(
      {
        model: 'mock-gpt-4o-mini',
        stream: false,
        max_tokens: 16,
        messages: [{ role: 'user', content: `spread-${i}` }],
      },
      { 'x-session-id': `spread-session-${i}`, 'x-mock-ttft-ms': '0' },
    )
    spreadCounts.set(r.upstream, (spreadCounts.get(r.upstream) ?? 0) + 1)
  }

  console.log(`\n[A] Rendezvous Hash Session Affinity`)
  console.log(`  Same-session target nodes (expect 1) : ${Array.from(affinityUpstreams).join(', ')} (count=${affinityUpstreams.size})`)
  console.log(`  Prefix KV Cache hits (expect 7/8)    : ${cacheHits}/8`)
  console.log(`  20-session spread across nodes       : ${JSON.stringify(Object.fromEntries(spreadCounts))}`)

  // -----------------------------------------------------------------------
  // 子实验 B：主上游故障注入 -> 无感切备 -> 连续 5 次触发熔断 OPEN
  // -----------------------------------------------------------------------
  const primaryOrigin = Array.from(affinityUpstreams)[0]!
  const primaryNodeId = originToMockNodeId(primaryOrigin)
  const metricsBeforeCb = await getMetricsText()
  const tripsBefore = parseMetric(metricsBeforeCb, 'metergw_circuit_breaker_trips_total')

  let fallbackSuccess = 0
  const fallbackTargets = new Set<string>()

  for (let i = 0; i < 5; i++) {
    const r = await postChat(
      {
        model: 'mock-gpt-4o-mini',
        stream: false,
        max_tokens: 32,
        messages: [{ role: 'user', content: `failover-test-${i}` }],
      },
      {
        'x-session-id': sessionId,
        'x-mock-fail': '500',
        'x-mock-fail-node': primaryNodeId,
        'x-mock-ttft-ms': '0',
      },
    )
    if (r.status === 200 && r.upstream !== primaryOrigin) {
      fallbackSuccess++
      fallbackTargets.add(r.upstream)
    }
  }

  // 第 6 次请求不再带故障头，但因为主节点已 OPEN，应直接绕过主节点直打备节点
  const postTripProbe = await postChat(
    {
      model: 'mock-gpt-4o-mini',
      stream: false,
      max_tokens: 32,
      messages: [{ role: 'user', content: `post-trip-bypass-check` }],
    },
    { 'x-session-id': sessionId, 'x-mock-ttft-ms': '0' },
  )

  const metricsAfterCb = await getMetricsText()
  const tripsAfter = parseMetric(metricsAfterCb, 'metergw_circuit_breaker_trips_total')

  console.log(`\n[B] Primary Fault Injection -> Transparent Fallback -> Circuit OPEN`)
  console.log(`  Primary node targeted                : ${primaryOrigin} (${primaryNodeId})`)
  console.log(`  Fallback HTTP 200 on 500s (expect 5) : ${fallbackSuccess}/5 -> ${Array.from(fallbackTargets).join(', ')}`)
  console.log(`  Circuit Breaker Trips Δ (expect 1)   : ${tripsAfter - tripsBefore}`)
  console.log(
    `  Post-trip clean request bypassed pri : ${postTripProbe.status === 200 && postTripProbe.upstream !== primaryOrigin} (routed to ${postTripProbe.upstream})`,
  )

  // -----------------------------------------------------------------------
  // 子实验 C：客户端流中途断连 -> 立刻 abort 上游 + 记 499 + 不触发熔断
  // -----------------------------------------------------------------------
  const abortsBefore = parseMetric(metricsAfterCb, 'metergw_client_aborts_total')
  const tripsBeforeAbort = tripsAfter

  const abortRes = await runMidStreamAbort()
  // 等待异步结算落库
  await new Promise((r) => setTimeout(r, 800))

  const metricsAfterAbort = await getMetricsText()
  const abortsAfter = parseMetric(metricsAfterAbort, 'metergw_client_aborts_total')
  const tripsAfterAbort = parseMetric(metricsAfterAbort, 'metergw_circuit_breaker_trips_total')

  const latestAbortedLog = await prisma.requestLog.findFirst({
    where: { httpStatus: 499 },
    orderBy: { id: 'desc' },
  })

  console.log(`\n[C] Mid-Stream Client Abort`)
  console.log(`  Client received chunks before kill   : ${abortRes.chunksBeforeAbort} (HTTP ${abortRes.status})`)
  console.log(`  metergw_client_aborts_total Δ        : ${abortsAfter - abortsBefore}`)
  console.log(`  Circuit trips during abort (exp 0)   : ${tripsAfterAbort - tripsBeforeAbort}`)
  console.log(
    `  DB request_logs 499 record           : ${latestAbortedLog ? `id=${latestAbortedLog.id} httpStatus=${latestAbortedLog.httpStatus} totalTokens=${latestAbortedLog.totalTokens} costMicros=${latestAbortedLog.costMicros} latencyMs=${latestAbortedLog.latencyMs}` : 'NOT FOUND'}`,
  )

  // -----------------------------------------------------------------------
  // 子实验 D：Prometheus /metrics 完整性检查
  // -----------------------------------------------------------------------
  const requiredMetrics = [
    'metergw_requests_total',
    'metergw_ttft_ms_bucket',
    'metergw_request_latency_ms_bucket',
    'metergw_circuit_breaker_trips_total',
    'metergw_client_aborts_total',
    'metergw_backpressure_timeouts_total',
  ]
  const missing = requiredMetrics.filter((m) => !metricsAfterAbort.includes(m))
  console.log(`\n[D] Prometheus /metrics Verification`)
  console.log(`  Missing metrics (expect 0)           : ${missing.length === 0 ? 'NONE (all present)' : missing.join(', ')}`)

  const allPassed =
    affinityUpstreams.size === 1 &&
    cacheHits === 7 &&
    fallbackSuccess === 5 &&
    tripsAfter - tripsBefore >= 1 &&
    postTripProbe.status === 200 &&
    postTripProbe.upstream !== primaryOrigin &&
    abortsAfter - abortsBefore >= 1 &&
    tripsAfterAbort === tripsBeforeAbort &&
    Boolean(latestAbortedLog) &&
    missing.length === 0

  console.log(`\nOVERALL EXP 5 STATUS: ${allPassed ? 'PASS' : 'FAIL'}`)
  if (!allPassed) process.exitCode = 1
}

main()
  .catch((err) => {
    console.error(err)
    process.exit(1)
  })
  .finally(async () => {
    await prisma.$disconnect()
  })
