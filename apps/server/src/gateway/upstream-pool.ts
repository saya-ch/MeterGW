import { createHash } from 'node:crypto'
import { Pool } from 'undici'
import { config } from '../config/env.js'

// =========================================================================
// Phase 3 Step 1：undici Keep-Alive 连接池 + Rendezvous Hash 会话亲和 + 熔断器
//
// 核心机制：
//   1. undici Pool（按上游 Origin 独立池化）：
//      - 复用 TCP/TLS 连接，省去频繁三次握手与 TIME_WAIT 端口耗尽
//      - 显式分层超时：connectTimeout / headersTimeout(TTFT) / bodyTimeout(流式空闲)
//      - keepAliveTimeout 设为 4s（略小于上游默认 5s，防复用到半关闭连接）
//   2. 等权 Rendezvous Hash（HRW，按 sha256(affinityKey:upstream) 降序排列，不含异构节点权重）：
//      - 同 X-Session-Id（或首条消息前缀）稳定路由到同一健康上游，保 KV Cache 命中
//      - 首选节点熔断 OPEN 时自动顺延漂移到次优健康节点
//   3. 单上游独立熔断器（CLOSED / OPEN / HALF_OPEN）：
//      - 仅上游建连失败、TTFT 超时、429/5xx、流中途报错计入熔断失败
//      - 客户端 4xx、客户端断连、慢客户端背压超时绝不计入熔断
//      - HALF_OPEN 单飞探测位仅在真正发起请求前原子占位，收到中性 4xx 或异常退出必释放，防永久死锁
//      - 504/524 超时不自动切备重试（防上游已执行造成双倍计费）
// =========================================================================

export type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN'

interface CircuitRecord {
  state: CircuitState
  consecutiveFailures: number
  openedAtMs: number
  halfOpenInFlight: boolean
  halfOpenStartedAtMs: number
  windowEvents: Array<{ ts: number; ok: boolean }>
}

const FAILURE_THRESHOLD = 5
const WINDOW_MS = 30_000
const MIN_WINDOW_SAMPLES = 10
const OPEN_COOLDOWN_MS = 30_000
// 兜底保护：单飞探测位最长持有时间，防极端异常路径遗漏释放导致 HALF_OPEN 永久卡死
const HALF_OPEN_PROBE_TIMEOUT_MS = config.connectTimeoutMs + config.ttftTimeoutMs + config.streamIdleTimeoutMs

const pools = new Map<string, Pool>()
const circuits = new Map<string, CircuitRecord>()

const MAX_HTTP1_CONNECTIONS = Math.max(50, Number(process.env.UPSTREAM_MAX_CONNECTIONS ?? 4096))
const MAX_H2_CONNECTIONS = Math.max(1, Number(process.env.UPSTREAM_H2_CONNECTIONS ?? 32))

export function getUpstreamPool(upstreamOrigin: string): Pool {
  let pool = pools.get(upstreamOrigin)
  if (!pool) {
    const isHttps = upstreamOrigin.startsWith('https://')
    pool = new Pool(upstreamOrigin, {
      // HTTPS 走 HTTP/2 ALPN 多路复用（必须显式 pipelining=100 且请求层传 idempotent:true，
      // 否则 undici client-h2.js:197 会把 POST 串行锁死为单连接 1 流）；
      // HTTP/1.1 明文上游每条活跃 SSE 独占 1 条 TCP，保持 pipelining=1
      connections: isHttps ? MAX_H2_CONNECTIONS : MAX_HTTP1_CONNECTIONS,
      ...(isHttps ? { allowH2: true, pipelining: 100, maxConcurrentStreams: 100 } : { pipelining: 1 }),
      keepAliveTimeout: 4_000,
      keepAliveMaxTimeout: 30_000,
      connectTimeout: config.connectTimeoutMs,
      headersTimeout: config.ttftTimeoutMs,
      bodyTimeout: config.streamIdleTimeoutMs,
    })
    pools.set(upstreamOrigin, pool)
  }
  return pool
}

export async function closeAllUpstreamPools(): Promise<void> {
  await Promise.allSettled(Array.from(pools.values()).map((p) => p.close()))
  pools.clear()
}

function getCircuit(upstream: string): CircuitRecord {
  let rec = circuits.get(upstream)
  if (!rec) {
    rec = {
      state: 'CLOSED',
      consecutiveFailures: 0,
      openedAtMs: 0,
      halfOpenInFlight: false,
      halfOpenStartedAtMs: 0,
      windowEvents: [],
    }
    circuits.set(upstream, rec)
  }
  return rec
}

export function getCircuitState(upstream: string, now = Date.now()): CircuitState {
  const rec = getCircuit(upstream)
  if (rec.state === 'OPEN' && now - rec.openedAtMs >= OPEN_COOLDOWN_MS) {
    rec.state = 'HALF_OPEN'
    rec.halfOpenInFlight = false
    rec.halfOpenStartedAtMs = 0
  } else if (
    rec.state === 'HALF_OPEN' &&
    rec.halfOpenInFlight &&
    now - rec.halfOpenStartedAtMs >= HALF_OPEN_PROBE_TIMEOUT_MS
  ) {
    rec.halfOpenInFlight = false
    rec.halfOpenStartedAtMs = 0
  }
  return rec.state
}

/**
 * 纯读判断该上游当前是否可路由（无副作用，绝不修改 halfOpenInFlight）
 */
export function canRouteToUpstream(upstream: string, now = Date.now()): boolean {
  const state = getCircuitState(upstream, now)
  const rec = getCircuit(upstream)
  if (state === 'CLOSED') return true
  if (state === 'OPEN') return false
  return !rec.halfOpenInFlight
}

/**
 * 在真正派发请求前原子获取路由许可；仅 HALF_OPEN 时占用单飞探测位。
 * 调用方若最终未触发 recordUpstreamSuccess / recordUpstreamFailure（例如收到中性客户端 4xx），
 * 必须调用 releaseHalfOpenProbe 归还探测位。
 */
export function tryAcquireUpstreamSlot(
  upstream: string,
  now = Date.now(),
): { allowed: boolean; isHalfOpenProbe: boolean } {
  const state = getCircuitState(upstream, now)
  const rec = getCircuit(upstream)
  if (state === 'CLOSED') {
    return { allowed: true, isHalfOpenProbe: false }
  }
  if (state === 'OPEN') {
    return { allowed: false, isHalfOpenProbe: false }
  }
  if (!rec.halfOpenInFlight) {
    rec.halfOpenInFlight = true
    rec.halfOpenStartedAtMs = now
    return { allowed: true, isHalfOpenProbe: true }
  }
  return { allowed: false, isHalfOpenProbe: false }
}

/**
 * 归还 HALF_OPEN 单飞探测位（用于中性客户端 4xx 或异常未结算路径，防止死锁）
 */
export function releaseHalfOpenProbe(upstream: string): void {
  const rec = getCircuit(upstream)
  if (rec.state === 'HALF_OPEN' && rec.halfOpenInFlight) {
    rec.halfOpenInFlight = false
    rec.halfOpenStartedAtMs = 0
  }
}

export function recordUpstreamSuccess(upstream: string): void {
  const rec = getCircuit(upstream)
  const now = Date.now()
  rec.state = 'CLOSED'
  rec.consecutiveFailures = 0
  rec.halfOpenInFlight = false
  rec.halfOpenStartedAtMs = 0
  rec.windowEvents.push({ ts: now, ok: true })
  pruneWindow(rec, now)
}

/**
 * 记录上游故障，返回 true 表示本次触发了熔断跳开 (CLOSED/HALF_OPEN -> OPEN)
 */
export function recordUpstreamFailure(upstream: string): boolean {
  const rec = getCircuit(upstream)
  const now = Date.now()
  rec.consecutiveFailures++
  rec.windowEvents.push({ ts: now, ok: false })
  pruneWindow(rec, now)

  if (rec.state === 'HALF_OPEN') {
    rec.state = 'OPEN'
    rec.openedAtMs = now
    rec.halfOpenInFlight = false
    rec.halfOpenStartedAtMs = 0
    return true
  }

  const total = rec.windowEvents.length
  const failed = rec.windowEvents.filter((e) => !e.ok).length
  const hitErrorRate = total >= MIN_WINDOW_SAMPLES && failed / total >= 0.5

  if (rec.state === 'CLOSED' && (rec.consecutiveFailures >= FAILURE_THRESHOLD || hitErrorRate)) {
    rec.state = 'OPEN'
    rec.openedAtMs = now
    rec.halfOpenInFlight = false
    rec.halfOpenStartedAtMs = 0
    return true
  }
  return false
}

function pruneWindow(rec: CircuitRecord, now: number): void {
  const cutoff = now - WINDOW_MS
  while (rec.windowEvents.length > 0 && rec.windowEvents[0]!.ts < cutoff) {
    rec.windowEvents.shift()
  }
}

/**
 * 等权 Rendezvous Hash（HRW，不含异构节点权重）
 * 对所有候选上游按 sha256(affinityKey + ":" + upstream) 降序排列：
 * - 同会话永远命中同一首选节点，最大化上游 Prefix KV Cache 命中率
 * - 首选节点熔断 OPEN 时，自动顺延到次优健康节点，且不扰动其他会话的映射
 */
export function rankUpstreamsByAffinity(upstreams: string[], affinityKey: string): string[] {
  if (upstreams.length <= 1) return [...upstreams]
  return [...upstreams]
    .map((u) => ({
      upstream: u,
      score: createHash('sha256').update(`${affinityKey}:${u}`).digest('hex'),
    }))
    .sort((a, b) => (a.score < b.score ? 1 : a.score > b.score ? -1 : 0))
    .map((x) => x.upstream)
}

/**
 * 判断 HTTP 状态码是否允许在“尚未吐出首包前”无感切备用上游重试：
 * - 429 / 500 / 502 / 503 允许切换重试
 * - 504 / 524 禁止重试（上游可能已执行完毕，重试会导致双倍上游计费）
 * - 4xx（非 429）客户端自身错误禁止重试
 */
export function isRetryableUpstreamStatus(status: number): boolean {
  return status === 429 || status === 500 || status === 502 || status === 503
}

/**
 * 判断该 HTTP 状态码是否应计入上游熔断失败（4xx 客户端错不计入）
 */
export function shouldCountCircuitFailure(status: number): boolean {
  return status === 429 || status >= 500
}

export function resetAllCircuitsForTest(): void {
  circuits.clear()
}
