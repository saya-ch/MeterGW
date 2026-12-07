import type { FastifyReply, FastifyRequest } from 'fastify'
import type { ServerResponse } from 'node:http'
import { publishBillingEvent } from '../billing/stream.js'
import { config } from '../config/env.js'
import {
  backpressureTimeoutsTotal,
  circuitBreakerTripsTotal,
  clientAbortsTotal,
  latencyHistogram,
  requestsTotal,
  ttftHistogram,
} from '../infra/metrics.js'
import { calculateCostMicros } from '../infra/prisma.js'
import { admitAndReserve } from '../lua/quota-limiter.js'
import {
  mergeUsageNonZero,
  parseUsageObject,
  type EndpointKind,
  type ParsedUsage,
  type StreamEndReason,
} from './baseline.js'
import { CacheUnavailableError, getApiKeyCached, getModelConfigCached, type CachedModelConfig } from './cache.js'
import { estimateTokensWeightedCharset } from './token-estimator.js'
import {
  getUpstreamPool,
  isRetryableUpstreamStatus,
  rankUpstreamsByAffinity,
  recordUpstreamFailure,
  recordUpstreamSuccess,
  releaseHalfOpenProbe,
  shouldCountCircuitFailure,
  tryAcquireUpstreamSlot,
} from './upstream-pool.js'

// =========================================================================
// Phase 3：生产级高并发数据面（Optimized Gateway）
//
// 完整能力闭环：
//   1. Redis 缓存鉴权 & 模型路由 + 上下文/能力 Fail-Fast (400)
//   2. 单次 Redis Lua 两级限流 (429) + 原子预扣 (402) + Cluster 同槽安全
//   3. Rendezvous Hash 会话亲和路由（保上游 KV Cache 命中）+ 单上游独立熔断器 + Fallback
//   4. undici Keep-Alive 连接池 + 分层超时（connect / TTFT / stream idle）
//   5. SSE 端到端背压控流（防慢客户端打爆 V8 堆内存 OOM）+ AbortController 断连即时止损
//   6. 异步 Redis Stream 批量结算 + Prometheus /metrics 指标埋点
// =========================================================================

// 跟踪在途 SSE 连接，供优雅停机（SIGTERM）精确排空与超时强制中止
const activeStreamControllers = new Set<AbortController>()

export function getActiveStreamCount(): number {
  return activeStreamControllers.size
}

export function abortAllActiveStreams(): void {
  for (const ac of activeStreamControllers) {
    ac.abort()
  }
}

function extractBearerKey(authHeader: string | undefined): string | null {
  if (!authHeader || !authHeader.startsWith('Bearer ')) return null
  return authHeader.slice('Bearer '.length).trim()
}

function estimatePromptTokens(body: Record<string, unknown>): number {
  return estimateTokensWeightedCharset(body, 1.15)
}

function resolveRequestedMaxOutput(body: Record<string, unknown>, modelCfg: CachedModelConfig): number {
  const raw = body.max_output_tokens ?? body.max_completion_tokens ?? body.max_tokens
  if (typeof raw === 'number' && Number.isFinite(raw) && raw > 0) {
    return Math.min(Math.floor(raw), modelCfg.maxOutputTokens)
  }
  return Math.min(modelCfg.maxOutputTokens, 4096)
}

function extractRequestedEffort(body: Record<string, unknown>): string | null {
  if (typeof body.reasoning_effort === 'string') return body.reasoning_effort
  if (typeof body.effort === 'string') return body.effort
  const reasoning = body.reasoning as Record<string, unknown> | undefined
  if (typeof reasoning?.effort === 'string') return reasoning.effort
  return null
}

function extractAffinityKey(request: FastifyRequest, body: Record<string, unknown>, tenantId: number): string {
  const headerSession = request.headers['x-session-id']
  if (typeof headerSession === 'string' && headerSession.trim().length > 0) {
    return `sess:${headerSession.trim()}`
  }
  // 缺省按首条消息前缀做亲和键，尽量提高同一 system prompt 的上游 KV Cache 命中率
  const msgs = body.messages as Array<{ content?: unknown }> | undefined
  const firstContent = typeof msgs?.[0]?.content === 'string' ? msgs[0].content.slice(0, 128) : ''
  return firstContent ? `prefix:${tenantId}:${firstContent}` : `req:${request.id}`
}

/**
 * 端到端背压等待：当 res.write() 返回 false（内核发送缓冲区满）时，
 * 暂停向上游拉取新数据并等待 drain；若超过 timeoutMs 仍未排空则判定慢客户端超时。
 */
function waitForDrainOrTimeout(res: ServerResponse, timeoutMs: number): Promise<'drained' | 'closed' | 'timeout'> {
  return new Promise((resolve) => {
    if (res.destroyed || res.writableEnded) {
      resolve('closed')
      return
    }
    const timer = setTimeout(() => {
      cleanup()
      resolve('timeout')
    }, timeoutMs)

    const onDrain = () => {
      cleanup()
      resolve('drained')
    }
    const onClose = () => {
      cleanup()
      resolve('closed')
    }
    const cleanup = () => {
      clearTimeout(timer)
      res.off('drain', onDrain)
      res.off('close', onClose)
    }

    res.once('drain', onDrain)
    res.once('close', onClose)
  })
}

export async function handleOptimizedProxy(
  request: FastifyRequest,
  reply: FastifyReply,
  endpoint: EndpointKind,
): Promise<unknown> {
  const startedAt = Date.now()
  const requestId = request.id

  const rawKey = extractBearerKey(request.headers.authorization)
  if (!rawKey) {
    return reply.code(401).send({
      error: { message: 'Invalid or missing API key', type: 'authentication_error', code: 'invalid_api_key' },
    })
  }

  const body = (request.body ?? {}) as Record<string, unknown>
  const modelName = typeof body.model === 'string' ? body.model : ''
  if (!modelName) {
    return reply.code(400).send({
      error: { message: 'Missing required field: model', type: 'invalid_request_error', code: 'missing_model' },
    })
  }

  // 1 & 2. 并行 Redis 缓存鉴权 + 模型配置查询（省去 1 次串行 RTT，Fail-Closed 503）
  let apiKey
  let modelCfg: CachedModelConfig | null
  try {
    ;[apiKey, modelCfg] = await Promise.all([getApiKeyCached(rawKey), getModelConfigCached(modelName)])
  } catch (err) {
    if (err instanceof CacheUnavailableError) {
      return reply.code(503).send({
        error: { message: 'Gateway cache unavailable (fail-closed)', type: 'server_error', code: 'cache_unavailable' },
      })
    }
    throw err
  }

  if (!apiKey || apiKey.status !== 'ACTIVE') {
    return reply.code(401).send({
      error: { message: 'API key revoked or not found', type: 'authentication_error', code: 'invalid_api_key' },
    })
  }

  if (!modelCfg || modelCfg.status !== 'ACTIVE') {
    return reply.code(404).send({
      error: { message: `Model not found: ${modelName}`, type: 'invalid_request_error', code: 'model_not_found' },
    })
  }

  // 3. 硬边界与能力 Fail-Fast 校验（早于限流与预扣）
  const estPromptTokens = estimatePromptTokens(body)
  const maxOutputTokens = resolveRequestedMaxOutput(body, modelCfg)
  if (estPromptTokens + maxOutputTokens > modelCfg.contextWindowTokens) {
    return reply.code(400).send({
      error: {
        message: `Estimated tokens (${estPromptTokens + maxOutputTokens}) exceed context window (${modelCfg.contextWindowTokens})`,
        type: 'invalid_request_error',
        code: 'context_length_exceeded',
      },
    })
  }

  const requestedEffort = extractRequestedEffort(body)
  if (requestedEffort) {
    const reasoningCap = modelCfg.capabilities.reasoning
    if (!reasoningCap?.supported || !reasoningCap.efforts?.includes(requestedEffort)) {
      return reply.code(400).send({
        error: {
          message: `Model ${modelName} does not support reasoning effort '${requestedEffort}'`,
          type: 'invalid_request_error',
          code: 'unsupported_reasoning_effort',
        },
      })
    }
  }

  if (modelCfg.upstreams.length === 0) {
    return reply.code(503).send({
      error: { message: 'No upstream configured for model', type: 'server_error', code: 'no_upstream' },
    })
  }

  // 4. 锁定单价快照 & 预扣最坏情况额度
  const priceSnapshot = {
    inputPriceMicrosPer1k: modelCfg.inputPriceMicrosPer1k,
    cachedInputPriceMicrosPer1k: modelCfg.cachedInputPriceMicrosPer1k,
    outputPriceMicrosPer1k: modelCfg.outputPriceMicrosPer1k,
  }
  const reservedMicros = calculateCostMicros({
    promptTokens: estPromptTokens,
    cachedPromptTokens: 0,
    completionTokens: maxOutputTokens,
    ...priceSnapshot,
  })

  // 5. 单次 Redis Lua 原子准入：两级限流 (429) -> 原子预扣 (402)
  let admit
  try {
    admit = await admitAndReserve({
      requestId,
      tenantId: apiKey.tenantId,
      apiKeyId: apiKey.id,
      estimatedTokens: estPromptTokens + maxOutputTokens,
      keyRpmLimit: apiKey.keyRpmLimit,
      keyTpmLimit: apiKey.keyTpmLimit,
      tenantRpmLimit: apiKey.tenantRpmLimit,
      tenantTpmLimit: apiKey.tenantTpmLimit,
      reservedMicros,
      snapshotJson: JSON.stringify({
        apiKeyId: apiKey.id,
        model: modelName,
        inputPrice: priceSnapshot.inputPriceMicrosPer1k.toString(),
        cachedInputPrice: priceSnapshot.cachedInputPriceMicrosPer1k.toString(),
        outputPrice: priceSnapshot.outputPriceMicrosPer1k.toString(),
      }),
    })
  } catch (err) {
    request.log.error({ err, requestId }, 'Redis Lua admission failed (fail-closed)')
    return reply.code(503).send({
      error: { message: 'Billing admission unavailable (fail-closed)', type: 'server_error', code: 'billing_unavailable' },
    })
  }

  if (!admit.ok) {
    const code = admit.code === 'RATE_LIMITED' ? 429 : 402
    requestsTotal.inc({ model: modelName, upstream: 'none', status: String(code), mode: 'optimized' })
    if (admit.code === 'RATE_LIMITED') {
      return reply
        .code(429)
        .header('Retry-After', String(admit.retryAfterSec))
        .send({
          error: {
            message: `Rate limit exceeded (${admit.scope})`,
            type: 'rate_limit_error',
            code: 'rate_limit_exceeded',
          },
        })
    }
    return reply.code(402).send({
      error: { message: 'Insufficient tenant balance', type: 'billing_error', code: 'insufficient_balance' },
    })
  }

  const isStream = body.stream === true
  const upstreamPath = endpoint === 'responses' ? '/v1/responses' : '/v1/chat/completions'
  const forwardBodyStr = JSON.stringify(
    endpoint === 'chat_completions' && isStream
      ? {
          ...body,
          stream_options: {
            ...((body.stream_options as Record<string, unknown> | undefined) ?? {}),
            include_usage: true,
          },
        }
      : body,
  )

  const forwardHeaders: Record<string, string> = {
    'content-type': 'application/json',
    authorization: `Bearer ${config.upstreamApiKey}`,
    'x-request-id': requestId,
  }
  for (const [k, v] of Object.entries(request.headers)) {
    if (k.startsWith('x-mock-') && typeof v === 'string') {
      forwardHeaders[k] = v
    }
  }

  // 6. 等权 Rendezvous Hash 会话亲和排序 + 惰性熔断占位 + 最多 1 次 Fallback 切换（仅未吐首包前允许）
  const affinityKey = extractAffinityKey(request, body, apiKey.tenantId)
  const rankedUpstreams = rankUpstreamsByAffinity(modelCfg.upstreams, affinityKey)

  const releaseAll = async (httpStatus: number, upstream: string) => {
    const latencyMs = Date.now() - startedAt
    requestsTotal.inc({ model: modelName, upstream, status: String(httpStatus), mode: 'optimized' })
    latencyHistogram.observe({ model: modelName, upstream, status: String(httpStatus) }, latencyMs)
    await publishBillingEvent({
      requestId,
      tenantId: apiKey.tenantId,
      apiKeyId: apiKey.id,
      model: modelName,
      upstream,
      httpStatus,
      status: 'RELEASED',
      ttftMs: latencyMs,
      latencyMs,
      reservedMicros: reservedMicros.toString(),
      actualMicros: '0',
      promptTokens: 0,
      cachedPromptTokens: 0,
      completionTokens: 0,
      reasoningTokens: 0,
    }).catch(() => {})
  }

  const abortController = new AbortController()
  let selectedUpstream = rankedUpstreams[0] ?? 'circuit_open'
  let upstreamRes: Awaited<ReturnType<ReturnType<typeof getUpstreamPool>['request']>> | null = null
  let acquiredHalfOpenUpstream: string | null = null
  let lastErrStatus = 502
  let lastErrBody = JSON.stringify({ error: { message: 'All upstream attempts failed', type: 'server_error' } })
  let lastErrContentType = 'application/json'

  let attemptsMade = 0
  const maxAttempts = 2
  for (const candidate of rankedUpstreams) {
    if (attemptsMade >= maxAttempts) break
    // 仅在真正准备请求该候选上游时原子占用 HALF_OPEN 单飞探测位，绝不在外层 filter 提前占位
    const slot = tryAcquireUpstreamSlot(candidate)
    if (!slot.allowed) continue

    const attempt = attemptsMade
    attemptsMade++
    selectedUpstream = candidate
    const claimedHalfOpen = slot.isHalfOpenProbe
    const pool = getUpstreamPool(candidate)

    try {
      const res = await pool.request({
        path: upstreamPath,
        method: 'POST',
        headers: forwardHeaders,
        body: forwardBodyStr,
        // 仅对 HTTPS HTTP/2 连接池允许并发多路复用 POST；HTTP/1.1 明文池保持 false
        idempotent: candidate.startsWith('https://'),
        signal: abortController.signal,
      })

      if (res.statusCode >= 200 && res.statusCode < 300) {
        upstreamRes = res
        if (claimedHalfOpen) acquiredHalfOpenUpstream = candidate
        break
      }

      const errText = await res.body.text()
      lastErrStatus = res.statusCode
      lastErrBody = errText
      lastErrContentType =
        typeof res.headers['content-type'] === 'string' ? res.headers['content-type'] : 'application/json'

      if (shouldCountCircuitFailure(res.statusCode)) {
        const tripped = recordUpstreamFailure(candidate)
        if (tripped) {
          circuitBreakerTripsTotal.inc({ upstream: candidate })
          request.log.warn({ requestId, upstream: candidate, statusCode: res.statusCode }, 'Circuit breaker tripped OPEN')
        }
      } else if (claimedHalfOpen) {
        // 中性客户端 4xx（非 429）不计入上游故障，必须归还 HALF_OPEN 单飞探测位防死锁
        releaseHalfOpenProbe(candidate)
      }

      // 4xx（非 429）与 504/524 禁止重试切备（防双倍上游计费）
      if (!isRetryableUpstreamStatus(res.statusCode)) {
        break
      }
    } catch (err) {
      lastErrStatus = 502
      const tripped = recordUpstreamFailure(candidate)
      if (tripped) {
        circuitBreakerTripsTotal.inc({ upstream: candidate })
        request.log.warn({ requestId, upstream: candidate }, 'Circuit breaker tripped OPEN on network error')
      }
      request.log.warn({ err, requestId, upstream: candidate, attempt }, 'Upstream request failed, checking fallback')
    }
  }

  if (attemptsMade === 0) {
    await releaseAll(503, 'circuit_open')
    return reply.code(503).send({
      error: { message: 'All upstream nodes are circuit-open', type: 'server_error', code: 'all_upstreams_open' },
    })
  }

  if (!upstreamRes) {
    await releaseAll(lastErrStatus, selectedUpstream)
    return reply.code(lastErrStatus).header('content-type', lastErrContentType).send(lastErrBody)
  }

  let usage: ParsedUsage = { promptTokens: 0, cachedPromptTokens: 0, completionTokens: 0, reasoningTokens: 0 }
  let ttftMs = 0

  // 7A. 非流式响应
  if (!isStream) {
    let json: Record<string, unknown>
    try {
      json = (await upstreamRes.body.json()) as Record<string, unknown>
    } catch (err) {
      const tripped = recordUpstreamFailure(selectedUpstream)
      if (tripped) circuitBreakerTripsTotal.inc({ upstream: selectedUpstream })
      request.log.error({ err, requestId, upstream: selectedUpstream }, 'Failed to read non-stream upstream JSON body')
      await releaseAll(502, selectedUpstream)
      return reply.code(502).send({
        error: { message: 'Upstream returned invalid JSON body', type: 'server_error', code: 'upstream_invalid_json' },
      })
    }
    recordUpstreamSuccess(selectedUpstream)
    ttftMs = Date.now() - startedAt
    usage = mergeUsageNonZero(usage, parseUsageObject(json.usage))

    const actualMicros = calculateCostMicros({ ...usage, ...priceSnapshot })
    const latencyMs = Date.now() - startedAt
    requestsTotal.inc({ model: modelName, upstream: selectedUpstream, status: '200', mode: 'optimized' })
    ttftHistogram.observe({ model: modelName, upstream: selectedUpstream }, ttftMs)
    latencyHistogram.observe({ model: modelName, upstream: selectedUpstream, status: '200' }, latencyMs)

    await publishBillingEvent({
      requestId,
      tenantId: apiKey.tenantId,
      apiKeyId: apiKey.id,
      model: modelName,
      upstream: selectedUpstream,
      httpStatus: 200,
      status: 'SETTLED',
      ttftMs,
      latencyMs,
      reservedMicros: reservedMicros.toString(),
      actualMicros: actualMicros.toString(),
      ...usage,
    })

    return reply.code(200).header('x-metergw-upstream', selectedUpstream).send(json)
  }

  // 7B. 流式 SSE 代理：背压控流 + 客户端断连即时止损 + 三级 usage 兜底
  reply.hijack()
  const res = reply.raw
  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'x-request-id': requestId,
    'x-metergw-upstream': selectedUpstream,
  })

  activeStreamControllers.add(abortController)
  let clientAborted = false
  let backpressureTimedOut = false
  let endReason: StreamEndReason = 'eof'
  let fallbackOutputChars = 0
  let fallbackToolCallCount = 0

  // 严格监听 res.on('close') + !res.writableEnded 捕获客户端中途断连
  const onClientClose = () => {
    if (!res.writableEnded && !backpressureTimedOut) {
      clientAborted = true
      endReason = 'client_gone'
      clientAbortsTotal.inc({ model: modelName })
      abortController.abort()
      request.log.info({ requestId, tenantId: apiKey.tenantId, upstream: selectedUpstream }, 'Client disconnected mid-stream, aborting upstream')
    }
  }
  res.on('close', onClientClose)

  const decoder = new TextDecoder()
  let sseBuffer = ''

  try {
    for await (const rawChunk of upstreamRes.body) {
      if (clientAborted || res.destroyed) break

      const buf = Buffer.isBuffer(rawChunk) ? rawChunk : Buffer.from(rawChunk as Uint8Array)
      if (ttftMs === 0) {
        ttftMs = Date.now() - startedAt
        ttftHistogram.observe({ model: modelName, upstream: selectedUpstream }, ttftMs)
      }

      // 核心背压控流：res.write() 返回 false 说明内核缓冲区满，必须暂停上游拉取等待 drain
      const canContinue = res.write(buf)
      if (!canContinue) {
        const drainOutcome = await waitForDrainOrTimeout(res, config.backpressureTimeoutMs)
        if (drainOutcome === 'timeout') {
          backpressureTimedOut = true
          endReason = 'client_gone'
          backpressureTimeoutsTotal.inc({ model: modelName })
          request.log.warn({ requestId, tenantId: apiKey.tenantId }, 'Slow client backpressure timeout, tearing down stream')
          abortController.abort()
          res.destroy()
          break
        }
        if (drainOutcome === 'closed') {
          clientAborted = true
          endReason = 'client_gone'
          abortController.abort()
          break
        }
      }

      // 增量 SSE 解析（兼容 Chat Completions / Responses API / DeepSeek）
      sseBuffer += decoder.decode(buf, { stream: true })
      const lines = sseBuffer.split('\n')
      sseBuffer = lines.pop() ?? ''

      for (const rawLine of lines) {
        const line = rawLine.trim()
        if (!line || line.startsWith(':') || !line.startsWith('data:')) continue
        const dataStr = line.slice(5).trim()
        if (dataStr === '[DONE]') {
          endReason = 'done'
          continue
        }
        try {
          const parsedChunk = JSON.parse(dataStr) as Record<string, unknown>
          const responseObj = parsedChunk.response as Record<string, unknown> | undefined
          const rawUsage = parsedChunk.usage ?? responseObj?.usage
          usage = mergeUsageNonZero(usage, parseUsageObject(rawUsage))
          if (parsedChunk.type === 'response.completed') {
            endReason = 'done'
          }

          if (typeof parsedChunk.delta === 'string') fallbackOutputChars += parsedChunk.delta.length
          const choices = parsedChunk.choices as Array<Record<string, unknown>> | undefined
          const delta = choices?.[0]?.delta as Record<string, unknown> | undefined
          if (delta) {
            if (typeof delta.content === 'string') fallbackOutputChars += delta.content.length
            if (typeof delta.reasoning_content === 'string') fallbackOutputChars += delta.reasoning_content.length
            const toolCalls = delta.tool_calls as Array<Record<string, unknown>> | undefined
            if (Array.isArray(toolCalls)) {
              for (const tc of toolCalls) {
                if (typeof tc.id === 'string') fallbackToolCallCount++
                const fn = tc.function as Record<string, unknown> | undefined
                if (typeof fn?.arguments === 'string') fallbackOutputChars += fn.arguments.length
              }
            }
          }
        } catch {
          // ignore non-JSON partial chunk
        }
      }
    }
  } catch (err) {
    // 区分：客户端主动断连 / 背压超时（不计入熔断） vs 真正的上游中途断流（计入熔断 + 全额退款）
    if (!clientAborted && !backpressureTimedOut) {
      endReason = 'upstream_error'
      const tripped = recordUpstreamFailure(selectedUpstream)
      if (tripped) circuitBreakerTripsTotal.inc({ upstream: selectedUpstream })
      request.log.error({ err, requestId, upstream: selectedUpstream }, 'Upstream SSE stream interrupted')
      if (!res.writableEnded && !res.destroyed) {
        res.write(
          `data: ${JSON.stringify({ error: { type: 'upstream_stream_interrupted', request_id: requestId } })}\n\n`,
        )
      }
    }
  } finally {
    res.off('close', onClientClose)
    activeStreamControllers.delete(abortController)
    if (!res.writableEnded && !res.destroyed) {
      res.end()
    }
  }

  const latencyMs = Date.now() - startedAt

  // F8：上游中途断流 -> 全额 RELEASED 退款，不向用户收半截坏响应的钱
  if (endReason === 'upstream_error') {
    if (acquiredHalfOpenUpstream) releaseHalfOpenProbe(acquiredHalfOpenUpstream)
    await releaseAll(502, selectedUpstream)
    return
  }

  // 上游自身正常（含客户端断连与慢客户端背压），标记上游健康
  recordUpstreamSuccess(selectedUpstream)
  acquiredHalfOpenUpstream = null

  // 三级 usage 兜底：客户端中途断连或上游未吐 usage 时，按已转发字节估算结算
  if (usage.promptTokens === 0 && usage.completionTokens === 0 && (fallbackOutputChars > 0 || fallbackToolCallCount > 0)) {
    usage = {
      promptTokens: estPromptTokens,
      cachedPromptTokens: 0,
      completionTokens: Math.max(1, Math.ceil(fallbackOutputChars / 4) + fallbackToolCallCount * 7),
      reasoningTokens: 0,
    }
  }

  const httpStatus = clientAborted || backpressureTimedOut ? 499 : 200
  const actualMicros = calculateCostMicros({ ...usage, ...priceSnapshot })

  requestsTotal.inc({ model: modelName, upstream: selectedUpstream, status: String(httpStatus), mode: 'optimized' })
  latencyHistogram.observe({ model: modelName, upstream: selectedUpstream, status: String(httpStatus) }, latencyMs)

  await publishBillingEvent({
    requestId,
    tenantId: apiKey.tenantId,
    apiKeyId: apiKey.id,
    model: modelName,
    upstream: selectedUpstream,
    httpStatus,
    status: 'SETTLED',
    ttftMs,
    latencyMs,
    reservedMicros: reservedMicros.toString(),
    actualMicros: actualMicros.toString(),
    ...usage,
  })
}
