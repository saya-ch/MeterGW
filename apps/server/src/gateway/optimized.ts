import type { FastifyReply, FastifyRequest } from 'fastify'
import { publishBillingEvent } from '../billing/stream.js'
import { config } from '../config/env.js'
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

// =========================================================================
// Phase 2 Step 4：Optimized 高并发数据面处理器
//
// 完整热路径（零 MySQL 同步读写）：
//   1. Redis 缓存鉴权（mgw_ 前缀校验 / 空值防穿透 / Singleflight / Fail-Closed 503）
//   2. Redis 缓存模型定价与能力 -> 上下文窗口 & reasoning effort Fail-Fast 校验 (400)
//   3. 单次 Redis Lua 原子执行：Key+Tenant 两级限流 (429) -> 原子预扣最坏额度 (402)
//   4. 透明透传上游（Chat Completions & Responses 双协议 + 三级 usage 兜底）
//   5. 仅 XADD 写入 stream:billing 异步批量结算（上游错误或中途异常发 RELEASED 全额退款）
// =========================================================================

function extractBearerKey(authHeader: string | undefined): string | null {
  if (!authHeader || !authHeader.startsWith('Bearer ')) return null
  return authHeader.slice('Bearer '.length).trim()
}

function estimatePromptTokens(body: Record<string, unknown>): number {
  const raw = JSON.stringify(body.messages ?? body.input ?? '')
  return Math.max(4, Math.ceil(raw.length / 4))
}

function resolveRequestedMaxOutput(body: Record<string, unknown>, modelCfg: CachedModelConfig): number {
  const raw = body.max_output_tokens ?? body.max_completion_tokens ?? body.max_tokens
  if (typeof raw === 'number' && Number.isFinite(raw) && raw > 0) {
    return Math.min(Math.floor(raw), modelCfg.maxOutputTokens)
  }
  // 未传 max_tokens 时按模型上限兜底（并封顶 4096 防止 393k 超长输出模型把预扣瞬间锁死）
  return Math.min(modelCfg.maxOutputTokens, 4096)
}

function extractRequestedEffort(body: Record<string, unknown>): string | null {
  if (typeof body.reasoning_effort === 'string') return body.reasoning_effort
  if (typeof body.effort === 'string') return body.effort
  const reasoning = body.reasoning as Record<string, unknown> | undefined
  if (typeof reasoning?.effort === 'string') return reasoning.effort
  return null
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

  // 1. Redis 缓存鉴权（Redis 不可用严格 Fail-Closed 返回 503）
  let apiKey
  try {
    apiKey = await getApiKeyCached(rawKey)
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

  const body = (request.body ?? {}) as Record<string, unknown>
  const modelName = typeof body.model === 'string' ? body.model : ''
  if (!modelName) {
    return reply.code(400).send({
      error: { message: 'Missing required field: model', type: 'invalid_request_error', code: 'missing_model' },
    })
  }

  // 2. Redis 缓存获取模型定价、能力与上游列表
  let modelCfg: CachedModelConfig | null
  try {
    modelCfg = await getModelConfigCached(modelName)
  } catch (err) {
    if (err instanceof CacheUnavailableError) {
      return reply.code(503).send({
        error: { message: 'Gateway cache unavailable (fail-closed)', type: 'server_error', code: 'cache_unavailable' },
      })
    }
    throw err
  }

  if (!modelCfg || modelCfg.status !== 'ACTIVE') {
    return reply.code(404).send({
      error: { message: `Model not found: ${modelName}`, type: 'invalid_request_error', code: 'model_not_found' },
    })
  }

  // 3. 硬边界与能力 Fail-Fast 校验（早于限流与预扣，不浪费配额与上游连接）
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

  const upstreamBase = modelCfg.upstreams[0]
  if (!upstreamBase) {
    return reply.code(503).send({
      error: { message: 'No upstream configured for model', type: 'server_error', code: 'no_upstream' },
    })
  }

  // 4. 计算最坏情况预扣金额（锁定本次请求单价快照，中途改价不影响在途结算）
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
      error: {
        message: 'Insufficient tenant balance',
        type: 'billing_error',
        code: 'insufficient_balance',
      },
    })
  }

  const isStream = body.stream === true
  const upstreamPath = endpoint === 'responses' ? '/v1/responses' : '/v1/chat/completions'
  const forwardBody: Record<string, unknown> =
    endpoint === 'chat_completions' && isStream
      ? {
          ...body,
          stream_options: {
            ...((body.stream_options as Record<string, unknown> | undefined) ?? {}),
            include_usage: true,
          },
        }
      : body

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

  let upstreamRes: Response
  try {
    upstreamRes = await fetch(`${upstreamBase}${upstreamPath}`, {
      method: 'POST',
      headers: forwardHeaders,
      body: JSON.stringify(forwardBody),
    })
  } catch (err) {
    // 上游网络异常：异步全额 RELEASED 退回预扣
    const latencyMs = Date.now() - startedAt
    void publishBillingEvent({
      requestId,
      tenantId: apiKey.tenantId,
      apiKeyId: apiKey.id,
      model: modelName,
      upstream: upstreamBase,
      httpStatus: 502,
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
    request.log.error({ err, requestId, upstream: upstreamBase }, 'Upstream fetch failed')
    return reply.code(502).send({
      error: { message: 'Upstream connection failed', type: 'server_error', code: 'upstream_unreachable' },
    })
  }

  if (!upstreamRes.ok) {
    const errText = await upstreamRes.text()
    const latencyMs = Date.now() - startedAt
    // 上游返回非 2xx：全额 RELEASED 退回预扣
    void publishBillingEvent({
      requestId,
      tenantId: apiKey.tenantId,
      apiKeyId: apiKey.id,
      model: modelName,
      upstream: upstreamBase,
      httpStatus: upstreamRes.status,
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

    return reply
      .code(upstreamRes.status)
      .header('content-type', upstreamRes.headers.get('content-type') ?? 'application/json')
      .send(errText)
  }

  let usage: ParsedUsage = { promptTokens: 0, cachedPromptTokens: 0, completionTokens: 0, reasoningTokens: 0 }
  let ttftMs = 0

  if (!isStream) {
    const json = (await upstreamRes.json()) as Record<string, unknown>
    ttftMs = Date.now() - startedAt
    usage = mergeUsageNonZero(usage, parseUsageObject(json.usage))

    const actualMicros = calculateCostMicros({ ...usage, ...priceSnapshot })
    const latencyMs = Date.now() - startedAt

    await publishBillingEvent({
      requestId,
      tenantId: apiKey.tenantId,
      apiKeyId: apiKey.id,
      model: modelName,
      upstream: upstreamBase,
      httpStatus: 200,
      status: 'SETTLED',
      ttftMs,
      latencyMs,
      reservedMicros: reservedMicros.toString(),
      actualMicros: actualMicros.toString(),
      ...usage,
    })

    return reply.code(200).send(json)
  }

  // 流式 SSE 透明转发 + 三级 usage 兜底 + 异步入队结算
  reply.hijack()
  const res = reply.raw
  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'x-request-id': requestId,
  })

  const reader = upstreamRes.body?.getReader()
  const decoder = new TextDecoder()
  let sseBuffer = ''
  let endReason: StreamEndReason = 'eof'
  let fallbackOutputChars = 0
  let fallbackToolCallCount = 0

  try {
    if (reader) {
      while (true) {
        const { done, value } = await reader.read()
        if (done) break
        if (ttftMs === 0) ttftMs = Date.now() - startedAt

        res.write(value)

        sseBuffer += decoder.decode(value, { stream: true })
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
            // ignore partial non-JSON line
          }
        }
      }
    }
  } catch (err) {
    // F8：已吐部分 chunk 后上游中途断流 -> 发送 SSE error 事件并全额 RELEASED 退款
    endReason = 'upstream_error'
    request.log.error({ err, requestId, upstream: upstreamBase }, 'Upstream stream interrupted')
    if (!res.writableEnded) {
      res.write(
        `data: ${JSON.stringify({ error: { type: 'upstream_stream_interrupted', request_id: requestId } })}\n\n`,
      )
    }
  }

  if (!res.writableEnded) {
    res.end()
  }

  const latencyMs = Date.now() - startedAt

  if (endReason === 'upstream_error') {
    await publishBillingEvent({
      requestId,
      tenantId: apiKey.tenantId,
      apiKeyId: apiKey.id,
      model: modelName,
      upstream: upstreamBase,
      httpStatus: 502,
      status: 'RELEASED',
      ttftMs,
      latencyMs,
      reservedMicros: reservedMicros.toString(),
      actualMicros: '0',
      promptTokens: 0,
      cachedPromptTokens: 0,
      completionTokens: 0,
      reasoningTokens: 0,
    })
    return
  }

  // 三级兜底：若上游未吐 usage，按估算补齐防止 0 元白嫖
  if (usage.promptTokens === 0 && usage.completionTokens === 0 && (fallbackOutputChars > 0 || fallbackToolCallCount > 0)) {
    usage = {
      promptTokens: estPromptTokens,
      cachedPromptTokens: 0,
      completionTokens: Math.max(1, Math.ceil(fallbackOutputChars / 4) + fallbackToolCallCount * 7),
      reasoningTokens: 0,
    }
  }

  const actualMicros = calculateCostMicros({ ...usage, ...priceSnapshot })

  // 仅发 Redis Stream，零 MySQL 同步等待！
  await publishBillingEvent({
    requestId,
    tenantId: apiKey.tenantId,
    apiKeyId: apiKey.id,
    model: modelName,
    upstream: upstreamBase,
    httpStatus: 200,
    status: 'SETTLED',
    ttftMs,
    latencyMs,
    reservedMicros: reservedMicros.toString(),
    actualMicros: actualMicros.toString(),
    ...usage,
  })
}
