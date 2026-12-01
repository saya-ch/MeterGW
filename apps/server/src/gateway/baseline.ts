import type { FastifyReply, FastifyRequest } from 'fastify'
import { createHash } from 'node:crypto'
import { config } from '../config/env.js'
import { calculateCostMicros, prisma } from '../infra/prisma.js'

// =========================================================================
// Baseline 朴素模式网关处理器（阶段 1 对照基线）
//
// 同时支持 2026 双主流入口：
//   - POST /v1/chat/completions（Chat Completions API）
//   - POST /v1/responses       （OpenAI Responses API）
//
// 吸收 one-api / new-api 调研精华：
//   - StreamEndReason 终态枚举
//   - 三级 usage 兜底：终态帧 usage → 非零字段合并 → 累计输出文本估算兜底
//
// 刻意保留朴素实现（无 Redis 缓存、无 Lua 预扣、同步 MySQL 事务写账本与日志），
// 用于在实验 1 中测出客观的 Baseline QPS / P99 基线。
// =========================================================================

export type EndpointKind = 'chat_completions' | 'responses'
export type StreamEndReason = 'done' | 'eof' | 'client_gone' | 'upstream_error'

export interface ParsedUsage {
  promptTokens: number
  cachedPromptTokens: number
  completionTokens: number
  reasoningTokens: number
}

function sha256(input: string): string {
  return createHash('sha256').update(input).digest('hex')
}

function extractBearerKey(authHeader: string | undefined): string | null {
  if (!authHeader || !authHeader.startsWith('Bearer ')) return null
  const raw = authHeader.slice('Bearer '.length).trim()
  return raw.startsWith('mgw_') && raw.length >= 16 ? raw : null
}

/**
 * 统一兼容 Chat Completions / Responses API / DeepSeek 三套 usage 字段结构
 */
export function parseUsageObject(raw: unknown): ParsedUsage | null {
  if (!raw || typeof raw !== 'object') return null
  const u = raw as Record<string, unknown>

  const promptTokens =
    typeof u.prompt_tokens === 'number'
      ? u.prompt_tokens
      : typeof u.input_tokens === 'number'
        ? u.input_tokens
        : 0

  const completionTokens =
    typeof u.completion_tokens === 'number'
      ? u.completion_tokens
      : typeof u.output_tokens === 'number'
        ? u.output_tokens
        : 0

  const promptDetails = (u.prompt_tokens_details ?? u.input_tokens_details) as Record<string, unknown> | undefined
  const completionDetails = (u.completion_tokens_details ?? u.output_tokens_details) as
    | Record<string, unknown>
    | undefined

  const cachedPromptTokens =
    typeof promptDetails?.cached_tokens === 'number'
      ? promptDetails.cached_tokens
      : typeof u.prompt_cache_hit_tokens === 'number'
        ? u.prompt_cache_hit_tokens
        : 0

  const reasoningTokens =
    typeof completionDetails?.reasoning_tokens === 'number' ? completionDetails.reasoning_tokens : 0

  if (promptTokens === 0 && completionTokens === 0 && cachedPromptTokens === 0 && reasoningTokens === 0) {
    return null
  }
  return { promptTokens, cachedPromptTokens, completionTokens, reasoningTokens }
}

/**
 * 二级兜底：逐字段非零合并，防止尾帧返回 0 覆盖前序有效 usage
 */
export function mergeUsageNonZero(base: ParsedUsage, incoming: ParsedUsage | null): ParsedUsage {
  if (!incoming) return base
  return {
    promptTokens: incoming.promptTokens > 0 ? incoming.promptTokens : base.promptTokens,
    cachedPromptTokens: incoming.cachedPromptTokens > 0 ? incoming.cachedPromptTokens : base.cachedPromptTokens,
    completionTokens: incoming.completionTokens > 0 ? incoming.completionTokens : base.completionTokens,
    reasoningTokens: incoming.reasoningTokens > 0 ? incoming.reasoningTokens : base.reasoningTokens,
  }
}

function estimatePromptTokens(body: Record<string, unknown>): number {
  const raw = JSON.stringify(body.messages ?? body.input ?? '')
  return Math.max(4, Math.ceil(raw.length / 4))
}

export async function handleBaselineProxy(
  request: FastifyRequest,
  reply: FastifyReply,
  endpoint: EndpointKind,
): Promise<unknown> {
  const startedAt = Date.now()
  const requestId = request.id

  // 1. 入口格式校验（mgw_ 前缀），非法格式直接 401 不碰数据库
  const rawKey = extractBearerKey(request.headers.authorization)
  if (!rawKey) {
    return reply.code(401).send({
      error: { message: 'Invalid or missing API key', type: 'authentication_error', code: 'invalid_api_key' },
    })
  }

  // 2. [Baseline] 每次请求直查 MySQL 校验 Key 与租户余额
  const apiKey = await prisma.apiKey.findUnique({
    where: { keyHash: sha256(rawKey) },
    include: { tenant: true },
  })
  if (!apiKey || apiKey.status !== 'ACTIVE') {
    return reply.code(401).send({
      error: { message: 'API key revoked or not found', type: 'authentication_error', code: 'invalid_api_key' },
    })
  }
  if (apiKey.tenant.balanceMicros <= 0n) {
    return reply.code(402).send({
      error: { message: 'Insufficient tenant balance', type: 'billing_error', code: 'insufficient_balance' },
    })
  }

  const body = (request.body ?? {}) as Record<string, unknown>
  const modelName = typeof body.model === 'string' ? body.model : ''
  if (!modelName) {
    return reply.code(400).send({
      error: { message: 'Missing required field: model', type: 'invalid_request_error', code: 'missing_model' },
    })
  }

  // 3. [Baseline] 直查 MySQL 获取模型定价与上游列表
  const modelCfg = await prisma.modelConfig.findUnique({ where: { name: modelName } })
  if (!modelCfg || modelCfg.status !== 'ACTIVE') {
    return reply.code(404).send({
      error: { message: `Model not found: ${modelName}`, type: 'invalid_request_error', code: 'model_not_found' },
    })
  }

  const upstreams = Array.isArray(modelCfg.upstreams) ? (modelCfg.upstreams as string[]) : []
  const upstreamBase = upstreams[0]
  if (!upstreamBase) {
    return reply.code(503).send({
      error: { message: 'No upstream configured for model', type: 'server_error', code: 'no_upstream' },
    })
  }

  const isStream = body.stream === true
  const upstreamPath = endpoint === 'responses' ? '/v1/responses' : '/v1/chat/completions'

  // Chat Completions 流式必须强制注入 stream_options.include_usage = true；
  // Responses API 原生在 response.completed 事件附带 usage，无需注入 stream_options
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

  const upstreamRes = await fetch(`${upstreamBase}${upstreamPath}`, {
    method: 'POST',
    headers: forwardHeaders,
    body: JSON.stringify(forwardBody),
  })

  if (!upstreamRes.ok) {
    const errText = await upstreamRes.text()
    const latencyMs = Date.now() - startedAt
    await prisma.requestLog.create({
      data: {
        requestId,
        tenantId: apiKey.tenantId,
        apiKeyId: apiKey.id,
        model: modelName,
        upstream: upstreamBase,
        httpStatus: upstreamRes.status,
        ttftMs: latencyMs,
        latencyMs,
      },
    })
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

    const costMicros = calculateCostMicros({
      ...usage,
      inputPriceMicrosPer1k: modelCfg.inputPriceMicrosPer1k,
      cachedInputPriceMicrosPer1k: modelCfg.cachedInputPriceMicrosPer1k,
      outputPriceMicrosPer1k: modelCfg.outputPriceMicrosPer1k,
    })

    const latencyMs = Date.now() - startedAt
    await settleBaselineSync({
      requestId,
      tenantId: apiKey.tenantId,
      apiKeyId: apiKey.id,
      model: modelName,
      upstream: upstreamBase,
      ttftMs,
      latencyMs,
      usage,
      costMicros,
    })

    return reply.code(200).send(json)
  }

  // 流式 SSE 透明转发 + 三级 usage 兜底提取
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

          // 1/2 级：兼容 Chat Completions (chunk.usage) 与 Responses API (chunk.response.usage)
          const responseObj = parsedChunk.response as Record<string, unknown> | undefined
          const rawUsage = parsedChunk.usage ?? responseObj?.usage
          usage = mergeUsageNonZero(usage, parseUsageObject(rawUsage))
          if (parsedChunk.type === 'response.completed') {
            endReason = 'done'
          }

          // 3 级兜底采集：累加文本与 tool_calls 长度，防止上游漏吐 usage 时 0 元白嫖
          if (typeof parsedChunk.delta === 'string') {
            fallbackOutputChars += parsedChunk.delta.length
          }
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
          // 忽略非 JSON 片段
        }
      }
    }
  }
  res.end()

  // 3 级兜底：若上游完全未返回 usage，则按估算补齐，杜绝 0 元白嫖
  if (usage.promptTokens === 0 && usage.completionTokens === 0 && (fallbackOutputChars > 0 || fallbackToolCallCount > 0)) {
    usage = {
      promptTokens: estimatePromptTokens(body),
      cachedPromptTokens: 0,
      completionTokens: Math.max(1, Math.ceil(fallbackOutputChars / 4) + fallbackToolCallCount * 7),
      reasoningTokens: 0,
    }
  }

  const costMicros = calculateCostMicros({
    ...usage,
    inputPriceMicrosPer1k: modelCfg.inputPriceMicrosPer1k,
    cachedInputPriceMicrosPer1k: modelCfg.cachedInputPriceMicrosPer1k,
    outputPriceMicrosPer1k: modelCfg.outputPriceMicrosPer1k,
  })
  const latencyMs = Date.now() - startedAt

  await settleBaselineSync({
    requestId,
    tenantId: apiKey.tenantId,
    apiKeyId: apiKey.id,
    model: modelName,
    upstream: upstreamBase,
    ttftMs,
    latencyMs,
    usage,
    costMicros,
  })

  request.log.info(
    {
      requestId,
      tenantId: apiKey.tenantId,
      upstream: upstreamBase,
      model: modelName,
      endpoint,
      endReason,
      ttftMs,
      latencyMs,
      costMicros: costMicros.toString(),
    },
    'baseline stream completed',
  )
}

async function settleBaselineSync(params: {
  requestId: string
  tenantId: number
  apiKeyId: number
  model: string
  upstream: string
  ttftMs: number
  latencyMs: number
  usage: ParsedUsage
  costMicros: bigint
}) {
  await prisma.$transaction([
    prisma.tenant.update({
      where: { id: params.tenantId },
      data: { balanceMicros: { decrement: params.costMicros } },
    }),
    prisma.ledgerEntry.create({
      data: {
        requestId: params.requestId,
        tenantId: params.tenantId,
        apiKeyId: params.apiKeyId,
        model: params.model,
        status: 'SETTLED',
        reservedMicros: params.costMicros,
        actualMicros: params.costMicros,
        promptTokens: params.usage.promptTokens,
        cachedPromptTokens: params.usage.cachedPromptTokens,
        completionTokens: params.usage.completionTokens,
        reasoningTokens: params.usage.reasoningTokens,
        settledAt: new Date(),
      },
    }),
    prisma.requestLog.create({
      data: {
        requestId: params.requestId,
        tenantId: params.tenantId,
        apiKeyId: params.apiKeyId,
        model: params.model,
        upstream: params.upstream,
        httpStatus: 200,
        ttftMs: params.ttftMs,
        latencyMs: params.latencyMs,
        totalTokens: params.usage.promptTokens + params.usage.completionTokens,
        cachedPromptTokens: params.usage.cachedPromptTokens,
        reasoningTokens: params.usage.reasoningTokens,
        costMicros: params.costMicros,
      },
    }),
  ])
}
