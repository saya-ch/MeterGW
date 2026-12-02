import Fastify from 'fastify'
import { createHash } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'

// =========================================================================
// 可控 Mock LLM 上游服务（独立进程运行，支持主/备双端口 4801 / 4802）
//
// 严格对齐 2026.12 OpenAI & DeepSeek 官方协议细节：
// 1. GET /v1/models 返回真实模型能力元数据（context_window, max_output_tokens, effort, modalities）
// 2. stream: true 时仅在 stream_options.include_usage === true 时返回 usage：
//    - x-mock-usage-style=trailing（默认，OpenAI 风格）：追加 choices: [] 的独立 usage chunk
//    - x-mock-usage-style=inline（DeepSeek 2026.12 风格）：直接在 finish_reason 同块附带 usage
// 3. 兼容 tools 流式增量（delta.tool_calls 逐片输出 JSON 参数，finish_reason: "tool_calls"）
// 4. 兼容思考模型（thinking / effort / reasoning_effort）：先流式吐 delta.reasoning_content，
//    并模拟 DeepSeek 思考模式多轮回传校验（带 tool_calls 的历史 assistant 消息缺失 reasoning_content 时报 400）
// 5. 兼容 Prompt Cache：进程内模拟前缀缓存命中，同时返回 prompt_tokens_details.cached_tokens 与
//    prompt_cache_hit_tokens；reasoning_tokens 为 completion_tokens 的内数
// 6. 故障与压测注入请求头：
//    - x-mock-fail / x-mock-retry-after / x-mock-ttft-ms / x-mock-chunk-delay-ms
//    - x-mock-chunk-count / x-mock-chunk-bytes / x-mock-keepalive=1 / x-mock-abort-after
// =========================================================================

const PORT = Number(process.env.MOCK_LLM_PORT ?? process.env.PORT ?? 4801)
const NODE_ID = process.env.MOCK_NODE_ID ?? `mock-${PORT}`

const app = Fastify({ logger: process.env.LOG_LEVEL ? { level: process.env.LOG_LEVEL } : true })

// 进程内模拟上游 Prefix KV Cache（最多保留 500 条前缀哈希）
const prefixCache = new Set<string>()

function checkAndRecordPrefixCache(messages: ChatMessage[]): boolean {
  const firstContent = typeof messages[0]?.content === 'string' ? messages[0].content : ''
  if (!firstContent) return false
  const hash = createHash('sha256').update(firstContent).digest('hex').slice(0, 16)
  const hit = prefixCache.has(hash)
  if (!hit) {
    if (prefixCache.size >= 500) {
      const oldest = prefixCache.values().next().value
      if (oldest) prefixCache.delete(oldest)
    }
    prefixCache.add(hash)
  }
  return hit
}

interface ChatMessage {
  role: string
  content?: string | null
  reasoning_content?: string | null
  tool_calls?: Array<{ id: string; type: string; function: { name: string; arguments: string } }>
}

interface ToolDef {
  type: 'function'
  function: { name: string; description?: string; parameters?: unknown }
}

interface ChatCompletionRequest {
  model?: string
  messages?: ChatMessage[]
  tools?: ToolDef[]
  stream?: boolean
  stream_options?: { include_usage?: boolean }
  max_tokens?: number
  reasoning_effort?: 'low' | 'medium' | 'high' | 'max'
  effort?: 'low' | 'high' | 'max'
  thinking?: { type?: 'enabled' | 'disabled' }
}

app.get('/health', async () => ({
  status: 'ok',
  service: 'metergw-mock-llm',
  nodeId: NODE_ID,
  port: PORT,
}))

app.get('/v1/models', async () => ({
  object: 'list',
  data: [
    {
      id: 'mock-gpt-4o-mini',
      object: 'model',
      owned_by: 'metergw-mock',
      name: 'Mock-GPT-4o-Mini',
      context_window: 128_000,
      max_output_tokens: 4_096,
      input_modalities: ['text'],
      output_modalities: ['text'],
      effort: { supported_levels: [], default_level: null },
    },
    {
      id: 'mock-deepseek-r1',
      object: 'model',
      owned_by: 'metergw-mock',
      name: 'Mock-DeepSeek-Reasoner',
      context_window: 1_048_576,
      max_output_tokens: 393_216,
      input_modalities: ['text', 'image'],
      output_modalities: ['text'],
      effort: { supported_levels: ['low', 'high', 'max'], default_level: 'high' },
    },
  ],
}))

app.post<{ Body: ChatCompletionRequest }>('/v1/chat/completions', async (request, reply) => {
  // 1. 故障注入：模拟上游 429 / 500 / 503（支持 x-mock-fail-node 定向只让指定节点报错）
  const failStatus = Number(request.headers['x-mock-fail'] ?? 0)
  const failNode = typeof request.headers['x-mock-fail-node'] === 'string' ? request.headers['x-mock-fail-node'] : ''
  if (failStatus >= 400 && (!failNode || failNode === NODE_ID)) {
    const retryAfter = request.headers['x-mock-retry-after']
    if (failStatus === 429 && typeof retryAfter === 'string') {
      reply.header('Retry-After', retryAfter)
    }
    return reply.code(failStatus).send({
      error: {
        message: `[${NODE_ID}] Simulated upstream error (${failStatus})`,
        type: failStatus === 429 ? 'rate_limit_error' : 'server_error',
        code: `mock_${failStatus}`,
      },
    })
  }

  const body = request.body ?? {}
  const model = body.model ?? 'mock-gpt-4o-mini'
  const messages = body.messages ?? []
  const tools = Array.isArray(body.tools) ? body.tools : []
  const isReasoningModel =
    body.thinking?.type !== 'disabled' &&
    (model.includes('r1') ||
      model.includes('reasoner') ||
      body.thinking?.type === 'enabled' ||
      Boolean(body.reasoning_effort) ||
      Boolean(body.effort))

  // 2. 模拟 DeepSeek 思考模式多轮回传校验：历史带 tool_calls 的 assistant 消息不可缺失 reasoning_content
  if (isReasoningModel) {
    const brokenTurn = messages.find(
      (m) => m.role === 'assistant' && Array.isArray(m.tool_calls) && m.tool_calls.length > 0 && m.reasoning_content == null,
    )
    if (brokenTurn) {
      return reply.code(400).send({
        error: {
          message: 'Missing reasoning_content in assistant tool_calls history under thinking mode',
          type: 'invalid_request_error',
          code: 'missing_reasoning_content',
        },
      })
    }
  }

  const ttftMs = Math.max(0, Math.min(Number(request.headers['x-mock-ttft-ms'] ?? 15), 30_000))
  const chunkDelayMs = Math.max(0, Math.min(Number(request.headers['x-mock-chunk-delay-ms'] ?? 10), 5_000))
  const chunkCount = Math.max(1, Math.min(Number(request.headers['x-mock-chunk-count'] ?? 5), 500))
  const chunkBytes = Math.max(0, Math.min(Number(request.headers['x-mock-chunk-bytes'] ?? 0), 65_536))
  const abortAfter = Number(request.headers['x-mock-abort-after'] ?? 0)
  const sendKeepAlive = request.headers['x-mock-keepalive'] === '1'
  const usageStyle = request.headers['x-mock-usage-style'] === 'inline' ? 'inline' : 'trailing'
  const includeUsage = body.stream_options?.include_usage === true

  // 是否触发工具调用（仅当请求提供了 tools 且最后一条消息不是 tool 结果）
  const lastMsg = messages.at(-1)
  const shouldCallTool = tools.length > 0 && lastMsg?.role !== 'tool'
  const targetToolName = tools[0]?.function?.name ?? 'mock_tool'
  const toolCallId = `call_00_${NODE_ID}_${Date.now()}`
  const toolArgParts = ['{"', 'query', '": "', 'metergw', '"}']

  // 估算 prompt tokens 与前缀缓存命中
  const promptChars = messages.reduce((sum, m) => sum + (typeof m.content === 'string' ? m.content.length : 0), 0)
  const promptTokens = Math.max(8, Math.ceil(promptChars / 2) + tools.length * 24)
  const cacheHit = checkAndRecordPrefixCache(messages)
  const cachedTokens = cacheHit ? Math.floor(promptTokens * 0.7) : 0

  const reasoningChunks = isReasoningModel ? ['Thinking step 1... ', 'Checking constraints... '] : []
  const contentChunks = shouldCallTool
    ? []
    : Array.from({ length: chunkCount }, (_, i) => {
        const base = i === 0 ? `[${NODE_ID}] ` : `tok${i} `
        return chunkBytes > base.length ? base + 'x'.repeat(chunkBytes - base.length) : base
      })

  // OpenAI / DeepSeek 规范：reasoning_tokens 是 completion_tokens 的内数（不可重复相加）
  const reasoningTokens = reasoningChunks.length * 6
  const answerTokens = shouldCallTool ? 16 : contentChunks.length * 4
  const completionTokens = reasoningTokens + answerTokens

  const usagePayload = {
    prompt_tokens: promptTokens,
    completion_tokens: completionTokens,
    total_tokens: promptTokens + completionTokens,
    prompt_cache_hit_tokens: cachedTokens,
    prompt_cache_miss_tokens: promptTokens - cachedTokens,
    prompt_tokens_details: { cached_tokens: cachedTokens },
    completion_tokens_details: { reasoning_tokens: reasoningTokens },
  }

  const completionId = `chatcmpl-${NODE_ID}-${Date.now()}`
  const created = Math.floor(Date.now() / 1000)

  // 3. 非流式响应
  if (!body.stream) {
    if (ttftMs > 0) await sleep(ttftMs)
    return {
      id: completionId,
      object: 'chat.completion',
      created,
      model,
      choices: [
        {
          index: 0,
          message: {
            role: 'assistant',
            ...(isReasoningModel ? { reasoning_content: reasoningChunks.join('') } : {}),
            content: shouldCallTool ? null : contentChunks.join(''),
            ...(shouldCallTool
              ? {
                  tool_calls: [
                    {
                      id: toolCallId,
                      type: 'function',
                      function: { name: targetToolName, arguments: toolArgParts.join('') },
                    },
                  ],
                }
              : {}),
          },
          finish_reason: shouldCallTool ? 'tool_calls' : 'stop',
        },
      ],
      usage: usagePayload,
    }
  }

  // 4. 流式 SSE 响应：接管底层 ServerResponse
  reply.hijack()
  const res = reply.raw
  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'X-Mock-Node': NODE_ID,
  })

  let clientClosed = false
  res.on('close', () => {
    if (!res.writableEnded) {
      clientClosed = true
      app.log.info({ nodeId: NODE_ID, completionId }, 'Downstream disconnected mid-stream')
    }
  })

  if (sendKeepAlive) {
    res.write(': keep-alive\n\n')
  }
  if (ttftMs > 0) {
    await sleep(ttftMs)
    if (clientClosed) return
  }

  let emitted = 0
  const writeSse = (payload: unknown): boolean => {
    if (clientClosed || res.destroyed) return false
    res.write(`data: ${JSON.stringify(payload)}\n\n`)
    return true
  }

  const checkAbort = (): boolean => {
    emitted++
    if (abortAfter > 0 && emitted >= abortAfter) {
      app.log.warn({ nodeId: NODE_ID, emitted }, 'Simulating mid-stream upstream TCP drop')
      res.destroy()
      return true
    }
    return false
  }

  // 4a. 思考流（reasoning_content）
  for (let i = 0; i < reasoningChunks.length; i++) {
    if (clientClosed) return
    if (i > 0 && chunkDelayMs > 0) await sleep(chunkDelayMs)
    if (
      !writeSse({
        id: completionId,
        object: 'chat.completion.chunk',
        created,
        model,
        choices: [
          {
            index: 0,
            delta: {
              ...(i === 0 ? { role: 'assistant' } : {}),
              content: null,
              reasoning_content: reasoningChunks[i],
            },
            finish_reason: null,
          },
        ],
        usage: null,
      })
    )
      return
    if (checkAbort()) return
  }

  // 4b. 工具调用增量流 或 正文流
  if (shouldCallTool) {
    if (reasoningChunks.length > 0 && chunkDelayMs > 0) await sleep(chunkDelayMs)
    if (
      !writeSse({
        id: completionId,
        object: 'chat.completion.chunk',
        created,
        model,
        choices: [
          {
            index: 0,
            delta: {
              ...(reasoningChunks.length === 0 ? { role: 'assistant', content: '' } : {}),
              tool_calls: [
                {
                  index: 0,
                  id: toolCallId,
                  type: 'function',
                  function: { name: targetToolName, arguments: '' },
                },
              ],
            },
            finish_reason: null,
          },
        ],
        usage: null,
      })
    )
      return
    if (checkAbort()) return

    for (const part of toolArgParts) {
      if (clientClosed) return
      if (chunkDelayMs > 0) await sleep(chunkDelayMs)
      if (
        !writeSse({
          id: completionId,
          object: 'chat.completion.chunk',
          created,
          model,
          choices: [
            {
              index: 0,
              delta: { tool_calls: [{ index: 0, function: { arguments: part } }] },
              finish_reason: null,
            },
          ],
          usage: null,
        })
      )
        return
      if (checkAbort()) return
    }
  } else {
    for (let i = 0; i < contentChunks.length; i++) {
      if (clientClosed) return
      if ((i > 0 || reasoningChunks.length > 0) && chunkDelayMs > 0) await sleep(chunkDelayMs)
      if (
        !writeSse({
          id: completionId,
          object: 'chat.completion.chunk',
          created,
          model,
          choices: [
            {
              index: 0,
              delta: {
                ...(i === 0 && reasoningChunks.length === 0 ? { role: 'assistant' } : {}),
                content: contentChunks[i],
                ...(isReasoningModel ? { reasoning_content: null } : {}),
              },
              finish_reason: null,
            },
          ],
          usage: null,
        })
      )
        return
      if (checkAbort()) return
    }
  }

  if (clientClosed) return

  const finishReason = shouldCallTool ? 'tool_calls' : 'stop'

  // 4c. 结束块 + usage（支持 DeepSeek inline 同块风格 与 OpenAI trailing 独立块风格）
  writeSse({
    id: completionId,
    object: 'chat.completion.chunk',
    created,
    model,
    choices: [{ index: 0, delta: { content: '' }, finish_reason: finishReason }],
    usage: includeUsage && usageStyle === 'inline' ? usagePayload : null,
  })

  if (includeUsage && usageStyle === 'trailing') {
    writeSse({
      id: completionId,
      object: 'chat.completion.chunk',
      created,
      model,
      choices: [],
      usage: usagePayload,
    })
  }

  res.write('data: [DONE]\n\n')
  res.end()
})

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => {
    void app.close().then(() => process.exit(0))
  })
}

await app.listen({ port: PORT, host: '0.0.0.0' })
