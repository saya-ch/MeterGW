// =========================================================================
// MeterGW SSE Playground 客户端（严格使用 fetch + ReadableStream + AbortController）
//
// 为什么禁用原生 EventSource？
//   1. 原生 EventSource 只支持 GET，无法发送 POST /v1/chat/completions 的 JSON Body；
//   2. 原生 EventSource 无法携带 Authorization: Bearer <apiKey> 与 X-Session-Id 自定义头；
//   3. 借助 AbortController 可随时中途断连，直接联调验证网关的客户端断连止损（HTTP 499）。
// =========================================================================

export interface StreamUsage {
  promptTokens: number
  cachedPromptTokens: number
  completionTokens: number
  reasoningTokens: number
}

export interface StreamCallbacks {
  onHeaders?: (info: { requestId: string; upstream: string }) => void
  onTtft?: (ttftMs: number) => void
  onReasoningDelta?: (delta: string) => void
  onContentDelta?: (delta: string) => void
  onUsage?: (usage: StreamUsage) => void
}

export async function streamChatCompletion(params: {
  apiKey: string
  model: string
  prompt: string
  sessionId?: string
  maxTokens?: number
  signal: AbortSignal
  callbacks: StreamCallbacks
}): Promise<{ elapsedMs: number; aborted: boolean }> {
  const startedAt = performance.now()
  let ttftRecorded = false

  const headers: Record<string, string> = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${params.apiKey}`,
  }
  if (params.sessionId?.trim()) {
    headers['X-Session-Id'] = params.sessionId.trim()
  }

  const res = await fetch('/v1/chat/completions', {
    method: 'POST',
    headers,
    signal: params.signal,
    body: JSON.stringify({
      model: params.model,
      stream: true,
      max_tokens: params.maxTokens ?? 512,
      messages: [{ role: 'user', content: params.prompt }],
    }),
  })

  params.callbacks.onHeaders?.({
    requestId: res.headers.get('x-request-id') ?? '',
    upstream: res.headers.get('x-metergw-upstream') ?? '',
  })

  if (!res.ok) {
    const text = await res.text()
    let message = `HTTP ${res.status}`
    try {
      const parsed = JSON.parse(text) as { error?: { message?: string } }
      if (parsed.error?.message) message = `${res.status}: ${parsed.error.message}`
    } catch {
      if (text) message = `${res.status}: ${text.slice(0, 200)}`
    }
    throw new Error(message)
  }

  if (!res.body) {
    throw new Error('Response body is empty')
  }

  const reader = res.body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''

  try {
    while (true) {
      const { value, done } = await reader.read()
      if (done) break

      if (!ttftRecorded) {
        ttftRecorded = true
        params.callbacks.onTtft?.(Math.round(performance.now() - startedAt))
      }

      buffer += decoder.decode(value, { stream: true })
      const lines = buffer.split('\n')
      buffer = lines.pop() ?? ''

      for (const rawLine of lines) {
        const line = rawLine.trim()
        if (!line || line.startsWith(':') || !line.startsWith('data:')) continue
        const dataStr = line.slice(5).trim()
        if (dataStr === '[DONE]') continue

        try {
          const chunk = JSON.parse(dataStr) as {
            choices?: Array<{ delta?: { content?: string | null; reasoning_content?: string | null } }>
            usage?: {
              prompt_tokens?: number
              completion_tokens?: number
              prompt_cache_hit_tokens?: number
              prompt_tokens_details?: { cached_tokens?: number }
              completion_tokens_details?: { reasoning_tokens?: number }
            }
          }
          const delta = chunk.choices?.[0]?.delta
          if (delta?.reasoning_content) {
            params.callbacks.onReasoningDelta?.(delta.reasoning_content)
          }
          if (delta?.content) {
            params.callbacks.onContentDelta?.(delta.content)
          }
          if (chunk.usage) {
            params.callbacks.onUsage?.({
              promptTokens: chunk.usage.prompt_tokens ?? 0,
              cachedPromptTokens:
                chunk.usage.prompt_tokens_details?.cached_tokens ?? chunk.usage.prompt_cache_hit_tokens ?? 0,
              completionTokens: chunk.usage.completion_tokens ?? 0,
              reasoningTokens: chunk.usage.completion_tokens_details?.reasoning_tokens ?? 0,
            })
          }
        } catch {
          // 忽略非 JSON SSE 片段
        }
      }
    }
    return { elapsedMs: Math.round(performance.now() - startedAt), aborted: false }
  } catch (err) {
    if (err instanceof DOMException && err.name === 'AbortError') {
      return { elapsedMs: Math.round(performance.now() - startedAt), aborted: true }
    }
    throw err
  } finally {
    reader.releaseLock()
  }
}
