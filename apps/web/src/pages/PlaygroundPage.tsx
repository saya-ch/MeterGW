import { useRef, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Brain, Play, Square, Terminal } from 'lucide-react'
import { adminApi } from '../lib/api'
import { streamChatCompletion, type StreamUsage } from '../lib/sse'

export function PlaygroundPage() {
  const qc = useQueryClient()
  const modelsQuery = useQuery({ queryKey: ['models'], queryFn: adminApi.models })
  const models = modelsQuery.data?.items ?? []

  const [apiKey, setApiKey] = useState('mgw_dev_000000000000000000000001')
  const [model, setModel] = useState('mock-gpt-4o-mini')
  const [sessionId, setSessionId] = useState('playground-session-1')
  const [prompt, setPrompt] = useState('请用三句话介绍什么是 LLM API 网关的原子预扣与背压控流。')
  const [maxTokens, setMaxTokens] = useState(512)

  const [streaming, setStreaming] = useState(false)
  const [reasoning, setReasoning] = useState('')
  const [content, setContent] = useState('')
  const [error, setError] = useState('')
  const [meta, setMeta] = useState<{
    requestId?: string
    upstream?: string
    ttftMs?: number
    elapsedMs?: number
    aborted?: boolean
    usage?: StreamUsage
  }>({})

  const abortRef = useRef<AbortController | null>(null)

  async function handleSend() {
    if (!prompt.trim() || streaming) return
    setStreaming(true)
    setReasoning('')
    setContent('')
    setError('')
    setMeta({})

    const ctrl = new AbortController()
    abortRef.current = ctrl

    try {
      const res = await streamChatCompletion({
        apiKey: apiKey.trim(),
        model,
        prompt,
        sessionId,
        maxTokens,
        signal: ctrl.signal,
        callbacks: {
          onHeaders: ({ requestId, upstream }) => setMeta((m) => ({ ...m, requestId, upstream })),
          onTtft: (ttftMs) => setMeta((m) => ({ ...m, ttftMs })),
          onReasoningDelta: (d) => setReasoning((prev) => prev + d),
          onContentDelta: (d) => setContent((prev) => prev + d),
          onUsage: (usage) => setMeta((m) => ({ ...m, usage })),
        },
      })
      setMeta((m) => ({ ...m, elapsedMs: res.elapsedMs, aborted: res.aborted }))
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err))
    } finally {
      setStreaming(false)
      abortRef.current = null
      // 刷新余额与日志统计
      setTimeout(() => {
        qc.invalidateQueries({ queryKey: ['me'] })
        qc.invalidateQueries({ queryKey: ['overview'] })
      }, 600)
    }
  }

  function handleAbort() {
    abortRef.current?.abort()
  }

  return (
    <div className="space-y-5">
      <div>
        <h2 className="text-xl font-semibold tracking-tight text-stone-900">SSE 流式联调 Playground</h2>
        <p className="text-sm text-stone-500 mt-0.5">
          底层采用 <span className="font-mono">fetch + ReadableStream + AbortController</span>（支持自定义{' '}
          <span className="font-mono">Authorization</span> 与 <span className="font-mono">X-Session-Id</span>），可点击「中止生成」实时验证网关 499 断连止损。
        </p>
      </div>

      {/* Config Bar */}
      <div className="bg-white border border-stone-200 rounded-xl p-4 grid grid-cols-1 md:grid-cols-4 gap-3">
        <div>
          <label className="block text-xs font-medium text-stone-600 mb-1">API Key</label>
          <input
            type="text"
            value={apiKey}
            onChange={(e) => setApiKey(e.target.value)}
            className="w-full px-3 py-1.5 text-xs font-mono border border-stone-300 rounded-lg"
          />
        </div>
        <div>
          <label className="block text-xs font-medium text-stone-600 mb-1">模型</label>
          <select
            value={model}
            onChange={(e) => setModel(e.target.value)}
            className="w-full px-3 py-1.5 text-xs font-mono border border-stone-300 rounded-lg bg-white"
          >
            {models.length > 0 ? (
              models.map((m) => (
                <option key={m.name} value={m.name}>
                  {m.name}
                </option>
              ))
            ) : (
              <>
                <option value="mock-gpt-4o-mini">mock-gpt-4o-mini</option>
                <option value="mock-deepseek-r1">mock-deepseek-r1</option>
                <option value="auto/deepseek-v4.1-flash">auto/deepseek-v4.1-flash</option>
              </>
            )}
          </select>
        </div>
        <div>
          <label className="block text-xs font-medium text-stone-600 mb-1">X-Session-Id（亲和路由）</label>
          <input
            type="text"
            value={sessionId}
            onChange={(e) => setSessionId(e.target.value)}
            className="w-full px-3 py-1.5 text-xs font-mono border border-stone-300 rounded-lg"
          />
        </div>
        <div>
          <label className="block text-xs font-medium text-stone-600 mb-1">max_tokens</label>
          <input
            type="number"
            min={16}
            max={4096}
            value={maxTokens}
            onChange={(e) => setMaxTokens(Number(e.target.value) || 512)}
            className="w-full px-3 py-1.5 text-xs font-mono border border-stone-300 rounded-lg"
          />
        </div>
      </div>

      {/* Prompt Input */}
      <div className="bg-white border border-stone-200 rounded-xl p-4 space-y-3">
        <textarea
          rows={3}
          value={prompt}
          onChange={(e) => setPrompt(e.target.value)}
          placeholder="输入提示词..."
          className="w-full px-3 py-2 text-sm border border-stone-300 rounded-lg focus:outline-none focus:border-stone-900"
        />
        <div className="flex items-center gap-3">
          {!streaming ? (
            <button
              onClick={handleSend}
              className="inline-flex items-center gap-1.5 px-4 py-2 text-xs font-medium bg-stone-900 hover:bg-stone-800 text-white rounded-lg cursor-pointer"
            >
              <Play className="h-3.5 w-3.5" />
              发送流式请求
            </button>
          ) : (
            <button
              onClick={handleAbort}
              className="inline-flex items-center gap-1.5 px-4 py-2 text-xs font-medium bg-red-600 hover:bg-red-700 text-white rounded-lg cursor-pointer"
            >
              <Square className="h-3.5 w-3.5" />
              中止生成 (AbortController)
            </button>
          )}

          {meta.upstream && (
            <span className="text-xs font-mono text-stone-600">
              Upstream: <span className="text-stone-900">{meta.upstream}</span>
            </span>
          )}
          {meta.ttftMs !== undefined && (
            <span className="text-xs font-mono text-stone-600">TTFT: {meta.ttftMs}ms</span>
          )}
          {meta.elapsedMs !== undefined && (
            <span className="text-xs font-mono text-stone-600">
              Total: {meta.elapsedMs}ms {meta.aborted ? '(Aborted -> 499)' : ''}
            </span>
          )}
        </div>
      </div>

      {error && (
        <div className="text-xs font-mono text-red-700 bg-red-50 border border-red-200 rounded-xl p-4">{error}</div>
      )}

      {/* Output Stream */}
      <div className="bg-white border border-stone-200 rounded-xl p-5 space-y-4 min-h-[220px]">
        <div className="flex items-center justify-between text-xs text-stone-500 border-b border-stone-100 pb-2">
          <span className="inline-flex items-center gap-1.5 font-medium text-stone-700">
            <Terminal className="h-3.5 w-3.5" />
            实时流式响应
          </span>
          {meta.usage && (
            <span className="font-mono">
              prompt={meta.usage.promptTokens} (cache={meta.usage.cachedPromptTokens}) · completion=
              {meta.usage.completionTokens} (reasoning={meta.usage.reasoningTokens})
            </span>
          )}
        </div>

        {reasoning && (
          <div className="bg-stone-50 border border-stone-200 rounded-lg p-3.5">
            <div className="flex items-center gap-1.5 text-[11px] font-medium text-stone-500 mb-1.5">
              <Brain className="h-3.5 w-3.5" />
              Reasoning / Thinking
            </div>
            <pre className="whitespace-pre-wrap text-xs text-stone-600 font-mono leading-relaxed">{reasoning}</pre>
          </div>
        )}

        <div className="whitespace-pre-wrap text-sm text-stone-900 leading-relaxed">
          {content || (streaming ? <span className="text-stone-400">正在等待首个 Token...</span> : <span className="text-stone-400">点击「发送流式请求」开始联调。</span>)}
        </div>
      </div>
    </div>
  )
}
