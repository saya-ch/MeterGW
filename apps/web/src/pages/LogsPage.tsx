import { useState } from 'react'
import { useInfiniteQuery } from '@tanstack/react-query'
import { ChevronDown, Database, Receipt, RefreshCw } from 'lucide-react'
import { adminApi, formatMicros } from '../lib/api'

export function LogsPage() {
  const [tab, setTab] = useState<'logs' | 'ledgers'>('logs')
  const [modelFilter, setModelFilter] = useState('')
  const [statusFilter, setStatusFilter] = useState('')

  const logsQuery = useInfiniteQuery({
    queryKey: ['logs', modelFilter, statusFilter],
    queryFn: ({ pageParam }) =>
      adminApi.logs({
        limit: 20,
        cursor: pageParam,
        model: modelFilter || undefined,
        httpStatus: statusFilter || undefined,
      }),
    initialPageParam: null as string | null,
    getNextPageParam: (lastPage) => (lastPage.hasMore ? lastPage.nextCursor : undefined),
    enabled: tab === 'logs',
  })

  const ledgersQuery = useInfiniteQuery({
    queryKey: ['ledgers'],
    queryFn: ({ pageParam }) => adminApi.ledgers({ limit: 20, beforeId: pageParam }),
    initialPageParam: null as string | null,
    getNextPageParam: (lastPage) => (lastPage.hasMore ? lastPage.nextBeforeId : undefined),
    enabled: tab === 'ledgers',
  })

  const logItems = logsQuery.data?.pages.flatMap((p) => p.items) ?? []
  const lastQueryMs = logsQuery.data?.pages.at(-1)?.queryMs
  const ledgerItems = ledgersQuery.data?.pages.flatMap((p) => p.items) ?? []

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 className="text-xl font-semibold tracking-tight text-stone-900">请求日志与计费账本</h2>
          <p className="text-sm text-stone-500 mt-0.5">
            基于 <span className="font-mono">(tenant_id, created_at DESC, id DESC)</span> 复合索引游标分页，50 万行深翻页毫秒级响应。
          </p>
        </div>

        <div className="inline-flex rounded-lg border border-stone-200 bg-white p-1">
          <button
            onClick={() => setTab('logs')}
            className={`inline-flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium rounded-md cursor-pointer ${
              tab === 'logs' ? 'bg-stone-900 text-white' : 'text-stone-600 hover:text-stone-900'
            }`}
          >
            <Database className="h-3.5 w-3.5" />
            请求日志 (Cursor)
          </button>
          <button
            onClick={() => setTab('ledgers')}
            className={`inline-flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium rounded-md cursor-pointer ${
              tab === 'ledgers' ? 'bg-stone-900 text-white' : 'text-stone-600 hover:text-stone-900'
            }`}
          >
            <Receipt className="h-3.5 w-3.5" />
            账本流水 (Ledger)
          </button>
        </div>
      </div>

      {tab === 'logs' ? (
        <div className="space-y-4">
          <div className="flex flex-wrap items-center gap-3 bg-white border border-stone-200 rounded-xl p-3.5">
            <select
              value={modelFilter}
              onChange={(e) => setModelFilter(e.target.value)}
              className="px-3 py-1.5 text-xs border border-stone-300 rounded-lg bg-white"
            >
              <option value="">全部模型</option>
              <option value="mock-gpt-4o-mini">mock-gpt-4o-mini</option>
              <option value="mock-deepseek-r1">mock-deepseek-r1</option>
              <option value="auto/deepseek-v4.1-flash">auto/deepseek-v4.1-flash</option>
            </select>

            <select
              value={statusFilter}
              onChange={(e) => setStatusFilter(e.target.value)}
              className="px-3 py-1.5 text-xs border border-stone-300 rounded-lg bg-white"
            >
              <option value="">全部状态码</option>
              <option value="200">200 OK</option>
              <option value="499">499 Client Aborted</option>
              <option value="502">502 Upstream Error</option>
              <option value="503">503 Circuit Open</option>
            </select>

            <button
              onClick={() => logsQuery.refetch()}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 text-xs border border-stone-300 rounded-lg hover:bg-stone-50 cursor-pointer"
            >
              <RefreshCw className="h-3.5 w-3.5" />
              刷新
            </button>

            {lastQueryMs !== undefined && (
              <span className="ml-auto text-xs font-mono text-emerald-700 bg-emerald-50 border border-emerald-200 px-2.5 py-1 rounded-md">
                MySQL Cursor Query: {lastQueryMs} ms · 已加载 {logItems.length} 条
              </span>
            )}
          </div>

          <div className="bg-white border border-stone-200 rounded-xl overflow-hidden">
            <div className="overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead className="bg-stone-50 text-stone-500 border-b border-stone-200">
                  <tr>
                    <th className="px-4 py-3 font-medium">时间 / ID</th>
                    <th className="px-4 py-3 font-medium">模型</th>
                    <th className="px-4 py-3 font-medium">命中上游</th>
                    <th className="px-4 py-3 font-medium">状态</th>
                    <th className="px-4 py-3 font-medium">TTFT / 总耗时</th>
                    <th className="px-4 py-3 font-medium">Tokens (Cache)</th>
                    <th className="px-4 py-3 font-medium text-right">费用 (¥)</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-stone-100 font-mono">
                  {logItems.map((r) => (
                    <tr key={r.id} className="hover:bg-stone-50/70">
                      <td className="px-4 py-2.5 text-stone-600">
                        <div>{new Date(r.createdAt).toLocaleString()}</div>
                        <div className="text-[10px] text-stone-400">#{r.id}</div>
                      </td>
                      <td className="px-4 py-2.5 text-stone-900 font-medium">{r.model}</td>
                      <td className="px-4 py-2.5 text-stone-600">{r.upstream}</td>
                      <td className="px-4 py-2.5">
                        <span
                          className={`inline-flex px-2 py-0.5 rounded-full text-[11px] ${
                            r.httpStatus === 200
                              ? 'bg-emerald-50 text-emerald-700'
                              : r.httpStatus === 499
                                ? 'bg-amber-50 text-amber-800'
                                : 'bg-red-50 text-red-700'
                          }`}
                        >
                          {r.httpStatus}
                        </span>
                      </td>
                      <td className="px-4 py-2.5 text-stone-700">
                        {r.ttftMs}ms / {r.latencyMs}ms
                      </td>
                      <td className="px-4 py-2.5 text-stone-700">
                        {r.totalTokens} {r.cachedPromptTokens > 0 && <span className="text-emerald-700">({r.cachedPromptTokens} hit)</span>}
                      </td>
                      <td className="px-4 py-2.5 text-right text-stone-900">¥{formatMicros(r.costMicros, 6)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>

            {logsQuery.hasNextPage && (
              <div className="p-4 border-t border-stone-100 text-center">
                <button
                  onClick={() => logsQuery.fetchNextPage()}
                  disabled={logsQuery.isFetchingNextPage}
                  className="inline-flex items-center gap-1.5 px-4 py-2 text-xs font-medium border border-stone-300 rounded-lg hover:bg-stone-50 cursor-pointer disabled:opacity-50"
                >
                  <ChevronDown className="h-3.5 w-3.5" />
                  {logsQuery.isFetchingNextPage ? '加载下一页...' : '使用 (created_at, id) 游标加载下一页'}
                </button>
              </div>
            )}
          </div>
        </div>
      ) : (
        <div className="bg-white border border-stone-200 rounded-xl overflow-hidden">
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="bg-stone-50 text-stone-500 border-b border-stone-200">
                <tr>
                  <th className="px-4 py-3 font-medium">Ledger ID / Request ID</th>
                  <th className="px-4 py-3 font-medium">模型</th>
                  <th className="px-4 py-3 font-medium">状态</th>
                  <th className="px-4 py-3 font-medium">预扣 (¥)</th>
                  <th className="px-4 py-3 font-medium">实结 (¥)</th>
                  <th className="px-4 py-3 font-medium">In / Cache / Out / Reason</th>
                  <th className="px-4 py-3 font-medium">结算时间</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-stone-100 font-mono">
                {ledgerItems.map((l) => (
                  <tr key={l.id} className="hover:bg-stone-50/70">
                    <td className="px-4 py-2.5">
                      <div className="text-stone-900">#{l.id}</div>
                      <div className="text-[10px] text-stone-400">{l.requestId.slice(0, 18)}…</div>
                    </td>
                    <td className="px-4 py-2.5 text-stone-900">{l.model}</td>
                    <td className="px-4 py-2.5">
                      <span
                        className={`inline-flex px-2 py-0.5 rounded-full text-[11px] ${
                          l.status === 'SETTLED'
                            ? 'bg-emerald-50 text-emerald-700'
                            : l.status === 'RELEASED'
                              ? 'bg-stone-100 text-stone-600'
                              : 'bg-amber-50 text-amber-800'
                        }`}
                      >
                        {l.status}
                      </span>
                    </td>
                    <td className="px-4 py-2.5 text-stone-500">¥{formatMicros(l.reservedMicros, 6)}</td>
                    <td className="px-4 py-2.5 text-stone-900 font-medium">¥{formatMicros(l.actualMicros, 6)}</td>
                    <td className="px-4 py-2.5 text-stone-600">
                      {l.promptTokens} / {l.cachedPromptTokens} / {l.completionTokens} / {l.reasoningTokens}
                    </td>
                    <td className="px-4 py-2.5 text-stone-500">
                      {l.settledAt ? new Date(l.settledAt).toLocaleString() : '-'}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {ledgersQuery.hasNextPage && (
            <div className="p-4 border-t border-stone-100 text-center">
              <button
                onClick={() => ledgersQuery.fetchNextPage()}
                disabled={ledgersQuery.isFetchingNextPage}
                className="inline-flex items-center gap-1.5 px-4 py-2 text-xs font-medium border border-stone-300 rounded-lg hover:bg-stone-50 cursor-pointer"
              >
                <ChevronDown className="h-3.5 w-3.5" />
                加载更多账本流水
              </button>
            </div>
          )}
        </div>
      )}
    </div>
  )
}
