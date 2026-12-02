import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Activity, Coins, Cpu, Gauge, PlusCircle, Zap } from 'lucide-react'
import { adminApi, formatMicros } from '../lib/api'

export function OverviewPage() {
  const qc = useQueryClient()
  const meQuery = useQuery({ queryKey: ['me'], queryFn: adminApi.me, refetchInterval: 10_000 })
  const overviewQuery = useQuery({ queryKey: ['overview'], queryFn: adminApi.overview, refetchInterval: 10_000 })
  const modelsQuery = useQuery({ queryKey: ['models'], queryFn: adminApi.models })

  const topupMutation = useMutation({
    mutationFn: (amountMicros: string) => adminApi.topup(amountMicros),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['me'] })
    },
  })

  const tenant = meQuery.data?.tenant
  const ov = overviewQuery.data
  const models = modelsQuery.data?.items ?? []

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <h2 className="text-xl font-semibold tracking-tight text-stone-900">租户配额与用量概览</h2>
          <p className="text-sm text-stone-500 mt-0.5">
            {tenant ? `${tenant.name} (Tenant #${tenant.id}) · 限流阈值 ${tenant.rpmLimit} RPM / ${tenant.tpmLimit.toLocaleString()} TPM` : '加载中...'}
          </p>
        </div>
        <button
          onClick={() => topupMutation.mutate('10000000')}
          disabled={topupMutation.isPending}
          className="inline-flex items-center gap-1.5 px-3.5 py-2 text-xs font-medium bg-stone-900 hover:bg-stone-800 text-white rounded-lg transition-colors cursor-pointer disabled:opacity-50"
        >
          <PlusCircle className="h-3.5 w-3.5" />
          {topupMutation.isPending ? '充值中...' : '模拟充值 +¥10.00'}
        </button>
      </div>

      {/* KPI Cards */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        <div className="bg-white border border-stone-200 rounded-xl p-5">
          <div className="flex items-center justify-between text-stone-500 text-xs mb-2">
            <span>可用余额（Redis 实时 / MySQL）</span>
            <Coins className="h-4 w-4 text-stone-400" />
          </div>
          <div className="text-2xl font-semibold font-mono text-stone-900">
            ¥{formatMicros(tenant?.liveBalanceMicros, 4)}
          </div>
          <div className="text-xs text-stone-500 mt-1.5 font-mono">
            DB: ¥{formatMicros(tenant?.dbBalanceMicros, 4)} · 预扣在途: ¥{formatMicros(tenant?.reservedMicros, 4)}
          </div>
        </div>

        <div className="bg-white border border-stone-200 rounded-xl p-5">
          <div className="flex items-center justify-between text-stone-500 text-xs mb-2">
            <span>近 24h 请求量 / 错误数</span>
            <Activity className="h-4 w-4 text-stone-400" />
          </div>
          <div className="text-2xl font-semibold font-mono text-stone-900">
            {(ov?.requests24h ?? 0).toLocaleString()}
          </div>
          <div className="text-xs text-stone-500 mt-1.5">
            错误/断连：{ov?.errors24h ?? 0} · 活跃 Key：{ov?.activeApiKeys ?? 0}
          </div>
        </div>

        <div className="bg-white border border-stone-200 rounded-xl p-5">
          <div className="flex items-center justify-between text-stone-500 text-xs mb-2">
            <span>近 24h Token 消耗 / 缓存命中</span>
            <Zap className="h-4 w-4 text-stone-400" />
          </div>
          <div className="text-2xl font-semibold font-mono text-stone-900">
            {(ov?.tokens24h ?? 0).toLocaleString()}
          </div>
          <div className="text-xs text-stone-500 mt-1.5 font-mono">
            Prompt Cache: {(ov?.cachedTokens24h ?? 0).toLocaleString()} tok · 费用 ¥{formatMicros(ov?.costMicros24h, 4)}
          </div>
        </div>

        <div className="bg-white border border-stone-200 rounded-xl p-5">
          <div className="flex items-center justify-between text-stone-500 text-xs mb-2">
            <span>近 24h 平均 TTFT</span>
            <Gauge className="h-4 w-4 text-stone-400" />
          </div>
          <div className="text-2xl font-semibold font-mono text-stone-900">
            {ov?.avgTtftMs24h ?? 0} <span className="text-sm font-normal text-stone-500">ms</span>
          </div>
          <div className="text-xs text-stone-500 mt-1.5">
            基于 (tenant_id, created_at, id) 索引聚合
          </div>
        </div>
      </div>

      {/* Model Catalog */}
      <div className="bg-white border border-stone-200 rounded-xl overflow-hidden">
        <div className="px-5 py-4 border-b border-stone-200 flex items-center justify-between">
          <div className="flex items-center gap-2">
            <Cpu className="h-4 w-4 text-stone-500" />
            <h3 className="text-sm font-semibold text-stone-900">已配置模型目录与微元定价</h3>
          </div>
          <span className="text-xs text-stone-500">单位：微元 / 1K Tokens（纯整数计费）</span>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="bg-stone-50 text-stone-500 border-b border-stone-200">
              <tr>
                <th className="px-5 py-3 font-medium">模型名称</th>
                <th className="px-4 py-3 font-medium">上游节点池</th>
                <th className="px-4 py-3 font-medium">上下文 / 最大输出</th>
                <th className="px-4 py-3 font-medium">输入 / 缓存 / 输出 (微元/1K)</th>
                <th className="px-4 py-3 font-medium">能力标签</th>
                <th className="px-4 py-3 font-medium">状态</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-stone-100">
              {models.map((m) => (
                <tr key={m.id} className="hover:bg-stone-50/70">
                  <td className="px-5 py-3 font-mono font-medium text-stone-900">{m.name}</td>
                  <td className="px-4 py-3 font-mono text-stone-600">{m.upstreams.join(', ')}</td>
                  <td className="px-4 py-3 font-mono text-stone-600">
                    {m.contextWindowTokens.toLocaleString()} / {m.maxOutputTokens.toLocaleString()}
                  </td>
                  <td className="px-4 py-3 font-mono text-stone-700">
                    {m.inputPriceMicrosPer1k} / {m.cachedInputPriceMicrosPer1k} / {m.outputPriceMicrosPer1k}
                  </td>
                  <td className="px-4 py-3">
                    <div className="flex flex-wrap gap-1">
                      {m.capabilities.streaming && (
                        <span className="px-1.5 py-0.5 rounded bg-stone-100 text-stone-700">SSE</span>
                      )}
                      {m.capabilities.tools && (
                        <span className="px-1.5 py-0.5 rounded bg-stone-100 text-stone-700">Tools</span>
                      )}
                      {m.capabilities.prompt_cache && (
                        <span className="px-1.5 py-0.5 rounded bg-stone-100 text-stone-700">Cache</span>
                      )}
                      {m.capabilities.reasoning?.supported && (
                        <span className="px-1.5 py-0.5 rounded bg-amber-50 text-amber-800 border border-amber-200">
                          Reasoning
                        </span>
                      )}
                    </div>
                  </td>
                  <td className="px-4 py-3">
                    <span
                      className={`inline-flex px-2 py-0.5 rounded-full text-[11px] font-medium ${
                        m.status === 'ACTIVE' ? 'bg-emerald-50 text-emerald-700' : 'bg-stone-100 text-stone-500'
                      }`}
                    >
                      {m.status}
                    </span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  )
}
