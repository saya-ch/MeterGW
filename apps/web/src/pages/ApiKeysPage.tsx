import { useState, type FormEvent } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Check, Copy, Key, Plus, ShieldOff } from 'lucide-react'
import { adminApi } from '../lib/api'

export function ApiKeysPage() {
  const qc = useQueryClient()
  const keysQuery = useQuery({ queryKey: ['api-keys'], queryFn: adminApi.apiKeys })

  const [name, setName] = useState('')
  const [rpmLimit, setRpmLimit] = useState('120')
  const [tpmLimit, setTpmLimit] = useState('60000')
  const [newRawKey, setNewRawKey] = useState<string | null>(null)
  const [copied, setCopied] = useState(false)

  const createMutation = useMutation({
    mutationFn: adminApi.createApiKey,
    onSuccess: (data) => {
      setNewRawKey(data.rawKey)
      setName('')
      qc.invalidateQueries({ queryKey: ['api-keys'] })
      qc.invalidateQueries({ queryKey: ['overview'] })
    },
  })

  const revokeMutation = useMutation({
    mutationFn: (id: number) => adminApi.revokeApiKey(id),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['api-keys'] })
      qc.invalidateQueries({ queryKey: ['overview'] })
    },
  })

  function handleCreate(e: FormEvent) {
    e.preventDefault()
    createMutation.mutate({
      name: name.trim() || 'New API Key',
      rpmLimit: Number(rpmLimit) || 120,
      tpmLimit: Number(tpmLimit) || 60_000,
    })
  }

  async function handleCopy(text: string) {
    await navigator.clipboard.writeText(text)
    setCopied(true)
    setTimeout(() => setCopied(false), 1800)
  }

  const keys = keysQuery.data?.items ?? []

  return (
    <div className="space-y-6">
      <div>
        <h2 className="text-xl font-semibold tracking-tight text-stone-900">API Key 管理</h2>
        <p className="text-sm text-stone-500 mt-0.5">
          数据库仅存 SHA-256 哈希；吊销后先更新 MySQL 再立即删除 Redis 鉴权缓存，毫秒级失效。
        </p>
      </div>

      {/* Create Key Form */}
      <form
        onSubmit={handleCreate}
        className="bg-white border border-stone-200 rounded-xl p-5 grid grid-cols-1 md:grid-cols-4 gap-3 items-end"
      >
        <div>
          <label className="block text-xs font-medium text-stone-600 mb-1">名称</label>
          <input
            type="text"
            placeholder="例如：Production Agent"
            value={name}
            onChange={(e) => setName(e.target.value)}
            className="w-full px-3 py-2 text-sm border border-stone-300 rounded-lg focus:outline-none focus:border-stone-900"
          />
        </div>
        <div>
          <label className="block text-xs font-medium text-stone-600 mb-1">Key RPM 限制</label>
          <input
            type="number"
            min={1}
            value={rpmLimit}
            onChange={(e) => setRpmLimit(e.target.value)}
            className="w-full px-3 py-2 text-sm font-mono border border-stone-300 rounded-lg focus:outline-none focus:border-stone-900"
          />
        </div>
        <div>
          <label className="block text-xs font-medium text-stone-600 mb-1">Key TPM 限制</label>
          <input
            type="number"
            min={1000}
            value={tpmLimit}
            onChange={(e) => setTpmLimit(e.target.value)}
            className="w-full px-3 py-2 text-sm font-mono border border-stone-300 rounded-lg focus:outline-none focus:border-stone-900"
          />
        </div>
        <button
          type="submit"
          disabled={createMutation.isPending}
          className="inline-flex items-center justify-center gap-1.5 px-4 py-2 text-sm font-medium bg-stone-900 hover:bg-stone-800 text-white rounded-lg transition-colors cursor-pointer disabled:opacity-50"
        >
          <Plus className="h-4 w-4" />
          签发新 Key
        </button>
      </form>

      {/* One-time Raw Key Banner */}
      {newRawKey && (
        <div className="bg-amber-50 border border-amber-300 rounded-xl p-4 flex flex-wrap items-center justify-between gap-3">
          <div>
            <div className="text-xs font-semibold text-amber-900">新 API Key 已生成（明文仅展示这一次，请立即保存）：</div>
            <div className="font-mono text-sm text-amber-950 mt-1 break-all">{newRawKey}</div>
          </div>
          <button
            onClick={() => handleCopy(newRawKey)}
            className="inline-flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium bg-amber-900 text-white rounded-lg hover:bg-amber-800 cursor-pointer"
          >
            {copied ? <Check className="h-3.5 w-3.5" /> : <Copy className="h-3.5 w-3.5" />}
            {copied ? '已复制' : '复制明文'}
          </button>
        </div>
      )}

      {/* Keys Table */}
      <div className="bg-white border border-stone-200 rounded-xl overflow-hidden">
        <div className="px-5 py-4 border-b border-stone-200 flex items-center gap-2">
          <Key className="h-4 w-4 text-stone-500" />
          <h3 className="text-sm font-semibold text-stone-900">已签发密钥列表 ({keys.length})</h3>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="bg-stone-50 text-stone-500 border-b border-stone-200">
              <tr>
                <th className="px-5 py-3 font-medium">ID</th>
                <th className="px-4 py-3 font-medium">名称</th>
                <th className="px-4 py-3 font-medium">前缀</th>
                <th className="px-4 py-3 font-medium">RPM / TPM</th>
                <th className="px-4 py-3 font-medium">状态</th>
                <th className="px-4 py-3 font-medium">创建时间</th>
                <th className="px-4 py-3 font-medium text-right">操作</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-stone-100">
              {keys.map((k) => (
                <tr key={k.id} className="hover:bg-stone-50/70">
                  <td className="px-5 py-3 font-mono text-stone-500">#{k.id}</td>
                  <td className="px-4 py-3 font-medium text-stone-900">{k.name}</td>
                  <td className="px-4 py-3 font-mono text-stone-700">{k.keyPrefix}••••••••</td>
                  <td className="px-4 py-3 font-mono text-stone-600">
                    {k.rpmLimit.toLocaleString()} / {k.tpmLimit.toLocaleString()}
                  </td>
                  <td className="px-4 py-3">
                    <span
                      className={`inline-flex px-2 py-0.5 rounded-full text-[11px] font-medium ${
                        k.status === 'ACTIVE' ? 'bg-emerald-50 text-emerald-700' : 'bg-red-50 text-red-700'
                      }`}
                    >
                      {k.status}
                    </span>
                  </td>
                  <td className="px-4 py-3 text-stone-500 font-mono">{new Date(k.createdAt).toLocaleString()}</td>
                  <td className="px-4 py-3 text-right">
                    {k.status === 'ACTIVE' ? (
                      <button
                        onClick={() => revokeMutation.mutate(k.id)}
                        disabled={revokeMutation.isPending}
                        className="inline-flex items-center gap-1 px-2.5 py-1 text-xs text-red-700 hover:bg-red-50 border border-red-200 rounded-md cursor-pointer"
                      >
                        <ShieldOff className="h-3 w-3" />
                        吊销
                      </button>
                    ) : (
                      <span className="text-stone-400">已失效</span>
                    )}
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
