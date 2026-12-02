import { useState, type FormEvent } from 'react'
import { KeyRound, ShieldCheck, UserPlus } from 'lucide-react'
import { adminApi, ApiError, saveTokens } from '../lib/api'

export function LoginPage({ onLoggedIn }: { onLoggedIn: () => void }) {
  const [mode, setMode] = useState<'login' | 'register'>('login')
  const [tenantName, setTenantName] = useState('')
  const [email, setEmail] = useState('demo@metergw.dev')
  const [password, setPassword] = useState('metergw123')
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(false)

  function switchMode(next: 'login' | 'register') {
    setMode(next)
    setError('')
    if (next === 'register') {
      setEmail('')
      setPassword('')
    } else {
      setEmail('demo@metergw.dev')
      setPassword('metergw123')
    }
  }

  async function handleSubmit(e: FormEvent) {
    e.preventDefault()
    setError('')
    setLoading(true)
    try {
      const res =
        mode === 'login'
          ? await adminApi.login(email, password)
          : await adminApi.register(email, password, tenantName.trim() || undefined)
      saveTokens(res.accessToken, res.refreshToken)
      onLoggedIn()
    } catch (err) {
      setError(err instanceof ApiError ? err.message : '请求失败，请检查服务端是否运行')
    } finally {
      setLoading(false)
    }
  }

  return (
    <div className="min-h-screen flex items-center justify-center bg-stone-50 px-4">
      <div className="w-full max-w-md bg-white border border-stone-200 rounded-xl p-8">
        <div className="flex items-center gap-3 mb-6">
          <div className="h-10 w-10 rounded-lg bg-stone-900 text-white flex items-center justify-center">
            <ShieldCheck className="h-5 w-5" />
          </div>
          <div>
            <h1 className="text-lg font-semibold tracking-tight text-stone-900">MeterGW Console</h1>
            <p className="text-xs text-stone-500">Multi-tenant LLM API Gateway &amp; Quota Metering</p>
          </div>
        </div>

        {/* Mode Switch */}
        <div className="grid grid-cols-2 gap-1 p-1 bg-stone-100 rounded-lg mb-5">
          <button
            type="button"
            onClick={() => switchMode('login')}
            className={`py-1.5 text-xs font-medium rounded-md transition-colors cursor-pointer ${
              mode === 'login' ? 'bg-white text-stone-900 shadow-xs' : 'text-stone-500 hover:text-stone-800'
            }`}
          >
            账号登录
          </button>
          <button
            type="button"
            onClick={() => switchMode('register')}
            className={`py-1.5 text-xs font-medium rounded-md transition-colors cursor-pointer ${
              mode === 'register' ? 'bg-white text-stone-900 shadow-xs' : 'text-stone-500 hover:text-stone-800'
            }`}
          >
            注册新租户
          </button>
        </div>

        <form onSubmit={handleSubmit} className="space-y-4">
          {mode === 'register' && (
            <div>
              <label className="block text-xs font-medium text-stone-600 mb-1.5">租户 / 工作区名称</label>
              <input
                type="text"
                placeholder="例如：Acme AI Lab（选填）"
                value={tenantName}
                onChange={(e) => setTenantName(e.target.value)}
                className="w-full px-3 py-2 text-sm border border-stone-300 rounded-lg focus:outline-none focus:border-stone-900"
              />
            </div>
          )}

          <div>
            <label className="block text-xs font-medium text-stone-600 mb-1.5">Email</label>
            <input
              type="email"
              required
              placeholder="you@example.com"
              value={email}
              onChange={(e) => setEmail(e.target.value)}
              className="w-full px-3 py-2 text-sm border border-stone-300 rounded-lg focus:outline-none focus:border-stone-900"
            />
          </div>

          <div>
            <label className="block text-xs font-medium text-stone-600 mb-1.5">Password</label>
            <input
              type="password"
              required
              minLength={6}
              placeholder={mode === 'register' ? '至少 6 位密码' : ''}
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              className="w-full px-3 py-2 text-sm border border-stone-300 rounded-lg focus:outline-none focus:border-stone-900"
            />
          </div>

          {error && (
            <div className="text-xs text-red-700 bg-red-50 border border-red-200 rounded-lg px-3 py-2">{error}</div>
          )}

          <button
            type="submit"
            disabled={loading}
            className="w-full flex items-center justify-center gap-2 py-2.5 px-4 bg-stone-900 hover:bg-stone-800 disabled:opacity-50 text-white text-sm font-medium rounded-lg transition-colors cursor-pointer"
          >
            {mode === 'login' ? <KeyRound className="h-4 w-4" /> : <UserPlus className="h-4 w-4" />}
            {loading ? '正在提交...' : mode === 'login' ? '登录控制台' : '创建独立租户并登录'}
          </button>
        </form>

        <div className="mt-6 pt-4 border-t border-stone-100 text-xs text-stone-500 space-y-1">
          {mode === 'login' ? (
            <p>
              演示账号：<span className="font-mono text-stone-700">demo@metergw.dev / metergw123</span>
            </p>
          ) : (
            <p>注册将在事务内创建独立租户、赠送 ¥10.00 体验额度，并采用随机盐 scrypt 存储密码。</p>
          )}
          <p>认证采用 JWT 双 Token + Redis GETDEL 一次性轮换与前端 Promise Singleflight 无感刷新锁。</p>
        </div>
      </div>
    </div>
  )
}
