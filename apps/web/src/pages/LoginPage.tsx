import { useState, type FormEvent } from 'react'
import { KeyRound, ShieldCheck } from 'lucide-react'
import { adminApi, ApiError, saveTokens } from '../lib/api'

export function LoginPage({ onLoggedIn }: { onLoggedIn: () => void }) {
  const [email, setEmail] = useState('demo@metergw.dev')
  const [password, setPassword] = useState('metergw123')
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(false)

  async function handleSubmit(e: FormEvent) {
    e.preventDefault()
    setError('')
    setLoading(true)
    try {
      const res = await adminApi.login(email, password)
      saveTokens(res.accessToken, res.refreshToken)
      onLoggedIn()
    } catch (err) {
      setError(err instanceof ApiError ? err.message : '登录失败，请检查服务端是否运行')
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

        <form onSubmit={handleSubmit} className="space-y-4">
          <div>
            <label className="block text-xs font-medium text-stone-600 mb-1.5">Email</label>
            <input
              type="email"
              required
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
            <KeyRound className="h-4 w-4" />
            {loading ? '正在验证...' : '登录控制台'}
          </button>
        </form>

        <div className="mt-6 pt-4 border-t border-stone-100 text-xs text-stone-500 space-y-1">
          <p>默认演示账号已自动填充：<span className="font-mono text-stone-700">demo@metergw.dev / metergw123</span></p>
          <p>采用 JWT 双 Token + Redis GETDEL 一次性轮换与前端 Promise Singleflight 无感刷新锁。</p>
        </div>
      </div>
    </div>
  )
}
