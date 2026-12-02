import { useEffect, useState } from 'react'
import { Activity, Key, LayoutDashboard, LogOut, ShieldCheck, Terminal } from 'lucide-react'
import { adminApi, clearTokens, getAccessToken, setOnAuthExpired } from './lib/api'
import { ApiKeysPage } from './pages/ApiKeysPage'
import { LoginPage } from './pages/LoginPage'
import { LogsPage } from './pages/LogsPage'
import { OverviewPage } from './pages/OverviewPage'
import { PlaygroundPage } from './pages/PlaygroundPage'

type NavTab = 'overview' | 'keys' | 'logs' | 'playground'

export function App() {
  const [authed, setAuthed] = useState<boolean>(() => Boolean(getAccessToken()))
  const [tab, setTab] = useState<NavTab>('overview')

  useEffect(() => {
    setOnAuthExpired(() => setAuthed(false))
  }, [])

  async function handleLogout() {
    await adminApi.logout().catch(() => {})
    clearTokens()
    setAuthed(false)
  }

  if (!authed) {
    return <LoginPage onLoggedIn={() => setAuthed(true)} />
  }

  const navItems: Array<{ id: NavTab; label: string; icon: typeof LayoutDashboard }> = [
    { id: 'overview', label: '配额与概览', icon: LayoutDashboard },
    { id: 'keys', label: 'API Keys', icon: Key },
    { id: 'logs', label: '日志与账本', icon: Activity },
    { id: 'playground', label: 'SSE Playground', icon: Terminal },
  ]

  return (
    <div className="min-h-screen flex bg-stone-50 text-stone-900">
      {/* Sidebar */}
      <aside className="w-60 shrink-0 bg-white border-r border-stone-200 flex flex-col justify-between p-4">
        <div>
          <div className="flex items-center gap-2.5 px-2 py-2 mb-6">
            <div className="h-8 w-8 rounded-lg bg-stone-900 text-white flex items-center justify-center">
              <ShieldCheck className="h-4 w-4" />
            </div>
            <div>
              <div className="text-sm font-semibold tracking-tight">MeterGW</div>
              <div className="text-[11px] text-stone-500">LLM API Gateway</div>
            </div>
          </div>

          <nav className="space-y-1">
            {navItems.map((item) => {
              const Icon = item.icon
              const active = tab === item.id
              return (
                <button
                  key={item.id}
                  onClick={() => setTab(item.id)}
                  className={`w-full flex items-center gap-2.5 px-3 py-2 text-xs font-medium rounded-lg transition-colors cursor-pointer ${
                    active ? 'bg-stone-900 text-white' : 'text-stone-600 hover:bg-stone-100 hover:text-stone-900'
                  }`}
                >
                  <Icon className="h-4 w-4" />
                  {item.label}
                </button>
              )
            })}
          </nav>
        </div>

        <button
          onClick={handleLogout}
          className="flex items-center gap-2 px-3 py-2 text-xs font-medium text-stone-600 hover:text-red-700 hover:bg-red-50 rounded-lg transition-colors cursor-pointer"
        >
          <LogOut className="h-4 w-4" />
          退出登录（吊销 RT）
        </button>
      </aside>

      {/* Main Content */}
      <main className="flex-1 p-6 lg:p-8 max-w-6xl">
        {tab === 'overview' && <OverviewPage />}
        {tab === 'keys' && <ApiKeysPage />}
        {tab === 'logs' && <LogsPage />}
        {tab === 'playground' && <PlaygroundPage />}
      </main>
    </div>
  )
}
