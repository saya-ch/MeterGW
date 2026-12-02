// =========================================================================
// MeterGW Console HTTP 客户端（Promise Singleflight 无感刷新锁）
//
// 核心工程设计：
//   - 后端 Refresh Token 启用一次性轮换（GETDEL）+ 重放家族吊销；
//   - 当 Access Token 过期时，前端页面上的多个 TanStack Query 并发请求会同时收到 401；
//   - 若每个 401 各自调 /admin/auth/refresh，第 2 个并发请求会因旧 jti 已被消费
//     而触发后端安全告警并吊销整个登录态；
//   - 因此必须用模块级 Promise Singleflight 锁（refreshPromise）：并发 401 共享
//     同一次刷新请求，拿到新 Access Token 后全部无感重试原请求。
// =========================================================================

const ACCESS_KEY = 'metergw_access_token'
const REFRESH_KEY = 'metergw_refresh_token'

export function getAccessToken(): string | null {
  return localStorage.getItem(ACCESS_KEY)
}

export function getRefreshToken(): string | null {
  return localStorage.getItem(REFRESH_KEY)
}

export function saveTokens(accessToken: string, refreshToken: string): void {
  localStorage.setItem(ACCESS_KEY, accessToken)
  localStorage.setItem(REFRESH_KEY, refreshToken)
}

export function clearTokens(): void {
  localStorage.removeItem(ACCESS_KEY)
  localStorage.removeItem(REFRESH_KEY)
}

/**
 * 纯整数微元格式化（1 元 = 1,000,000 微元），避免浮点数精度误差
 */
export function formatMicros(microsStr: string | undefined, decimals = 4): string {
  if (!microsStr) return '0.0000'
  const negative = microsStr.startsWith('-')
  const clean = negative ? microsStr.slice(1) : microsStr
  if (!/^\d+$/.test(clean)) return '0.0000'
  const val = BigInt(clean)
  const whole = val / 1_000_000n
  const frac = (val % 1_000_000n).toString().padStart(6, '0').slice(0, decimals)
  return `${negative ? '-' : ''}${whole.toString()}.${frac}`
}

export class ApiError extends Error {
  status: number
  code: string
  constructor(status: number, code: string, message: string) {
    super(message)
    this.status = status
    this.code = code
  }
}

let refreshPromise: Promise<string | null> | null = null
let onAuthExpiredCallback: (() => void) | null = null

export function setOnAuthExpired(cb: () => void): void {
  onAuthExpiredCallback = cb
}

async function refreshAccessTokenSingleflight(): Promise<string | null> {
  if (refreshPromise) return refreshPromise

  refreshPromise = (async () => {
    const rt = getRefreshToken()
    if (!rt) return null

    try {
      const res = await fetch('/admin/auth/refresh', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ refreshToken: rt }),
      })
      if (!res.ok) {
        clearTokens()
        onAuthExpiredCallback?.()
        return null
      }
      const data = (await res.json()) as { accessToken: string; refreshToken: string }
      saveTokens(data.accessToken, data.refreshToken)
      return data.accessToken
    } catch {
      return null
    } finally {
      refreshPromise = null
    }
  })()

  return refreshPromise
}

export async function apiFetch<T>(path: string, init: RequestInit = {}, retry = true): Promise<T> {
  const token = getAccessToken()
  const headers = new Headers(init.headers)
  if (!headers.has('Content-Type') && init.body) {
    headers.set('Content-Type', 'application/json')
  }
  if (token) {
    headers.set('Authorization', `Bearer ${token}`)
  }

  const res = await fetch(path, { ...init, headers })

  if (res.status === 401 && retry && !path.startsWith('/admin/auth/')) {
    const newToken = await refreshAccessTokenSingleflight()
    if (newToken) {
      return apiFetch<T>(path, init, false)
    }
  }

  const text = await res.text()
  const json = text ? (JSON.parse(text) as Record<string, unknown>) : {}
  if (!res.ok) {
    const errObj = json.error as { code?: string; message?: string } | undefined
    throw new ApiError(res.status, errObj?.code ?? 'request_failed', errObj?.message ?? `HTTP ${res.status}`)
  }
  return json as T
}

// =========================================================================
// 类型定义与接口封装
// =========================================================================

export interface MeResponse {
  user: { id: number; email: string; tenantId: number }
  tenant: {
    id: number
    name: string
    dbBalanceMicros: string
    liveBalanceMicros: string
    reservedMicros: string
    rpmLimit: number
    tpmLimit: number
    createdAt: string
  }
}

export interface OverviewResponse {
  windowHours: number
  activeApiKeys: number
  requests24h: number
  tokens24h: number
  cachedTokens24h: number
  costMicros24h: string
  avgTtftMs24h: number
  errors24h: number
  modelBreakdown: Array<{ model: string; requests: number; costMicros: string }>
}

export interface ApiKeyItem {
  id: number
  name: string
  keyPrefix: string
  status: 'ACTIVE' | 'REVOKED'
  rpmLimit: number
  tpmLimit: number
  createdAt: string
}

export interface ModelItem {
  id: number
  name: string
  upstreams: string[]
  contextWindowTokens: number
  maxOutputTokens: number
  capabilities: {
    streaming?: boolean
    tools?: boolean
    vision?: boolean
    prompt_cache?: boolean
    reasoning?: { supported?: boolean; efforts?: string[] }
  }
  inputPriceMicrosPer1k: string
  cachedInputPriceMicrosPer1k: string
  outputPriceMicrosPer1k: string
  status: 'ACTIVE' | 'DISABLED'
}

export interface LogItem {
  id: string
  requestId: string
  apiKeyId: number
  model: string
  upstream: string
  httpStatus: number
  ttftMs: number
  latencyMs: number
  totalTokens: number
  cachedPromptTokens: number
  reasoningTokens: number
  costMicros: string
  createdAt: string
}

export interface LogsPageResponse {
  items: LogItem[]
  nextCursor: string | null
  hasMore: boolean
  queryMs: number
}

export interface LedgerItem {
  id: string
  requestId: string
  apiKeyId: number
  model: string
  status: 'RESERVED' | 'SETTLED' | 'RELEASED'
  reservedMicros: string
  actualMicros: string
  promptTokens: number
  cachedPromptTokens: number
  completionTokens: number
  reasoningTokens: number
  createdAt: string
  settledAt: string | null
}

export interface LedgersPageResponse {
  items: LedgerItem[]
  nextBeforeId: string | null
  hasMore: boolean
}

export const adminApi = {
  register: (email: string, password: string, tenantName?: string) =>
    apiFetch<{ accessToken: string; refreshToken: string; user: { id: number; email: string; tenantId: number } }>(
      '/admin/auth/register',
      { method: 'POST', body: JSON.stringify({ email, password, tenantName }) },
    ),
  login: (email: string, password: string) =>
    apiFetch<{ accessToken: string; refreshToken: string; user: { id: number; email: string; tenantId: number } }>(
      '/admin/auth/login',
      { method: 'POST', body: JSON.stringify({ email, password }) },
    ),
  logout: () =>
    apiFetch<{ ok: boolean }>('/admin/auth/logout', {
      method: 'POST',
      body: JSON.stringify({ refreshToken: getRefreshToken() ?? '' }),
    }),
  me: () => apiFetch<MeResponse>('/admin/me'),
  overview: () => apiFetch<OverviewResponse>('/admin/overview'),
  topup: (amountMicros: string) =>
    apiFetch<{ ok: boolean; balanceMicros: string }>('/admin/tenant/topup', {
      method: 'POST',
      body: JSON.stringify({ amountMicros }),
    }),
  apiKeys: () => apiFetch<{ items: ApiKeyItem[] }>('/admin/api-keys'),
  createApiKey: (body: { name: string; rpmLimit: number; tpmLimit: number }) =>
    apiFetch<ApiKeyItem & { rawKey: string }>('/admin/api-keys', {
      method: 'POST',
      body: JSON.stringify(body),
    }),
  revokeApiKey: (id: number) =>
    apiFetch<{ ok: boolean }>(`/admin/api-keys/${id}/revoke`, { method: 'POST' }),
  models: () => apiFetch<{ items: ModelItem[] }>('/admin/models'),
  logs: (params: { limit?: number; cursor?: string | null; model?: string; httpStatus?: string }) => {
    const qs = new URLSearchParams()
    if (params.limit) qs.set('limit', String(params.limit))
    if (params.cursor) qs.set('cursor', params.cursor)
    if (params.model) qs.set('model', params.model)
    if (params.httpStatus) qs.set('httpStatus', params.httpStatus)
    return apiFetch<LogsPageResponse>(`/admin/logs?${qs.toString()}`)
  },
  ledgers: (params: { limit?: number; beforeId?: string | null }) => {
    const qs = new URLSearchParams()
    if (params.limit) qs.set('limit', String(params.limit))
    if (params.beforeId) qs.set('beforeId', params.beforeId)
    return apiFetch<LedgersPageResponse>(`/admin/ledgers?${qs.toString()}`)
  },
}
