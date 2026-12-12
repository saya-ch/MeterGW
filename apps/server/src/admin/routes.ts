import { createHash, randomBytes } from 'node:crypto'
import { performance } from 'node:perf_hooks'
import type { FastifyInstance } from 'fastify'
import { prisma } from '../infra/prisma.js'
import { ensureRedisConnected, redis } from '../infra/redis.js'
import { invalidateApiKeyCache } from '../gateway/cache.js'
import { quotaKey, reserveKey, reservePendingKey } from '../lua/quota-limiter.js'
import {
  hashPassword,
  issueTokenPair,
  requireAdminAuth,
  revokeRefreshToken,
  rotateRefreshToken,
  verifyPassword,
} from './auth.js'

// =========================================================================
// Phase 4：Control Plane Admin API
//
// 职责：
//   - /admin/auth/*   : 登录、一次性 Refresh Token 轮换（带重放检测）、登出吊销
//   - /admin/me       : 当前租户信息与实时余额（MySQL + Redis 热态同步展示）
//   - /admin/tenant/topup : 模拟充值（MySQL 事务 + Redis 增量同步）
//   - /admin/api-keys : API Key 签发（明文仅展示一次）/ 列表 / 吊销（同步失效 Redis 缓存）
//   - /admin/models   : 模型目录、定价与能力矩阵（用于前端展示与 Playground 下拉）
//   - /admin/overview : 租户用量聚合概览
//   - /admin/logs     : (created_at, id) 复合索引游标深分页（Exp 4 生产落点）
//   - /admin/ledgers  : 账本流水明细（全部 bigint 微元序列化为 string）
// =========================================================================

function sha256(input: string): string {
  return createHash('sha256').update(input).digest('hex')
}

interface LogCursor {
  createdAt: string
  id: string
}

function encodeCursor(c: LogCursor): string {
  return Buffer.from(JSON.stringify(c), 'utf8').toString('base64url')
}

function decodeCursor(raw: string): LogCursor | null {
  try {
    const obj = JSON.parse(Buffer.from(raw, 'base64url').toString('utf8')) as Partial<LogCursor>
    if (typeof obj.createdAt === 'string' && typeof obj.id === 'string' && /^\d+$/.test(obj.id)) {
      return { createdAt: obj.createdAt, id: obj.id }
    }
    return null
  } catch {
    return null
  }
}

export function registerAdminRoutes(app: FastifyInstance): void {
  // -----------------------------------------------------------------------
  // 1. 认证接口（公开：注册、登录、刷新轮换、登出）
  // -----------------------------------------------------------------------
  app.post<{ Body: { email?: string; password?: string; tenantName?: string } }>(
    '/admin/auth/register',
    async (request, reply) => {
      const email = (request.body?.email ?? '').trim().toLowerCase()
      const password = request.body?.password ?? ''
      const tenantName = (request.body?.tenantName ?? '').trim() || `${email.split('@')[0] || 'User'}'s Workspace`

      if (!email || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) {
        return reply.code(400).send({ error: { message: '请输入有效的邮箱地址', code: 'invalid_email' } })
      }
      if (password.length < 6) {
        return reply.code(400).send({ error: { message: '密码长度至少为 6 位', code: 'weak_password' } })
      }

      const existing = await prisma.user.findUnique({ where: { email }, select: { id: true } })
      if (existing) {
        return reply.code(409).send({ error: { message: '该邮箱已注册，请直接登录', code: 'email_exists' } })
      }

      const passwordHash = hashPassword(password)
      const created = await prisma.$transaction(async (tx) => {
        const tenant = await tx.tenant.create({
          data: {
            name: tenantName,
            balanceMicros: 10_000_000n, // 新租户赠送 ¥10.00 体验额度
            rpmLimit: 300,
            tpmLimit: 100_000,
          },
        })
        const user = await tx.user.create({
          data: {
            email,
            passwordHash,
            tenantId: tenant.id,
          },
        })
        return { tenant, user }
      })

      const pair = await issueTokenPair({
        userId: created.user.id,
        tenantId: created.tenant.id,
        email: created.user.email,
      })

      return reply.code(201).send({
        ...pair,
        user: { id: created.user.id, email: created.user.email, tenantId: created.tenant.id },
      })
    },
  )

  app.post<{ Body: { email?: string; password?: string } }>('/admin/auth/login', async (request, reply) => {
    const email = (request.body?.email ?? '').trim().toLowerCase()
    const password = request.body?.password ?? ''
    if (!email || !password) {
      return reply.code(400).send({ error: { message: 'Email and password are required', code: 'bad_request' } })
    }

    const user = await prisma.user.findUnique({ where: { email } })
    if (!user || !verifyPassword(password, user.passwordHash)) {
      return reply.code(401).send({ error: { message: 'Invalid email or password', code: 'invalid_credentials' } })
    }

    const pair = await issueTokenPair({ userId: user.id, tenantId: user.tenantId, email: user.email })
    return reply.send({
      ...pair,
      user: { id: user.id, email: user.email, tenantId: user.tenantId },
    })
  })

  app.post<{ Body: { refreshToken?: string } }>('/admin/auth/refresh', async (request, reply) => {
    const refreshToken = request.body?.refreshToken ?? ''
    if (!refreshToken) {
      return reply.code(400).send({ error: { message: 'Missing refreshToken', code: 'bad_request' } })
    }

    const result = await rotateRefreshToken(refreshToken)
    if (!result.ok) {
      if (result.reason === 'reused_token') {
        request.log.warn('SECURITY ALERT: Refresh token replay detected; revoked token family')
        return reply.code(401).send({
          error: { message: 'Refresh token reuse detected. Please log in again.', code: 'refresh_token_reused' },
        })
      }
      return reply.code(401).send({
        error: { message: 'Invalid or expired refresh token', code: 'invalid_refresh_token' },
      })
    }

    return reply.send({
      accessToken: result.accessToken,
      refreshToken: result.refreshToken,
      expiresInSec: result.expiresInSec,
      user: { id: result.user.userId, email: result.user.email, tenantId: result.user.tenantId },
    })
  })

  app.post<{ Body: { refreshToken?: string } }>('/admin/auth/logout', async (request, reply) => {
    const refreshToken = request.body?.refreshToken ?? ''
    if (refreshToken) {
      await revokeRefreshToken(refreshToken)
    }
    return reply.send({ ok: true })
  })

  // -----------------------------------------------------------------------
  // 2. 受保护的租户管理接口
  // -----------------------------------------------------------------------
  app.register(async (protectedApp) => {
    protectedApp.addHook('preHandler', requireAdminAuth)

    // 当前用户与租户实时额度
    protectedApp.get('/admin/me', async (request, reply) => {
      const { userId, tenantId, email } = request.adminUser!
      const tenant = await prisma.tenant.findUnique({ where: { id: tenantId } })
      if (!tenant) {
        return reply.code(404).send({ error: { message: 'Tenant not found', code: 'not_found' } })
      }

      await ensureRedisConnected()
      const redisBalance = await redis.get(quotaKey(tenantId))
      const pendingReqIds = await redis.zrange(reservePendingKey(tenantId), 0, -1)
      let pendingTotal = 0n
      if (pendingReqIds.length > 0) {
        const pipeline = redis.pipeline()
        for (const reqId of pendingReqIds) {
          pipeline.hget(reserveKey(tenantId, reqId), 'reservedMicros')
        }
        const rows = await pipeline.exec()
        for (const row of rows ?? []) {
          const raw = row?.[1]
          if (typeof raw === 'string') {
            pendingTotal += BigInt(raw)
          }
        }
      }

      return reply.send({
        user: { id: userId, email, tenantId },
        tenant: {
          id: tenant.id,
          name: tenant.name,
          dbBalanceMicros: tenant.balanceMicros.toString(),
          liveBalanceMicros: redisBalance ?? tenant.balanceMicros.toString(),
          reservedMicros: pendingTotal.toString(),
          rpmLimit: tenant.rpmLimit,
          tpmLimit: tenant.tpmLimit,
          createdAt: tenant.createdAt.toISOString(),
        },
      })
    })

    // 模拟租户充值（MySQL 增量 + Redis 热态同步）
    protectedApp.post<{ Body: { amountMicros?: string } }>('/admin/tenant/topup', async (request, reply) => {
      const { tenantId } = request.adminUser!
      const raw = request.body?.amountMicros ?? ''
      if (!/^\d+$/.test(raw)) {
        return reply.code(400).send({ error: { message: 'amountMicros must be a positive integer string', code: 'bad_request' } })
      }
      const delta = BigInt(raw)
      if (delta <= 0n || delta > 1_000_000_000_000n) {
        return reply.code(400).send({ error: { message: 'amountMicros out of allowed range', code: 'bad_request' } })
      }

      const updated = await prisma.tenant.update({
        where: { id: tenantId },
        data: { balanceMicros: { increment: delta } },
      })

      // 若 Redis 已水合该租户余额，同步原子加钱
      await ensureRedisConnected()
      const balKey = quotaKey(tenantId)
      const exists = await redis.exists(balKey)
      if (exists === 1) {
        await redis.incrby(balKey, Number(delta))
      }

      return reply.send({
        ok: true,
        balanceMicros: updated.balanceMicros.toString(),
      })
    })

    // API Key 列表
    protectedApp.get('/admin/api-keys', async (request) => {
      const { tenantId } = request.adminUser!
      const keys = await prisma.apiKey.findMany({
        where: { tenantId },
        orderBy: { id: 'desc' },
        select: {
          id: true,
          name: true,
          keyPrefix: true,
          status: true,
          rpmLimit: true,
          tpmLimit: true,
          createdAt: true,
        },
      })
      return {
        items: keys.map((k) => ({ ...k, createdAt: k.createdAt.toISOString() })),
      }
    })

    // 签发新 API Key（明文仅本次返回）
    protectedApp.post<{ Body: { name?: string; rpmLimit?: number; tpmLimit?: number } }>(
      '/admin/api-keys',
      async (request, reply) => {
        const { tenantId } = request.adminUser!
        const name = (request.body?.name ?? '').trim() || 'Untitled Key'
        const rpmLimit = Math.max(1, Math.min(Number(request.body?.rpmLimit ?? 120), 100_000))
        const tpmLimit = Math.max(1000, Math.min(Number(request.body?.tpmLimit ?? 60_000), 100_000_000))

        const rawKey = `mgw_live_${randomBytes(18).toString('hex')}`
        const keyHash = sha256(rawKey)
        const keyPrefix = rawKey.slice(0, 12)

        const created = await prisma.apiKey.create({
          data: {
            tenantId,
            name,
            keyPrefix,
            keyHash,
            status: 'ACTIVE',
            rpmLimit,
            tpmLimit,
          },
          select: {
            id: true,
            name: true,
            keyPrefix: true,
            status: true,
            rpmLimit: true,
            tpmLimit: true,
            createdAt: true,
          },
        })

        return reply.code(201).send({
          ...created,
          createdAt: created.createdAt.toISOString(),
          rawKey,
        })
      },
    )

    // 吊销 API Key（先改 MySQL 再主动删 Redis 缓存，确保毫秒级生效）
    protectedApp.post<{ Params: { id: string } }>('/admin/api-keys/:id/revoke', async (request, reply) => {
      const { tenantId } = request.adminUser!
      const id = Number(request.params.id)
      if (!Number.isInteger(id) || id <= 0) {
        return reply.code(400).send({ error: { message: 'Invalid key id', code: 'bad_request' } })
      }

      const existing = await prisma.apiKey.findFirst({ where: { id, tenantId } })
      if (!existing) {
        return reply.code(404).send({ error: { message: 'API key not found', code: 'not_found' } })
      }

      await prisma.apiKey.update({ where: { id }, data: { status: 'REVOKED' } })
      await invalidateApiKeyCache(existing.keyHash).catch((err) => {
        request.log.error({ err, keyId: id }, 'Failed to invalidate revoked key cache')
      })

      return reply.send({ ok: true, id, status: 'REVOKED' })
    })

    // 模型目录
    protectedApp.get('/admin/models', async () => {
      const models = await prisma.modelConfig.findMany({ orderBy: { id: 'asc' } })
      return {
        items: models.map((m) => ({
          id: m.id,
          name: m.name,
          upstreams: m.upstreams,
          contextWindowTokens: m.contextWindowTokens,
          maxOutputTokens: m.maxOutputTokens,
          capabilities: m.capabilities,
          inputPriceMicrosPer1k: m.inputPriceMicrosPer1k.toString(),
          cachedInputPriceMicrosPer1k: m.cachedInputPriceMicrosPer1k.toString(),
          outputPriceMicrosPer1k: m.outputPriceMicrosPer1k.toString(),
          status: m.status,
          updatedAt: m.updatedAt.toISOString(),
        })),
      }
    })

    // 租户用量聚合概览（利用 (tenant_id, created_at, id) 复合索引查近 24h）
    protectedApp.get('/admin/overview', async (request) => {
      const { tenantId } = request.adminUser!
      const since = new Date(Date.now() - 24 * 3600 * 1000)

      const [agg24h, activeKeysCount, recentModels] = await Promise.all([
        prisma.$queryRawUnsafe<
          Array<{
            req_count: bigint
            total_tokens: bigint | null
            cached_tokens: bigint | null
            total_cost: bigint | null
            avg_ttft: number | null
            error_count: bigint
          }>
        >(
          `SELECT
             COUNT(*) AS req_count,
             COALESCE(SUM(total_tokens), 0) AS total_tokens,
             COALESCE(SUM(cached_prompt_tokens), 0) AS cached_tokens,
             COALESCE(SUM(cost_micros), 0) AS total_cost,
             COALESCE(AVG(ttft_ms), 0) AS avg_ttft,
             SUM(CASE WHEN http_status >= 400 THEN 1 ELSE 0 END) AS error_count
           FROM request_logs
           WHERE tenant_id = ? AND created_at >= ?`,
          tenantId,
          since,
        ),
        prisma.apiKey.count({ where: { tenantId, status: 'ACTIVE' } }),
        prisma.$queryRawUnsafe<Array<{ model: string; req_count: bigint; total_cost: bigint | null }>>(
          `SELECT model, COUNT(*) AS req_count, COALESCE(SUM(cost_micros), 0) AS total_cost
           FROM request_logs
           WHERE tenant_id = ? AND created_at >= ?
           GROUP BY model
           ORDER BY req_count DESC
           LIMIT 5`,
          tenantId,
          since,
        ),
      ])

      const row = agg24h[0]
      return {
        windowHours: 24,
        activeApiKeys: activeKeysCount,
        requests24h: Number(row?.req_count ?? 0n),
        tokens24h: Number(row?.total_tokens ?? 0n),
        cachedTokens24h: Number(row?.cached_tokens ?? 0n),
        costMicros24h: (row?.total_cost ?? 0n).toString(),
        avgTtftMs24h: Math.round(Number(row?.avg_ttft ?? 0)),
        errors24h: Number(row?.error_count ?? 0n),
        modelBreakdown: recentModels.map((m) => ({
          model: m.model,
          requests: Number(m.req_count),
          costMicros: (m.total_cost ?? 0n).toString(),
        })),
      }
    })

    // 游标分页请求日志（使用 Exp 4 验证的 OR 展开式触发 range + key_len=19 + ICP）
    protectedApp.get<{
      Querystring: { limit?: string; cursor?: string; model?: string; httpStatus?: string }
    }>('/admin/logs', async (request, reply) => {
      const { tenantId } = request.adminUser!
      const limit = Math.max(1, Math.min(Number(request.query.limit ?? 20), 100))
      const cursor = request.query.cursor ? decodeCursor(request.query.cursor) : null
      if (request.query.cursor && !cursor) {
        return reply.code(400).send({ error: { message: 'Invalid cursor', code: 'bad_request' } })
      }

      const whereClauses: string[] = ['tenant_id = ?']
      const params: unknown[] = [tenantId]

      if (cursor) {
        const cursorDate = new Date(cursor.createdAt)
        const cursorId = BigInt(cursor.id)
        whereClauses.push('(created_at < ? OR (created_at = ? AND id < ?))')
        params.push(cursorDate, cursorDate, cursorId)
      }
      if (request.query.model) {
        whereClauses.push('model = ?')
        params.push(request.query.model)
      }
      if (request.query.httpStatus && /^\d+$/.test(request.query.httpStatus)) {
        whereClauses.push('http_status = ?')
        params.push(Number(request.query.httpStatus))
      }

      const sql = `
        SELECT id, request_id, api_key_id, model, upstream, http_status, ttft_ms, latency_ms,
               total_tokens, cached_prompt_tokens, reasoning_tokens, cost_micros, created_at
        FROM request_logs
        WHERE ${whereClauses.join(' AND ')}
        ORDER BY created_at DESC, id DESC
        LIMIT ${limit + 1}
      `

      const t0 = performance.now()
      const rows = await prisma.$queryRawUnsafe<
        Array<{
          id: bigint
          request_id: string
          api_key_id: number
          model: string
          upstream: string
          http_status: number
          ttft_ms: number
          latency_ms: number
          total_tokens: number
          cached_prompt_tokens: number
          reasoning_tokens: number
          cost_micros: bigint
          created_at: Date
        }>
      >(sql, ...params)
      const queryMs = Number((performance.now() - t0).toFixed(2))

      const hasMore = rows.length > limit
      const pageRows = hasMore ? rows.slice(0, limit) : rows
      const last = pageRows.at(-1)
      const nextCursor =
        hasMore && last ? encodeCursor({ createdAt: last.created_at.toISOString(), id: last.id.toString() }) : null

      return reply.send({
        items: pageRows.map((r) => ({
          id: r.id.toString(),
          requestId: r.request_id,
          apiKeyId: r.api_key_id,
          model: r.model,
          upstream: r.upstream,
          httpStatus: r.http_status,
          ttftMs: r.ttft_ms,
          latencyMs: r.latency_ms,
          totalTokens: r.total_tokens,
          cachedPromptTokens: r.cached_prompt_tokens,
          reasoningTokens: r.reasoning_tokens,
          costMicros: r.cost_micros.toString(),
          createdAt: r.created_at.toISOString(),
        })),
        nextCursor,
        hasMore,
        queryMs,
      })
    })

    // 账本流水明细
    protectedApp.get<{ Querystring: { limit?: string; beforeId?: string } }>('/admin/ledgers', async (request) => {
      const { tenantId } = request.adminUser!
      const limit = Math.max(1, Math.min(Number(request.query.limit ?? 20), 100))
      const beforeId = request.query.beforeId && /^\d+$/.test(request.query.beforeId) ? BigInt(request.query.beforeId) : undefined

      const rows = await prisma.ledgerEntry.findMany({
        where: {
          tenantId,
          ...(beforeId ? { id: { lt: beforeId } } : {}),
        },
        orderBy: { id: 'desc' },
        take: limit + 1,
      })

      const hasMore = rows.length > limit
      const pageRows = hasMore ? rows.slice(0, limit) : rows
      const last = pageRows.at(-1)

      return {
        items: pageRows.map((r) => ({
          id: r.id.toString(),
          requestId: r.requestId,
          apiKeyId: r.apiKeyId,
          model: r.model,
          status: r.status,
          reservedMicros: r.reservedMicros.toString(),
          actualMicros: r.actualMicros.toString(),
          promptTokens: r.promptTokens,
          cachedPromptTokens: r.cachedPromptTokens,
          completionTokens: r.completionTokens,
          reasoningTokens: r.reasoningTokens,
          createdAt: r.createdAt.toISOString(),
          settledAt: r.settledAt?.toISOString() ?? null,
        })),
        nextBeforeId: hasMore && last ? last.id.toString() : null,
        hasMore,
      }
    })
  })
}
