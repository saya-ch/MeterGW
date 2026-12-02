import { createHmac, randomBytes, randomUUID, scryptSync, timingSafeEqual } from 'node:crypto'
import type { FastifyReply, FastifyRequest } from 'fastify'
import { config } from '../config/env.js'
import { ensureRedisConnected, redis } from '../infra/redis.js'

// =========================================================================
// Phase 4：Control Plane 认证模块
//
// 安全设计：
//   1. 密码校验：scrypt + timingSafeEqual（防时序侧信道攻击）
//   2. JWT HS256 双 Token：
//      - Access Token：短效（默认 15 分钟），无状态验签
//      - Refresh Token：长效（默认 7 天），由 Redis 托管（jwt:rt:{jti}）
//   3. Refresh Token 一次性轮换（Rotation）+ 重放检测（Replay Detection）：
//      - 每次刷新用 Redis GETDEL 原子消费旧 jti，并签发全新 jti
//      - 若收到签名合法但 Redis 中已不存在的 jti，判定为令牌重放/被盗，
//        立即吊销整个 token family 并返回 401 refresh_token_reused
// =========================================================================

export interface AdminUserPayload {
  userId: number
  tenantId: number
  email: string
}

interface JwtClaims extends AdminUserPayload {
  type: 'access' | 'refresh'
  jti: string
  familyId?: string
  iat: number
  exp: number
}

declare module 'fastify' {
  interface FastifyRequest {
    adminUser?: AdminUserPayload
  }
}

export function hashPassword(rawPassword: string): string {
  const salt = randomBytes(16).toString('hex')
  const derived = scryptSync(rawPassword, salt, 32).toString('hex')
  return `${salt}:${derived}`
}

export function verifyPassword(rawPassword: string, storedHash: string): boolean {
  const parts = storedHash.split(':')
  if (parts.length !== 2) return false
  const [salt, expectedHex] = parts
  if (!salt || !expectedHex) return false
  const derived = scryptSync(rawPassword, salt, 32)
  const expected = Buffer.from(expectedHex, 'hex')
  if (derived.length !== expected.length) return false
  return timingSafeEqual(derived, expected)
}

function base64UrlEncode(input: string | Buffer): string {
  return Buffer.from(input).toString('base64url')
}

function base64UrlDecode(input: string): string {
  return Buffer.from(input, 'base64url').toString('utf8')
}

function signJwt(claims: Omit<JwtClaims, 'iat' | 'exp'>, ttlSec: number): string {
  const now = Math.floor(Date.now() / 1000)
  const header = base64UrlEncode(JSON.stringify({ alg: 'HS256', typ: 'JWT' }))
  const payload = base64UrlEncode(JSON.stringify({ ...claims, iat: now, exp: now + ttlSec }))
  const signature = createHmac('sha256', config.jwtSecret).update(`${header}.${payload}`).digest('base64url')
  return `${header}.${payload}.${signature}`
}

export function verifyJwt(token: string): JwtClaims | null {
  const parts = token.split('.')
  if (parts.length !== 3) return null
  const [header, payload, sig] = parts
  if (!header || !payload || !sig) return null

  const expectedSig = createHmac('sha256', config.jwtSecret).update(`${header}.${payload}`).digest('base64url')
  const sigBuf = Buffer.from(sig)
  const expBuf = Buffer.from(expectedSig)
  if (sigBuf.length !== expBuf.length || !timingSafeEqual(sigBuf, expBuf)) {
    return null
  }

  try {
    const claims = JSON.parse(base64UrlDecode(payload)) as JwtClaims
    const now = Math.floor(Date.now() / 1000)
    if (typeof claims.exp !== 'number' || claims.exp <= now) return null
    return claims
  } catch {
    return null
  }
}

function rtKey(jti: string): string {
  return `jwt:rt:${jti}`
}

function rtFamilyKey(familyId: string): string {
  return `jwt:rt_family:${familyId}`
}

export async function issueTokenPair(
  user: AdminUserPayload,
  existingFamilyId?: string,
): Promise<{ accessToken: string; refreshToken: string; expiresInSec: number }> {
  await ensureRedisConnected()
  const familyId = existingFamilyId ?? randomUUID()
  const accessJti = randomUUID()
  const refreshJti = randomUUID()

  const accessToken = signJwt({ ...user, type: 'access', jti: accessJti }, config.jwtAccessTtlSec)
  const refreshToken = signJwt({ ...user, type: 'refresh', jti: refreshJti, familyId }, config.jwtRefreshTtlSec)

  const record = JSON.stringify({ ...user, familyId })
  const pipeline = redis.pipeline()
  pipeline.set(rtKey(refreshJti), record, 'EX', config.jwtRefreshTtlSec)
  pipeline.sadd(rtFamilyKey(familyId), refreshJti)
  pipeline.expire(rtFamilyKey(familyId), config.jwtRefreshTtlSec)
  await pipeline.exec()

  return { accessToken, refreshToken, expiresInSec: config.jwtAccessTtlSec }
}

export type RotateResult =
  | { ok: true; accessToken: string; refreshToken: string; expiresInSec: number; user: AdminUserPayload }
  | { ok: false; reason: 'invalid_token' | 'reused_token' }

/**
 * 一次性 Refresh Token 轮换 + 重放检测：
 * 用 Redis GETDEL 原子消费旧 jti；若签名合法但 jti 不存在，吊销整个 family 防止盗号静默续期。
 */
export async function rotateRefreshToken(refreshToken: string): Promise<RotateResult> {
  const claims = verifyJwt(refreshToken)
  if (!claims || claims.type !== 'refresh' || !claims.jti) {
    return { ok: false, reason: 'invalid_token' }
  }

  await ensureRedisConnected()
  const raw = await redis.call('GETDEL', rtKey(claims.jti)) as string | null
  if (!raw) {
    // 签名合法但 Redis 已无记录 -> 重放攻击或并发无锁重复刷新，立即吊销整个 family
    if (claims.familyId) {
      await revokeTokenFamily(claims.familyId)
    }
    return { ok: false, reason: 'reused_token' }
  }

  const stored = JSON.parse(raw) as AdminUserPayload & { familyId: string }
  await redis.srem(rtFamilyKey(stored.familyId), claims.jti).catch(() => {})

  const pair = await issueTokenPair(
    { userId: stored.userId, tenantId: stored.tenantId, email: stored.email },
    stored.familyId,
  )
  return {
    ok: true,
    ...pair,
    user: { userId: stored.userId, tenantId: stored.tenantId, email: stored.email },
  }
}

export async function revokeRefreshToken(refreshToken: string): Promise<void> {
  const claims = verifyJwt(refreshToken)
  if (!claims || claims.type !== 'refresh' || !claims.jti) return
  await ensureRedisConnected()
  await redis.del(rtKey(claims.jti))
  if (claims.familyId) {
    await redis.srem(rtFamilyKey(claims.familyId), claims.jti).catch(() => {})
  }
}

export async function revokeTokenFamily(familyId: string): Promise<void> {
  await ensureRedisConnected()
  const fKey = rtFamilyKey(familyId)
  const jtis = await redis.smembers(fKey)
  if (jtis.length > 0) {
    await redis.del(...jtis.map((j) => rtKey(j)), fKey)
  } else {
    await redis.del(fKey)
  }
}

export async function requireAdminAuth(request: FastifyRequest, reply: FastifyReply): Promise<void> {
  const authHeader = request.headers.authorization
  if (!authHeader || !authHeader.startsWith('Bearer ')) {
    return reply.code(401).send({
      error: { message: 'Missing or invalid Authorization header', code: 'unauthorized' },
    })
  }
  const token = authHeader.slice(7).trim()
  const claims = verifyJwt(token)
  if (!claims || claims.type !== 'access') {
    return reply.code(401).send({
      error: { message: 'Access token expired or invalid', code: 'token_expired' },
    })
  }
  request.adminUser = {
    userId: claims.userId,
    tenantId: claims.tenantId,
    email: claims.email,
  }
}
