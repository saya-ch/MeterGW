import { createHash, randomUUID } from 'node:crypto'
import { config, type RateLimitAlgo } from '../config/env.js'
import { prisma } from '../infra/prisma.js'
import { redis } from '../infra/redis.js'
import { ADMIT_WEIGHTED_LUA, ADMIT_ZSET_LUA, RELEASE_LOCK_LUA, SETTLE_RESERVE_LUA } from './scripts.js'

// =========================================================================
// Redis Lua 原子准入、余额回填与结算封装（Phase 2 Step 2）
//
// 核心要点：
//   1. 所有同租户 Key 统一带 Hash Tag `{t:<tenantId>}`，兼容 Redis Cluster
//   2. 当遇到 QUOTA_MISS 时，通过分布式锁（SET NX PX + Lua 校验 ownerToken 释放）
//      单飞回源 MySQL tenants.balance_micros 并扣除当前活跃预扣总额后回填 Redis
//   3. 预扣成功后独立异步执行 SADD reserve:active_tenants <tenantId>（不进租户 Lua）
// =========================================================================

const WINDOW_MS = 60_000
const RESERVE_TTL_MS = 120_000
const ACTIVE_TENANTS_KEY = 'reserve:active_tenants'

export function tenantTag(tenantId: number): string {
  return `{t:${tenantId}}`
}

export function quotaKey(tenantId: number): string {
  return `quota:${tenantTag(tenantId)}`
}

export function reserveKey(tenantId: number, reqId: string): string {
  return `reserve:${tenantTag(tenantId)}:${reqId}`
}

export function reservePendingKey(tenantId: number): string {
  return `reserve:pending:${tenantTag(tenantId)}`
}

export function quotaLockKey(tenantId: number): string {
  return `lock:quota:${tenantTag(tenantId)}`
}

export interface AdmitParams {
  requestId: string
  tenantId: number
  apiKeyId: number
  estimatedTokens: number
  keyRpmLimit: number
  keyTpmLimit: number
  tenantRpmLimit: number
  tenantTpmLimit: number
  reservedMicros: bigint
  snapshotJson: string
  algo?: RateLimitAlgo
}

export type AdmitResult =
  | { ok: true; remainingMicros: bigint }
  | { ok: false; code: 'RATE_LIMITED'; scope: string; retryAfterSec: number }
  | { ok: false; code: 'INSUFFICIENT_BALANCE'; balanceMicros: bigint }

/**
 * 分布式锁单飞回填租户余额缓存（F4：Redis 重启/Key 缺失恢复路径）
 */
export async function hydrateTenantQuota(tenantId: number): Promise<bigint> {
  const qKey = quotaKey(tenantId)
  const lockKey = quotaLockKey(tenantId)
  const ownerToken = randomUUID()

  // 尝试抢锁（3 秒过期防死锁）
  const acquired = await redis.set(lockKey, ownerToken, 'PX', 3000, 'NX')
  if (!acquired) {
    // 未抢到锁的并发请求短暂等待后重读
    await new Promise((r) => setTimeout(r, 30))
    const val = await redis.get(qKey)
    if (val !== null) return BigInt(val)
  }

  try {
    const existing = await redis.get(qKey)
    if (existing !== null) return BigInt(existing)

    const tenant = await prisma.tenant.findUnique({
      where: { id: tenantId },
      select: { balanceMicros: true },
    })
    const dbBalance = tenant?.balanceMicros ?? 0n

    // 扣除 Redis 中仍挂起的活跃预扣总额，防止重建余额虚高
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

    const effective = dbBalance - pendingTotal
    await redis.set(qKey, effective.toString())
    return effective
  } finally {
    if (acquired) {
      // 安全释放锁：Lua 校验 ownerToken 一致才 DEL
      await redis.eval(RELEASE_LOCK_LUA, 1, lockKey, ownerToken).catch(() => {})
    }
  }
}

const luaShaCache = new Map<string, string>()

/**
 * 优先走 EVALSHA（只传 40B SHA1，避免每次请求传输数 KB Lua 源码），
 * 若 Redis 重启/SCRIPT FLUSH 报 NOSCRIPT，则自动回退 EVAL 重新加载。
 */
async function evalScriptCached(script: string, numKeys: number, ...args: string[]): Promise<unknown> {
  let sha = luaShaCache.get(script)
  if (!sha) {
    sha = createHash('sha1').update(script).digest('hex')
    luaShaCache.set(script, sha)
  }
  try {
    return await redis.evalsha(sha, numKeys, ...args)
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err)
    if (msg.includes('NOSCRIPT')) {
      return await redis.eval(script, numKeys, ...args)
    }
    throw err
  }
}

async function runAdmitLua(params: AdmitParams): Promise<[string, string, string]> {
  const algo = params.algo ?? config.rateLimitAlgo
  const nowMs = Date.now()
  const expireAtMs = nowMs + RESERVE_TTL_MS
  const tag = tenantTag(params.tenantId)

  if (algo === 'zset') {
    const keys = [
      quotaKey(params.tenantId),
      reserveKey(params.tenantId, params.requestId),
      reservePendingKey(params.tenantId),
      `rl:z:rpm:key:${tag}:${params.apiKeyId}`,
      `rl:z:tpm:key:${tag}:${params.apiKeyId}`,
      `rl:z:rpm:tenant:${tag}`,
      `rl:z:tpm:tenant:${tag}`,
    ]
    return (await evalScriptCached(
      ADMIT_ZSET_LUA,
      keys.length,
      ...keys,
      String(nowMs),
      String(WINDOW_MS),
      String(params.estimatedTokens),
      String(params.keyRpmLimit),
      String(params.keyTpmLimit),
      String(params.tenantRpmLimit),
      String(params.tenantTpmLimit),
      params.reservedMicros.toString(),
      params.requestId,
      String(expireAtMs),
      params.snapshotJson,
      '65',
    )) as [string, string, string]
  }

  // 默认：O(1) 加权滑动窗口计数器
  const currWin = Math.floor(nowMs / WINDOW_MS)
  const prevWin = currWin - 1
  const elapsedMs = nowMs % WINDOW_MS

  const keys = [
    quotaKey(params.tenantId),
    reserveKey(params.tenantId, params.requestId),
    reservePendingKey(params.tenantId),
    `rl:rpm:key:${tag}:${params.apiKeyId}:${prevWin}`,
    `rl:rpm:key:${tag}:${params.apiKeyId}:${currWin}`,
    `rl:tpm:key:${tag}:${params.apiKeyId}:${prevWin}`,
    `rl:tpm:key:${tag}:${params.apiKeyId}:${currWin}`,
    `rl:rpm:tenant:${tag}:${prevWin}`,
    `rl:rpm:tenant:${tag}:${currWin}`,
    `rl:tpm:tenant:${tag}:${prevWin}`,
    `rl:tpm:tenant:${tag}:${currWin}`,
  ]

  return (await evalScriptCached(
    ADMIT_WEIGHTED_LUA,
    keys.length,
    ...keys,
    String(nowMs),
    String(WINDOW_MS),
    String(elapsedMs),
    String(params.estimatedTokens),
    String(params.keyRpmLimit),
    String(params.keyTpmLimit),
    String(params.tenantRpmLimit),
    String(params.tenantTpmLimit),
    params.reservedMicros.toString(),
    params.requestId,
    String(expireAtMs),
    params.snapshotJson,
    '130',
  )) as [string, string, string]
}

/**
 * 原子准入入口：两级限流 + 余额预扣（遇 QUOTA_MISS 自动单飞回填并重试 1 次）
 */
export async function admitAndReserve(params: AdmitParams): Promise<AdmitResult> {
  if (redis.status === 'wait') {
    await redis.connect()
  }

  let [status, detail, retryAfter] = await runAdmitLua(params)

  if (status === 'QUOTA_MISS') {
    await hydrateTenantQuota(params.tenantId)
    ;[status, detail, retryAfter] = await runAdmitLua(params)
  }

  if (status === 'OK') {
    // 独立命令登记活跃租户，供后台 30s 补偿巡检精准扫描（不进租户 Lua 防跨槽）
    void redis.sadd(ACTIVE_TENANTS_KEY, String(params.tenantId)).catch(() => {})
    return { ok: true, remainingMicros: BigInt(detail) }
  }

  if (status === 'RATE_LIMITED') {
    return { ok: false, code: 'RATE_LIMITED', scope: detail, retryAfterSec: Number(retryAfter) || 1 }
  }

  return { ok: false, code: 'INSUFFICIENT_BALANCE', balanceMicros: BigInt(detail || '0') }
}

/**
 * 结算或全额释放预扣单（Redis 二次幂等闸门）
 */
export async function settleOrReleaseReserve(params: {
  tenantId: number
  requestId: string
  actualMicros: bigint
}): Promise<{ applied: boolean; deltaMicros: bigint; newBalanceMicros: bigint }> {
  if (redis.status === 'wait') {
    await redis.connect()
  }
  const [applied, delta, newBalance] = (await redis.eval(
    SETTLE_RESERVE_LUA,
    3,
    quotaKey(params.tenantId),
    reserveKey(params.tenantId, params.requestId),
    reservePendingKey(params.tenantId),
    params.requestId,
    params.actualMicros.toString(),
  )) as [string, string, string]

  return {
    applied: applied === '1',
    deltaMicros: BigInt(delta),
    newBalanceMicros: BigInt(newBalance),
  }
}

export { ACTIVE_TENANTS_KEY, RELEASE_LOCK_LUA }
