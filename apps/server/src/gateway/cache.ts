import { createHash } from 'node:crypto'
import { prisma } from '../infra/prisma.js'
import { redis } from '../infra/redis.js'

// =========================================================================
// Phase 2 Step 1：API Key & Model 路由 Redis 缓存层
//
// 严格遵守 AGENT.md 第 3.3 节红线：
//   1. 禁止进程内 L1 数据缓存（保证多实例吊销 Key / 改价零延迟漂移）
//   2. 防穿透：Key 入口先校验 mgw_ 格式；DB 不存在写入哨兵值 "NULL" (TTL 30s)
//   3. 防击穿：进程内 Singleflight 合并同 Key 并发回源请求（仅 1 次 DB 查询）
//   4. 防雪崩：正常 TTL = 300s + [0, 60]s 随机抖动
//   5. Fail-Closed：Redis 异常抛出 CacheUnavailableError -> 网关返回 503
// =========================================================================

const NULL_SENTINEL = 'NULL'
const NULL_TTL_SEC = 30
const BASE_TTL_SEC = 300
const JITTER_TTL_SEC = 60

export class CacheUnavailableError extends Error {
  constructor(cause: unknown) {
    super('Redis cache unavailable (fail-closed)')
    this.name = 'CacheUnavailableError'
    this.cause = cause
  }
}

export interface CachedApiKey {
  id: number
  tenantId: number
  keyHash: string
  status: 'ACTIVE' | 'REVOKED'
  keyRpmLimit: number
  keyTpmLimit: number
  tenantRpmLimit: number
  tenantTpmLimit: number
}

export interface ModelCapabilities {
  streaming?: boolean
  tools?: boolean
  vision?: boolean
  prompt_cache?: boolean
  reasoning?: {
    supported?: boolean
    efforts?: string[]
  }
}

export interface CachedModelConfig {
  id: number
  name: string
  upstreams: string[]
  contextWindowTokens: number
  maxOutputTokens: number
  capabilities: ModelCapabilities
  inputPriceMicrosPer1k: bigint
  cachedInputPriceMicrosPer1k: bigint
  outputPriceMicrosPer1k: bigint
  status: 'ACTIVE' | 'DISABLED'
}

// 进程内 Singleflight 表：仅保存“正在进行中的回源 Promise”，绝不缓存结果数据（非 L1 缓存）
const inFlight = new Map<string, Promise<unknown>>()

function withSingleflight<T>(key: string, loader: () => Promise<T>): Promise<T> {
  const existing = inFlight.get(key)
  if (existing) {
    return existing as Promise<T>
  }
  const promise = loader().finally(() => {
    inFlight.delete(key)
  })
  inFlight.set(key, promise)
  return promise
}

function ttlWithJitter(): number {
  return BASE_TTL_SEC + Math.floor(Math.random() * (JITTER_TTL_SEC + 1))
}

export function sha256Hex(input: string): string {
  return createHash('sha256').update(input).digest('hex')
}

export function authCacheKey(keyHash: string): string {
  return `auth:key:${keyHash}`
}

export function modelCacheKey(modelName: string): string {
  return `route:model:${modelName}`
}

async function ensureRedisConnected(): Promise<void> {
  if (redis.status === 'ready') return
  try {
    if (redis.status === 'wait') {
      await redis.connect()
    }
  } catch (err) {
    throw new CacheUnavailableError(err)
  }
}

/**
 * 查询 API Key 鉴权信息（缓存优先 + Singleflight 回源 + 空值防穿透）
 */
export async function getApiKeyCached(rawKey: string): Promise<CachedApiKey | null> {
  // 1. 格式前置校验：非法格式直接返回 null，不碰 Redis 和 MySQL
  if (!rawKey.startsWith('mgw_') || rawKey.length < 16 || rawKey.length > 128) {
    return null
  }

  const keyHash = sha256Hex(rawKey)
  const rKey = authCacheKey(keyHash)

  await ensureRedisConnected()

  // 2. 先查 Redis（Fail-Closed：Redis 报错直接抛 CacheUnavailableError）
  let cached: string | null
  try {
    cached = await redis.get(rKey)
  } catch (err) {
    throw new CacheUnavailableError(err)
  }

  if (cached === NULL_SENTINEL) return null
  if (cached !== null) {
    return JSON.parse(cached) as CachedApiKey
  }

  // 3. 未命中：Singleflight 合并并发回源 MySQL，防缓存击穿
  return withSingleflight(`sf:${rKey}`, async () => {
    const row = await prisma.apiKey.findUnique({
      where: { keyHash },
      include: { tenant: true },
    })

    if (!row) {
      await redis.set(rKey, NULL_SENTINEL, 'EX', NULL_TTL_SEC).catch(() => {})
      return null
    }

    const value: CachedApiKey = {
      id: row.id,
      tenantId: row.tenantId,
      keyHash: row.keyHash,
      status: row.status,
      keyRpmLimit: row.rpmLimit,
      keyTpmLimit: row.tpmLimit,
      tenantRpmLimit: row.tenant.rpmLimit,
      tenantTpmLimit: row.tenant.tpmLimit,
    }

    await redis.set(rKey, JSON.stringify(value), 'EX', ttlWithJitter()).catch(() => {})
    return value
  })
}

/**
 * 查询模型定价、能力与多上游路由（BigInt 单价存 Redis 时转 string，读出还原 bigint）
 */
export async function getModelConfigCached(modelName: string): Promise<CachedModelConfig | null> {
  if (!modelName || modelName.length > 100) return null
  const rKey = modelCacheKey(modelName)

  await ensureRedisConnected()

  let cached: string | null
  try {
    cached = await redis.get(rKey)
  } catch (err) {
    throw new CacheUnavailableError(err)
  }

  if (cached === NULL_SENTINEL) return null
  if (cached !== null) {
    return deserializeModelConfig(cached)
  }

  return withSingleflight(`sf:${rKey}`, async () => {
    const row = await prisma.modelConfig.findUnique({ where: { name: modelName } })
    if (!row) {
      await redis.set(rKey, NULL_SENTINEL, 'EX', NULL_TTL_SEC).catch(() => {})
      return null
    }

    const value: CachedModelConfig = {
      id: row.id,
      name: row.name,
      upstreams: Array.isArray(row.upstreams) ? (row.upstreams as string[]) : [],
      contextWindowTokens: row.contextWindowTokens,
      maxOutputTokens: row.maxOutputTokens,
      capabilities: (row.capabilities ?? {}) as ModelCapabilities,
      inputPriceMicrosPer1k: row.inputPriceMicrosPer1k,
      cachedInputPriceMicrosPer1k: row.cachedInputPriceMicrosPer1k,
      outputPriceMicrosPer1k: row.outputPriceMicrosPer1k,
      status: row.status,
    }

    await redis.set(rKey, serializeModelConfig(value), 'EX', ttlWithJitter()).catch(() => {})
    return value
  })
}

/**
 * 主动失效缓存（吊销 Key / 管理员改价时在 MySQL 更新提交后调用，失败重试 2 次）
 */
export async function invalidateCacheKey(rKey: string): Promise<void> {
  await ensureRedisConnected()
  let lastErr: unknown
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      await redis.del(rKey)
      return
    } catch (err) {
      lastErr = err
    }
  }
  throw new CacheUnavailableError(lastErr)
}

export async function invalidateApiKeyCache(keyHash: string): Promise<void> {
  return invalidateCacheKey(authCacheKey(keyHash))
}

export async function invalidateModelCache(modelName: string): Promise<void> {
  return invalidateCacheKey(modelCacheKey(modelName))
}

function serializeModelConfig(cfg: CachedModelConfig): string {
  return JSON.stringify({
    ...cfg,
    inputPriceMicrosPer1k: cfg.inputPriceMicrosPer1k.toString(),
    cachedInputPriceMicrosPer1k: cfg.cachedInputPriceMicrosPer1k.toString(),
    outputPriceMicrosPer1k: cfg.outputPriceMicrosPer1k.toString(),
  })
}

function deserializeModelConfig(raw: string): CachedModelConfig {
  const obj = JSON.parse(raw) as Omit<
    CachedModelConfig,
    'inputPriceMicrosPer1k' | 'cachedInputPriceMicrosPer1k' | 'outputPriceMicrosPer1k'
  > & {
    inputPriceMicrosPer1k: string
    cachedInputPriceMicrosPer1k: string
    outputPriceMicrosPer1k: string
  }
  return {
    ...obj,
    inputPriceMicrosPer1k: BigInt(obj.inputPriceMicrosPer1k),
    cachedInputPriceMicrosPer1k: BigInt(obj.cachedInputPriceMicrosPer1k),
    outputPriceMicrosPer1k: BigInt(obj.outputPriceMicrosPer1k),
  }
}
