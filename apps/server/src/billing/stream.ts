import { randomUUID } from 'node:crypto'
import { billingDlqTotal } from '../infra/metrics.js'
import { prisma } from '../infra/prisma.js'
import { createRedisClient, redis, type RedisClient } from '../infra/redis.js'
import { settleOrReleaseReserve } from '../lua/quota-limiter.js'

// =========================================================================
// Phase 2 Step 3：Redis Stream 异步批量结算 Worker
//
// 核心架构要点：
//   1. 专用连接：XREADGROUP BLOCK 是阻塞命令，必须用 redis.duplicate() 独立连接，
//      绝不能占用数据面主 Redis 连接！
//   2. 批量聚合落库：单次 XREADGROUP 拉取最多 100 条事件，按 tenantId 汇总总扣款，
//      在一个 MySQL 事务内把 100 次热点行锁竞争合并为 1 次行锁更新。
//   3. 两道幂等闸门（防重扣、防重复退差）：
//      ① MySQL 事务内凭 ledger_entries.request_id UNIQUE 判重，仅首次落库才扣 DB 余额；
//      ② 事务提交后调用 Redis SETTLE_RESERVE_LUA（先校验 EXISTS reserve 才退/扣差额并删单）；
//      ③ 最后批量 XACK。
//   4. 崩溃接管与死信流（DLQ）：XAUTOCLAIM 接管超过 30s 未 ACK 的孤儿消息；
//      投递 >= 5 次仍失败则转入 stream:billing:dlq 并 XACK，防止毒丸消息阻塞消费组。
// =========================================================================

export const BILLING_STREAM_KEY = 'stream:billing'
export const BILLING_DLQ_KEY = 'stream:billing:dlq'
export const BILLING_GROUP = 'cg-billing'
const MAX_STREAM_LEN = 100_000
const MAX_DELIVERY_ATTEMPTS = 5
export const BILLING_STREAM_SHARDS = Math.max(1, Math.floor(Number(process.env.BILLING_STREAM_SHARDS ?? 1)) || 1)

export function billingStreamKeyForShard(shardIdx: number): string {
  return BILLING_STREAM_SHARDS === 1 ? BILLING_STREAM_KEY : `stream:billing:{s:${shardIdx}}`
}

export function billingStreamKey(tenantId: number): string {
  return billingStreamKeyForShard(Math.abs(tenantId) % BILLING_STREAM_SHARDS)
}

export function allBillingStreamKeys(): string[] {
  return Array.from({ length: BILLING_STREAM_SHARDS }, (_, i) => billingStreamKeyForShard(i))
}

export interface BillingEvent {
  requestId: string
  tenantId: number
  apiKeyId: number
  model: string
  upstream: string
  httpStatus: number
  status: 'SETTLED' | 'RELEASED'
  ttftMs: number
  latencyMs: number
  reservedMicros: string // bigint 字符串序列化
  actualMicros: string // bigint 字符串序列化（RELEASED 时为 "0"）
  promptTokens: number
  cachedPromptTokens: number
  completionTokens: number
  reasoningTokens: number
}

export async function publishBillingEvent(event: BillingEvent): Promise<string> {
  if (redis.status === 'wait') {
    await redis.connect()
  }
  const msgId = await redis.xadd(
    billingStreamKey(event.tenantId),
    'MAXLEN',
    '~',
    String(MAX_STREAM_LEN),
    '*',
    'payload',
    JSON.stringify(event),
  )
  return msgId ?? ''
}

export async function ensureBillingConsumerGroup(streamKey?: string): Promise<void> {
  if (redis.status === 'wait') {
    await redis.connect()
  }
  const keys = streamKey ? [streamKey] : allBillingStreamKeys()
  for (const key of keys) {
    try {
      await redis.xgroup('CREATE', key, BILLING_GROUP, '0', 'MKSTREAM')
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err)
      if (!msg.includes('BUSYGROUP')) throw err
    }
  }
}

interface StreamEntry {
  msgId: string
  event: BillingEvent
}

export class BillingWorker {
  private readonly consumerName: string
  private readonly streamKeys: string[]
  private readonly blockClients: RedisClient[]
  private running = false
  private loopPromises: Array<Promise<void>> = []
  private reclaimTimer: NodeJS.Timeout | null = null
  public dlqCount = 0

  constructor(consumerName = `worker-${process.pid}-${randomUUID().slice(0, 6)}`) {
    this.consumerName = consumerName
    this.streamKeys = allBillingStreamKeys()
    // 关键：每个分片流使用独立阻塞连接，避免阻塞数据面主连接且彻底隔离不同租户的行锁
    this.blockClients = this.streamKeys.map(() => createRedisClient(true))
  }

  async start(): Promise<void> {
    if (this.running) return
    await ensureBillingConsumerGroup()
    await Promise.all(
      this.blockClients.map((client) => (client.status === 'wait' ? client.connect() : Promise.resolve())),
    )
    this.running = true
    this.loopPromises = this.streamKeys.map((streamKey, idx) => this.consumeLoop(streamKey, this.blockClients[idx]!))
    this.reclaimTimer = setInterval(() => {
      void this.reclaimPending().catch(() => {})
    }, 15_000)
    this.reclaimTimer.unref()
  }

  /**
   * 优雅停机：停止拉取新消息，等待当前正在执行的批次事务提交并 XACK 后安全退出
   */
  async stop(): Promise<void> {
    this.running = false
    if (this.reclaimTimer) {
      clearInterval(this.reclaimTimer)
      this.reclaimTimer = null
    }
    if (this.loopPromises.length > 0) {
      await Promise.allSettled(this.loopPromises)
      this.loopPromises = []
    }
    await Promise.allSettled(
      this.blockClients.map((client) =>
        client.status === 'ready' || client.status === 'connecting' ? client.quit().catch(() => {}) : Promise.resolve(),
      ),
    )
  }

  private async consumeLoop(streamKey: string, blockRedis: RedisClient): Promise<void> {
    while (this.running) {
      try {
        const res = (await blockRedis.xreadgroup(
          'GROUP',
          BILLING_GROUP,
          this.consumerName,
          'COUNT',
          '100',
          'BLOCK',
          '1000',
          'STREAMS',
          streamKey,
          '>',
        )) as Array<[string, Array<[string, string[]]>]> | null

        if (!res || res.length === 0) continue

        const rawEntries = res[0]?.[1] ?? []
        if (rawEntries.length === 0) continue

        await this.processRawEntries(rawEntries, streamKey)
      } catch (err) {
        if (!this.running) break
        const msg = err instanceof Error ? err.message : String(err)
        // 生产自愈：若 Redis 重启/清空导致消费组丢失 (NOGROUP)，自动重建后继续消费
        if (msg.includes('NOGROUP')) {
          await ensureBillingConsumerGroup(streamKey).catch(() => {})
          continue
        }
        console.error('[BillingWorker] consumeLoop error:', err)
        await new Promise((r) => setTimeout(r, 500))
      }
    }
  }

  /**
   * 接管崩溃 Worker 遗留超过 30s 未 ACK 的 Pending 消息（XAUTOCLAIM）
   */
  async reclaimPending(minIdleMs = 30_000): Promise<number> {
    if (redis.status === 'wait') await redis.connect()
    let totalClaimed = 0

    for (const streamKey of this.streamKeys) {
      // 先检查 PEL 中超过最大重试次数的毒丸消息，送入死信流
      const pendingList = (await redis.xpending(
        streamKey,
        BILLING_GROUP,
        '-',
        '+',
        '50',
      )) as Array<[string, string, number, number]>

      for (const [msgId, , , deliveries] of pendingList) {
        if (deliveries >= MAX_DELIVERY_ATTEMPTS) {
          const rows = (await redis.xrange(streamKey, msgId, msgId)) as Array<[string, string[]]>
          const payload = rows[0]?.[1]?.[1] ?? '{}'
          await redis.xadd(BILLING_DLQ_KEY, '*', 'originMsgId', msgId, 'payload', payload)
          await redis.xack(streamKey, BILLING_GROUP, msgId)
          this.dlqCount++
          billingDlqTotal.inc()
        }
      }

      const claimed = (await redis.xautoclaim(
        streamKey,
        BILLING_GROUP,
        this.consumerName,
        String(minIdleMs),
        '0-0',
        'COUNT',
        '50',
      )) as [string, Array<[string, string[]]>]

      const entries = claimed[1] ?? []
      if (entries.length > 0) {
        await this.processRawEntries(entries, streamKey)
        totalClaimed += entries.length
      }
    }
    return totalClaimed
  }

  /**
   * 批量事务结算核心（可直接供单元测试/实验调用）
   */
  async processRawEntries(rawEntries: Array<[string, string[]]>, streamKey = BILLING_STREAM_KEY): Promise<number> {
    const valid: StreamEntry[] = []
    const badMsgIds: string[] = []

    for (const [msgId, fields] of rawEntries) {
      const payloadIdx = fields.indexOf('payload')
      const rawJson = payloadIdx >= 0 ? fields[payloadIdx + 1] : undefined
      if (!rawJson) {
        badMsgIds.push(msgId)
        continue
      }
      try {
        valid.push({ msgId, event: JSON.parse(rawJson) as BillingEvent })
      } catch {
        badMsgIds.push(msgId)
      }
    }

    if (badMsgIds.length > 0) {
      await redis.xack(streamKey, BILLING_GROUP, ...badMsgIds)
    }
    if (valid.length === 0) return 0

    // 同一批内按 requestId 去重（保留首条）
    const dedupedByReqId = new Map<string, BillingEvent>()
    for (const item of valid) {
      if (!dedupedByReqId.has(item.event.requestId)) {
        dedupedByReqId.set(item.event.requestId, item.event)
      }
    }
    const candidates = Array.from(dedupedByReqId.values())
    const allReqIds = candidates.map((e) => e.requestId)

    // 第一道幂等闸门：在同一个 MySQL 事务内判重 + 批量写账本 + 按租户聚合扣余额 + 批量写日志
    const newlySettled: BillingEvent[] = await prisma.$transaction(async (tx) => {
      const existingRows = await tx.ledgerEntry.findMany({
        where: { requestId: { in: allReqIds } },
        select: { requestId: true },
      })
      const existingSet = new Set(existingRows.map((r) => r.requestId))
      const fresh = candidates.filter((e) => !existingSet.has(e.requestId))

      if (fresh.length === 0) return []

      // 1. 批量写不可变账本（skipDuplicates 兜底并发竞态）
      await tx.ledgerEntry.createMany({
        data: fresh.map((e) => ({
          requestId: e.requestId,
          tenantId: e.tenantId,
          apiKeyId: e.apiKeyId,
          model: e.model,
          status: e.status,
          reservedMicros: BigInt(e.reservedMicros),
          actualMicros: BigInt(e.actualMicros),
          promptTokens: e.promptTokens,
          cachedPromptTokens: e.cachedPromptTokens,
          completionTokens: e.completionTokens,
          reasoningTokens: e.reasoningTokens,
          settledAt: new Date(),
        })),
        skipDuplicates: true,
      })

      // 2. 按 tenantId 聚合实际扣款（把 100 次热点行锁合并为 1 次 UPDATE！）
      const tenantCostDelta = new Map<number, bigint>()
      for (const e of fresh) {
        if (e.status === 'SETTLED') {
          const cost = BigInt(e.actualMicros)
          if (cost > 0n) {
            tenantCostDelta.set(e.tenantId, (tenantCostDelta.get(e.tenantId) ?? 0n) + cost)
          }
        }
      }
      for (const [tenantId, totalCost] of tenantCostDelta.entries()) {
        await tx.tenant.update({
          where: { id: tenantId },
          data: {
            balanceMicros: { decrement: totalCost },
            version: { increment: 1 },
          },
        })
      }

      // 3. 批量写入 request_logs
      await tx.requestLog.createMany({
        data: fresh.map((e) => ({
          requestId: e.requestId,
          tenantId: e.tenantId,
          apiKeyId: e.apiKeyId,
          model: e.model,
          upstream: e.upstream,
          httpStatus: e.httpStatus,
          ttftMs: e.ttftMs,
          latencyMs: e.latencyMs,
          totalTokens: e.promptTokens + e.completionTokens,
          cachedPromptTokens: e.cachedPromptTokens,
          reasoningTokens: e.reasoningTokens,
          costMicros: BigInt(e.actualMicros),
        })),
      })

      return fresh
    })

    // 第二道幂等闸门：MySQL 事务提交成功后，并发执行 Redis Lua 结算（消除批内 100 次串行 RTT）
    await Promise.all(
      newlySettled.map((e) =>
        settleOrReleaseReserve({
          tenantId: e.tenantId,
          requestId: e.requestId,
          actualMicros: e.status === 'RELEASED' ? 0n : BigInt(e.actualMicros),
        }),
      ),
    )

    // 事务与 Redis 结算均完成后，批量 XACK 确认消费
    await redis.xack(streamKey, BILLING_GROUP, ...valid.map((v) => v.msgId))
    return newlySettled.length
  }
}
