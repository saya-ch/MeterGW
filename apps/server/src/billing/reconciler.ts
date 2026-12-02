import { randomUUID } from 'node:crypto'
import { prisma } from '../infra/prisma.js'
import { redis } from '../infra/redis.js'
import {
  ACTIVE_TENANTS_KEY,
  RELEASE_LOCK_LUA,
  reserveKey,
  reservePendingKey,
  settleOrReleaseReserve,
} from '../lua/quota-limiter.js'

// =========================================================================
// Phase 2 Step 3：超时预扣单补偿巡检器（F1 崩溃恢复闭环）
//
// 场景：Gateway 执行 Lua 原子预扣成功后，在发往上游或推送 stream:billing 前崩溃（kill -9），
// 导致预扣金额一直挂在 Redis reserve:pending:{t:id} 中无法释放。
//
// 处理流程（每 30s 触发一次）：
//   1. 抢占分布式锁 lock:reconcile（防多实例重复巡检），结束用 Lua 校验 ownerToken 释放
//   2. 通过 SMEMBERS reserve:active_tenants 精准遍历活跃租户（避免全库 SCAN）
//   3. 拉取 ZRANGEBYSCORE reserve:pending:{t:id} -inf nowMs 的超时预扣单：
//      - 若 MySQL ledger_entries 已有记录 -> 直接清理 Redis 残留
//      - 若 MySQL 无记录 -> 幂等写入 RELEASED 账本 + Lua 全额退回 Redis 余额
//   4. 租户 pending 归零后 SREM 清理活跃集合
// =========================================================================

const RECONCILE_LOCK_KEY = 'lock:reconcile'

export class ReserveReconciler {
  private timer: NodeJS.Timeout | null = null

  start(intervalMs = 30_000): void {
    if (this.timer) return
    this.timer = setInterval(() => {
      void this.reconcileOnce().catch((err) => {
        console.error('[ReserveReconciler] error:', err)
      })
    }, intervalMs)
    this.timer.unref()
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer)
      this.timer = null
    }
  }

  /**
   * 执行单次巡检（返回本次释放的超时预扣单数量，方便实验 2 直接调用验证）
   */
  async reconcileOnce(nowMs = Date.now()): Promise<number> {
    if (redis.status === 'wait') await redis.connect()

    const ownerToken = randomUUID()
    const acquired = await redis.set(RECONCILE_LOCK_KEY, ownerToken, 'PX', 25_000, 'NX')
    if (!acquired) return 0

    let releasedCount = 0
    try {
      const tenantIds = await redis.smembers(ACTIVE_TENANTS_KEY)
      for (const rawTid of tenantIds) {
        const tenantId = Number(rawTid)
        if (!Number.isInteger(tenantId) || tenantId <= 0) continue

        const pKey = reservePendingKey(tenantId)
        const expiredReqIds = await redis.zrangebyscore(pKey, '-inf', String(nowMs), 'LIMIT', '0', '50')

        for (const reqId of expiredReqIds) {
          const rKey = reserveKey(tenantId, reqId)
          const hash = await redis.hgetall(rKey)

          // 若 reserve Hash 已过期消失，仅清理 ZSet 索引
          if (!hash || !hash.reservedMicros) {
            await redis.zrem(pKey, reqId)
            continue
          }

          const existing = await prisma.ledgerEntry.findUnique({
            where: { requestId: reqId },
            select: { id: true },
          })

          if (!existing) {
            let apiKeyId = 0
            let model = 'unknown'
            try {
              const snap = JSON.parse(hash.snapshot || '{}') as { apiKeyId?: number; model?: string }
              apiKeyId = snap.apiKeyId ?? 0
              model = snap.model ?? 'unknown'
            } catch {
              // ignore malformed snapshot
            }

            // 若快照带合法 apiKeyId，则补写 RELEASED 账本用于审计对账
            if (apiKeyId > 0) {
              await prisma.ledgerEntry
                .create({
                  data: {
                    requestId: reqId,
                    tenantId,
                    apiKeyId,
                    model,
                    status: 'RELEASED',
                    reservedMicros: BigInt(hash.reservedMicros),
                    actualMicros: 0n,
                    settledAt: new Date(),
                  },
                })
                .catch(() => {
                  // UNIQUE(request_id) 并发冲突时安全忽略
                })
            }
          }

          // 全额退回预扣余额（actualMicros = 0n）并原子删单
          const settled = await settleOrReleaseReserve({
            tenantId,
            requestId: reqId,
            actualMicros: 0n,
          })
          if (settled.applied) releasedCount++
        }

        // 若该租户已无挂起预扣单，移出活跃租户集合
        const remaining = await redis.zcard(pKey)
        if (remaining === 0) {
          await redis.srem(ACTIVE_TENANTS_KEY, rawTid)
        }
      }
      return releasedCount
    } finally {
      await redis.eval(RELEASE_LOCK_LUA, 1, RECONCILE_LOCK_KEY, ownerToken).catch(() => {})
    }
  }
}
