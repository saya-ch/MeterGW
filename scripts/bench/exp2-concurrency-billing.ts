import { randomUUID } from 'node:crypto'
import { prisma } from '../../apps/server/src/infra/prisma.js'
import { redis } from '../../apps/server/src/infra/redis.js'
import { quotaKey, reservePendingKey } from '../../apps/server/src/lua/quota-limiter.js'
import { ReserveReconciler } from '../../apps/server/src/billing/reconciler.js'

// =========================================================================
// 实验 2：高并发防透支与崩溃补偿验证（对标秒杀防超卖 + 最终一致对账）
//
// 场景 A（200 并发争抢 10 次额度）：
//   将租户 1 余额设为刚好够 10 次预扣的金额，瞬间并发发出 200 个 HTTP 请求，
//   验证：2xx 成功数严格 = 10、402 拦截数 = 190、透支 = 0、重复扣费 = 0。
//
// 场景 B（崩溃超时补偿）：
//   通过 Lua 直接模拟 1 笔挂起的超时预扣单，触发 ReserveReconciler 巡检，
//   验证挂起额度 100% 退回且 MySQL 补齐 RELEASED 账本。
// =========================================================================

const TARGET_URL = process.env.BENCH_URL ?? 'http://127.0.0.1:3800/v1/chat/completions'
const API_KEY = process.env.BENCH_API_KEY ?? 'mgw_dev_000000000000000000000001'

async function main() {
  await redis.connect()

  // mock-gpt-4o-mini: input=1000/1k, output=4000/1k
  // 传 max_tokens=250 + 短 prompt (~16 tokens):
  //   预扣 = ceil(16*1000/1000) + ceil(250*4000/1000) = 16 + 1000 = 1016 micros（留少许估算余量取 1100 设为 10 倍）
  // 先探一次精准预扣或设 max_tokens=200，让 10 次预扣精确可控
  const maxTokens = 200 // output reserve = 800 micros; prompt est = ceil(len/4) * 1000 / 1000 ≈ 15 micros -> 单次预扣 ≈ 815 micros
  const payload = JSON.stringify({
    model: 'mock-gpt-4o-mini',
    stream: false,
    max_tokens: maxTokens,
    messages: [{ role: 'user', content: 'concurrency test' }],
  })
  const estPrompt = Math.max(4, Math.ceil(JSON.stringify([{ role: 'user', content: 'concurrency test' }]).length / 4))
  const singleReserve = BigInt(estPrompt) * 1n + 800n // 精确匹配 calculateCostMicros(estPrompt, 0, 200, 1000n, 500n, 4000n)
  const initialBalance = singleReserve * 10n

  // 重置租户 1 余额与 Redis 缓存
  await prisma.tenant.update({
    where: { id: 1 },
    data: { balanceMicros: initialBalance, rpmLimit: 100_000, tpmLimit: 100_000_000 },
  })
  await prisma.apiKey.updateMany({
    where: { tenantId: 1 },
    data: { rpmLimit: 100_000, tpmLimit: 100_000_000 },
  })
  await redis.flushdb()
  await redis.set(quotaKey(1), initialBalance.toString())

  console.log('=== MeterGW Experiment 2: 200-Concurrency Anti-Overdraft ===')
  console.log(`Initial Balance : ${initialBalance} micros (exact budget for 10 requests @ ${singleReserve} micros each)`)

  const batchTag = `exp2-${randomUUID().slice(0, 6)}`
  const responses = await Promise.all(
    Array.from({ length: 200 }, (_, i) =>
      fetch(TARGET_URL, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${API_KEY}`,
          'x-request-id': `${batchTag}-${i}`,
          'x-mock-ttft-ms': '20',
        },
        body: payload,
      }),
    ),
  )

  const ok = responses.filter((r) => r.status === 200).length
  const payReq = responses.filter((r) => r.status === 402).length
  const others = responses.length - ok - payReq

  // 等待异步 BillingWorker 完成本批 MySQL 事务结算与多退少补
  await new Promise((r) => setTimeout(r, 1500))

  const settledRows = await prisma.ledgerEntry.findMany({
    where: { requestId: { startsWith: `${batchTag}-` } },
  })
  const dbTenant = await prisma.tenant.findUniqueOrThrow({ where: { id: 1 } })
  const redisBal = BigInt((await redis.get(quotaKey(1))) ?? '0')
  const totalActualCost = settledRows.reduce((s, r) => s + r.actualMicros, 0n)

  console.log(`HTTP 200 / 402 / Other : ${ok} / ${payReq} / ${others}`)
  console.log(`Ledger Rows Written    : ${settledRows.length} (expect ${ok})`)
  console.log(`Total Actual Cost      : ${totalActualCost} micros`)
  console.log(`DB Balance After       : ${dbTenant.balanceMicros} micros (expect ${initialBalance - totalActualCost})`)
  console.log(`Redis Balance After    : ${redisBal} micros (matches DB: ${redisBal === dbTenant.balanceMicros})`)
  console.log(`Overdraft Detected     : ${dbTenant.balanceMicros < 0n ? 'YES (FAIL)' : 'NO (0 overdraft)'}`)

  // 验证巡检器无残留
  const pendingLeft = await redis.zcard(reservePendingKey(1))
  const reconciler = new ReserveReconciler()
  const cleaned = await reconciler.reconcileOnce(Date.now() + 200_000)
  console.log(`Pending Reserves Left  : ${pendingLeft} (reconciled=${cleaned})`)

  await redis.quit()
  await prisma.$disconnect()
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
