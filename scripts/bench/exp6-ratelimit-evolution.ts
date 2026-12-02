import { performance } from 'node:perf_hooks'
import { redis } from '../../apps/server/src/infra/redis.js'
import { admitAndReserve, quotaKey, tenantTag } from '../../apps/server/src/lua/quota-limiter.js'

// =========================================================================
// 实验 6：限流算法演进对照（ZSet 滑动日志 vs O(1) 加权滑动窗口计数器）
//
// 模拟单大租户高频请求（默认 1,500 次请求写入同一 60s 窗口）：
//   1. 对比两种算法在 Redis 中的 MEMORY USAGE（单 Key 空间 O(N) vs O(1)）
//   2. 对比每次限流准入 Lua 执行耗时（P50 / P99 / Avg），体现 ZSet TPM O(N) 遍历退化
// =========================================================================

const TOTAL_REQUESTS = Number(process.env.EXP6_REQUESTS ?? 1500)

function percentile(sorted: number[], p: number): number {
  const idx = Math.min(sorted.length - 1, Math.floor((sorted.length * p) / 100))
  return sorted[idx] ?? 0
}

async function benchAlgo(algo: 'zset' | 'weighted', tenantId: number) {
  const tag = tenantTag(tenantId)
  const old = await redis.keys(`*${tag}*`)
  if (old.length > 0) await redis.del(...old)
  await redis.set(quotaKey(tenantId), '999999999999')

  const latenciesMs: number[] = []
  const tStart = performance.now()

  for (let i = 0; i < TOTAL_REQUESTS; i++) {
    const t0 = performance.now()
    await admitAndReserve({
      requestId: `${algo}-${i}`,
      tenantId,
      apiKeyId: 1,
      estimatedTokens: 100 + (i % 50),
      keyRpmLimit: 100_000,
      keyTpmLimit: 100_000_000,
      tenantRpmLimit: 100_000,
      tenantTpmLimit: 100_000_000,
      reservedMicros: 1n,
      snapshotJson: '{}',
      algo,
    })
    latenciesMs.push(performance.now() - t0)
  }

  const totalMs = performance.now() - tStart
  latenciesMs.sort((a, b) => a - b)

  // 统计限流相关 Key 的总内存占用（MEMORY USAGE）
  const rlKeys = await redis.keys(`rl:*${tag}*`)
  let totalMemBytes = 0
  for (const k of rlKeys) {
    const bytes = (await redis.call('MEMORY', 'USAGE', k)) as number | null
    totalMemBytes += bytes ?? 0
  }

  // 清理测试数据
  const cleanup = await redis.keys(`*${tag}*`)
  if (cleanup.length > 0) await redis.del(...cleanup)
  await redis.srem('reserve:active_tenants', String(tenantId))

  return {
    algo,
    keyCount: rlKeys.length,
    totalMemBytes,
    totalMs,
    avgMs: totalMs / TOTAL_REQUESTS,
    p50Ms: percentile(latenciesMs, 50),
    p99Ms: percentile(latenciesMs, 99),
  }
}

async function main() {
  await redis.connect()
  console.log(`=== MeterGW Experiment 6: Rate Limit Evolution (${TOTAL_REQUESTS} reqs in 1 window) ===`)

  const zset = await benchAlgo('zset', 901)
  const weighted = await benchAlgo('weighted', 902)

  const memReduction = ((1 - weighted.totalMemBytes / zset.totalMemBytes) * 100).toFixed(2)
  const p99Speedup = (zset.p99Ms / Math.max(weighted.p99Ms, 0.001)).toFixed(1)

  console.log('\n--- Comparison Result ---')
  console.log(
    `[ZSet Log (Baseline)]  keys=${zset.keyCount} | memory=${(zset.totalMemBytes / 1024).toFixed(1)} KB | avg=${zset.avgMs.toFixed(2)}ms | p50=${zset.p50Ms.toFixed(2)}ms | p99=${zset.p99Ms.toFixed(2)}ms`,
  )
  console.log(
    `[Weighted (Evolved)]   keys=${weighted.keyCount} | memory=${(weighted.totalMemBytes / 1024).toFixed(2)} KB (${weighted.totalMemBytes} B) | avg=${weighted.avgMs.toFixed(2)}ms | p50=${weighted.p50Ms.toFixed(2)}ms | p99=${weighted.p99Ms.toFixed(2)}ms`,
  )
  console.log(`\n=> Memory Reduction : ${memReduction}%`)
  console.log(`=> P99 Latency Gain : ${p99Speedup}x faster`)

  await redis.quit()
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
