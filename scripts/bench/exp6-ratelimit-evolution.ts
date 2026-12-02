import { performance } from 'node:perf_hooks'
import { redis } from '../../apps/server/src/infra/redis.js'
import { admitAndReserve, quotaKey, tenantTag } from '../../apps/server/src/lua/quota-limiter.js'

// =========================================================================
// 实验 6：限流算法演进对照（ZSet 滑动日志 vs O(1) 加权滑动窗口计数器）
//
// Part 1（Redis 实测资源与延迟）：
//   模拟单大租户高频请求（默认 1,500 次请求写入同一 60s 窗口）：
//   - 通过 MEMORY USAGE 对比单 Key 空间占用（O(N) vs O(1)）
//   - 对比 Lua 原子准入 P50 / P99 延迟（ZSet TPM 遍历退化 vs O(1) 计数）
//
// Part 2（同时间轴精度权衡对照 Trade-off）：
//   使用与 Lua 脚本完全一致的窗口公式，在 3 类流量下对比 ZSet 精确滑动日志、
//   O(1) 加权滑动窗口与传统固定窗口的放行精度与边界误差：
//   - 场景 A：常规泊松/均匀超限流量（5 分钟，限额 100 RPM，输入 130 RPM）
//   - 场景 B：极端边界突发攻击（第 59.5s 打满 100 次，次窗前半段再突发）
//   - 场景 C：早突发后静默（第 0.5s 打满 100 次，第 61s 恢复请求）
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

  const rlKeys = await redis.keys(`rl:*${tag}*`)
  let totalMemBytes = 0
  for (const k of rlKeys) {
    const bytes = (await redis.call('MEMORY', 'USAGE', k)) as number | null
    totalMemBytes += bytes ?? 0
  }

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

// =========================================================================
// Part 2：精度权衡同时间轴仿真器（严格对齐 Lua ADMIT_ZSET / ADMIT_WEIGHTED 公式）
// =========================================================================

function replayAccuracy(timestampsMs: number[], limit: number, windowMs = 60_000) {
  const zsetAdmitted: number[] = []
  const weightedAdmitted: number[] = []
  const fixedAdmitted: number[] = []

  // 1. ZSet 精确滑动日志
  const zLog: number[] = []
  // 2. O(1) 加权滑动窗口计数器（bucket -> count）
  const wBuckets = new Map<number, number>()
  // 3. 传统固定窗口计数器
  const fBuckets = new Map<number, number>()

  let agreeCount = 0
  let falseAllow = 0 // ZSet 拒绝但 Weighted 放行
  let falseReject = 0 // ZSet 放行但 Weighted 拒绝

  for (const ts of timestampsMs) {
    // ZSet
    while (zLog.length > 0 && zLog[0]! <= ts - windowMs) zLog.shift()
    const zOk = zLog.length + 1 <= limit
    if (zOk) {
      zLog.push(ts)
      zsetAdmitted.push(ts)
    }

    // Weighted (与 ADMIT_WEIGHTED_LUA 完全一致)
    const bucket = Math.floor(ts / windowMs)
    const elapsedRatio = (ts % windowMs) / windowMs
    const curr = wBuckets.get(bucket) ?? 0
    const prev = wBuckets.get(bucket - 1) ?? 0
    const est = prev * (1 - elapsedRatio) + curr
    const wOk = est + 1 <= limit
    if (wOk) {
      wBuckets.set(bucket, curr + 1)
      weightedAdmitted.push(ts)
    }

    // Fixed Window
    const fCurr = fBuckets.get(bucket) ?? 0
    if (fCurr + 1 <= limit) {
      fBuckets.set(bucket, fCurr + 1)
      fixedAdmitted.push(ts)
    }

    if (zOk === wOk) agreeCount++
    else if (wOk && !zOk) falseAllow++
    else falseReject++
  }

  const maxRolling60s = (admitted: number[]): number => {
    let best = 0
    let left = 0
    for (let right = 0; right < admitted.length; right++) {
      while (admitted[right]! - admitted[left]! >= windowMs) left++
      const span = right - left + 1
      if (span > best) best = span
    }
    return best
  }

  const diffPct = ((weightedAdmitted.length - zsetAdmitted.length) / Math.max(1, zsetAdmitted.length)) * 100
  const agreePct = (agreeCount / Math.max(1, timestampsMs.length)) * 100

  return {
    totalReqs: timestampsMs.length,
    zsetCount: zsetAdmitted.length,
    weightedCount: weightedAdmitted.length,
    fixedCount: fixedAdmitted.length,
    diffPct,
    agreePct,
    falseAllow,
    falseReject,
    zsetMax60s: maxRolling60s(zsetAdmitted),
    weightedMax60s: maxRolling60s(weightedAdmitted),
    fixedMax60s: maxRolling60s(fixedAdmitted),
  }
}

function runAccuracyTradeoffSuite() {
  const LIMIT = 100

  // 确定性伪随机（LCG），确保每次运行结果 100% 可复现
  let seed = 20261203
  const nextRand = () => {
    seed = (seed * 1664525 + 1013904223) >>> 0
    return seed / 0x100000000
  }

  // 场景 A：5 分钟常规泊松流量（130 RPM > 100 RPM 限额）
  const poissonTs: number[] = []
  let t = 0
  const meanIntervalMs = 60_000 / 130
  while (t < 300_000) {
    t += -Math.log(Math.max(1e-6, nextRand())) * meanIntervalMs
    if (t < 300_000) poissonTs.push(Math.floor(t))
  }
  const resPoisson = replayAccuracy(poissonTs, LIMIT)

  // 场景 B：极端边界突发（t=59.5s 瞬间打满 100 次，t=60.5s~89.5s 再涌入 100 次）
  const burstEdgeTs: number[] = []
  for (let i = 0; i < 100; i++) burstEdgeTs.push(59_500 + i * 2)
  for (let i = 0; i < 100; i++) burstEdgeTs.push(60_500 + i * 300)
  const resEdgeBurst = replayAccuracy(burstEdgeTs, LIMIT)

  // 场景 C：早突发后静默（t=0.5s 打满 100 次，t=61s~119s 均匀来 100 次合法请求）
  const earlyBurstTs: number[] = []
  for (let i = 0; i < 100; i++) earlyBurstTs.push(500 + i * 2)
  for (let i = 0; i < 100; i++) earlyBurstTs.push(61_000 + i * 580)
  const resEarlyBurst = replayAccuracy(earlyBurstTs, LIMIT)

  console.log('\n--- Part 2: Accuracy Trade-off Comparison (Limit = 100 RPM) ---')
  console.table([
    {
      scenario: 'A. Normal Poisson (130 RPM × 5m)',
      totalReqs: resPoisson.totalReqs,
      zsetAdmit: resPoisson.zsetCount,
      weightedAdmit: resPoisson.weightedCount,
      admitDrift: `${resPoisson.diffPct >= 0 ? '+' : ''}${resPoisson.diffPct.toFixed(2)}%`,
      decisionAgree: `${resPoisson.agreePct.toFixed(2)}%`,
      max60s_ZSet_W_Fix: `${resPoisson.zsetMax60s} / ${resPoisson.weightedMax60s} / ${resPoisson.fixedMax60s}`,
    },
    {
      scenario: 'B. Boundary Burst (59.5s attack)',
      totalReqs: resEdgeBurst.totalReqs,
      zsetAdmit: resEdgeBurst.zsetCount,
      weightedAdmit: resEdgeBurst.weightedCount,
      admitDrift: `${resEdgeBurst.diffPct >= 0 ? '+' : ''}${resEdgeBurst.diffPct.toFixed(2)}%`,
      decisionAgree: `${resEdgeBurst.agreePct.toFixed(2)}%`,
      max60s_ZSet_W_Fix: `${resEdgeBurst.zsetMax60s} / ${resEdgeBurst.weightedMax60s} / ${resEdgeBurst.fixedMax60s}`,
    },
    {
      scenario: 'C. Early Burst -> Idle (61s resume)',
      totalReqs: resEarlyBurst.totalReqs,
      zsetAdmit: resEarlyBurst.zsetCount,
      weightedAdmit: resEarlyBurst.weightedCount,
      admitDrift: `${resEarlyBurst.diffPct >= 0 ? '+' : ''}${resEarlyBurst.diffPct.toFixed(2)}%`,
      decisionAgree: `${resEarlyBurst.agreePct.toFixed(2)}%`,
      max60s_ZSet_W_Fix: `${resEarlyBurst.zsetMax60s} / ${resEarlyBurst.weightedMax60s} / ${resEarlyBurst.fixedMax60s}`,
    },
  ])
}

async function main() {
  await redis.connect()
  console.log(`=== MeterGW Experiment 6: Rate Limit Evolution (${TOTAL_REQUESTS} reqs in 1 window) ===`)

  const zset = await benchAlgo('zset', 901)
  const weighted = await benchAlgo('weighted', 902)

  const memReduction = ((1 - weighted.totalMemBytes / zset.totalMemBytes) * 100).toFixed(2)
  const p99Speedup = (zset.p99Ms / Math.max(weighted.p99Ms, 0.001)).toFixed(1)

  console.log('\n--- Part 1: Redis Memory & Lua Latency ---')
  console.log(
    `[ZSet Log (Baseline)]  keys=${zset.keyCount} | memory=${(zset.totalMemBytes / 1024).toFixed(1)} KB | avg=${zset.avgMs.toFixed(2)}ms | p50=${zset.p50Ms.toFixed(2)}ms | p99=${zset.p99Ms.toFixed(2)}ms`,
  )
  console.log(
    `[Weighted (Evolved)]   keys=${weighted.keyCount} | memory=${(weighted.totalMemBytes / 1024).toFixed(2)} KB (${weighted.totalMemBytes} B) | avg=${weighted.avgMs.toFixed(2)}ms | p50=${weighted.p50Ms.toFixed(2)}ms | p99=${weighted.p99Ms.toFixed(2)}ms`,
  )
  console.log(`=> Memory Reduction : ${memReduction}%`)
  console.log(`=> P99 Latency Gain : ${p99Speedup}x faster`)

  runAccuracyTradeoffSuite()

  await redis.quit()
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
