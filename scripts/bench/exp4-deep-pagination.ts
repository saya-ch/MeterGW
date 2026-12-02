import { performance } from 'node:perf_hooks'
import { PrismaClient } from '@prisma/client'

// =========================================================================
// 实验 4：50 万行 request_logs 深分页调优对照
//
// 对比：
//   1. 传统 OFFSET 深分页：WHERE tenant_id = 1 ORDER BY created_at DESC, id DESC LIMIT 20 OFFSET 400000
//      -> MySQL 需扫描并丢弃前 400,000 行，且回表成本随页码线性劣化
//   2. (created_at, id) 复合索引游标分页（Keyset / Seek Method）：
//      WHERE tenant_id = 1 AND (created_at, id) < (?, ?) ORDER BY created_at DESC, id DESC LIMIT 20
//      -> 直接在复合索引 (tenant_id, created_at DESC, id DESC) 上做范围定位，恒定 O(log N + K)
// =========================================================================

const prisma = new PrismaClient()
const TARGET_ROWS = Number(process.env.EXP4_ROWS ?? 500_000)
const OFFSET_DEPTH = Number(process.env.EXP4_OFFSET ?? 400_000)
const PAGE_SIZE = 20
const BATCH_SIZE = 5_000
const RUNS = 5

interface LogRow {
  id: bigint
  request_id: string
  model: string
  upstream: string
  http_status: number
  ttft_ms: number
  latency_ms: number
  total_tokens: number
  cost_micros: bigint
  created_at: Date
}

interface ExplainRow {
  id: number
  select_type: string
  table: string
  type: string | null
  possible_keys: string | null
  key: string | null
  key_len: string | null
  rows: bigint | number | null
  Extra: string | null
}

function formatDateSql(d: Date): string {
  return d.toISOString().slice(0, 23).replace('T', ' ')
}

async function seedIfNeeded(): Promise<void> {
  const countRes = await prisma.$queryRawUnsafe<Array<{ cnt: bigint }>>(
    `SELECT COUNT(*) AS cnt FROM request_logs WHERE tenant_id = 1`,
  )
  const existing = Number(countRes[0]?.cnt ?? 0n)
  if (existing >= TARGET_ROWS) {
    console.log(`Existing rows for tenant 1: ${existing.toLocaleString()} (>= ${TARGET_ROWS.toLocaleString()}), skipping seed.`)
    return
  }

  const toInsert = TARGET_ROWS - existing
  console.log(`Seeding ${toInsert.toLocaleString()} rows into request_logs (batch=${BATCH_SIZE})...`)
  const t0 = performance.now()

  // 获取租户 1 的任意一个 api_key_id
  const key = await prisma.apiKey.findFirst({ where: { tenantId: 1 }, select: { id: true } })
  if (!key) throw new Error('No API key found for tenant 1. Run `pnpm db:seed` first.')
  const apiKeyId = key.id

  const baseTimeMs = Date.now() - 30 * 24 * 3600 * 1000 // 30 天前起
  const stepMs = Math.max(1, Math.floor((30 * 24 * 3600 * 1000) / TARGET_ROWS))
  const models = ['mock-gpt-4o-mini', 'mock-deepseek-r1', 'auto/deepseek-v4.1-flash']
  const upstreams = ['http://127.0.0.1:4801', 'http://127.0.0.1:4802']

  let inserted = 0
  while (inserted < toInsert) {
    const chunk = Math.min(BATCH_SIZE, toInsert - inserted)
    const values: string[] = new Array(chunk)
    for (let i = 0; i < chunk; i++) {
      const idx = existing + inserted + i
      const ts = formatDateSql(new Date(baseTimeMs + idx * stepMs))
      const model = models[idx % models.length]
      const upstream = upstreams[idx % upstreams.length]
      const status = idx % 200 === 0 ? 499 : 200
      const ttft = 15 + (idx % 60)
      const lat = ttft + 20 + (idx % 200)
      const tokens = 80 + (idx % 400)
      const cost = tokens * 2
      values[i] = `('bench_exp4_${idx}',1,${apiKeyId},'${model}','${upstream}',${status},${ttft},${lat},${tokens},0,0,${cost},'${ts}')`
    }
    await prisma.$executeRawUnsafe(
      `INSERT INTO request_logs (request_id, tenant_id, api_key_id, model, upstream, http_status, ttft_ms, latency_ms, total_tokens, cached_prompt_tokens, reasoning_tokens, cost_micros, created_at) VALUES ${values.join(',')}`,
    )
    inserted += chunk
    if (inserted % 100_000 === 0 || inserted === toInsert) {
      console.log(`  Inserted ${inserted.toLocaleString()} / ${toInsert.toLocaleString()} (${((performance.now() - t0) / 1000).toFixed(1)}s)`)
    }
  }

  await prisma.$executeRawUnsafe(`ANALYZE TABLE request_logs`)
  console.log(`Seed + ANALYZE completed in ${((performance.now() - t0) / 1000).toFixed(2)}s`)
}

async function benchQuery<T>(fn: () => Promise<T>, runs: number): Promise<{ avgMs: number; minMs: number; maxMs: number; lastResult: T }> {
  const times: number[] = []
  let lastResult!: T
  for (let i = 0; i < runs; i++) {
    const t0 = performance.now()
    lastResult = await fn()
    times.push(performance.now() - t0)
  }
  const avgMs = times.reduce((a, b) => a + b, 0) / times.length
  return {
    avgMs,
    minMs: Math.min(...times),
    maxMs: Math.max(...times),
    lastResult,
  }
}

async function main() {
  console.log(`\n=== MeterGW Exp 4: 500K-Row Deep Pagination (OFFSET vs Keyset Cursor) ===`)
  await seedIfNeeded()

  const totalRes = await prisma.$queryRawUnsafe<Array<{ cnt: bigint }>>(
    `SELECT COUNT(*) AS cnt FROM request_logs WHERE tenant_id = 1`,
  )
  console.log(`Total rows for tenant 1 : ${Number(totalRes[0]?.cnt ?? 0n).toLocaleString()}`)
  console.log(`Depth / Page Size       : OFFSET ${OFFSET_DEPTH.toLocaleString()} / LIMIT ${PAGE_SIZE} (${RUNS} runs each)`)

  // 先查第 OFFSET_DEPTH 行的 (created_at, id) 作为游标起点，确保两种分页返回完全一致的 20 行
  const anchorRows = await prisma.$queryRawUnsafe<Array<{ id: bigint; created_at: Date }>>(
    `SELECT id, created_at FROM request_logs WHERE tenant_id = 1 ORDER BY created_at DESC, id DESC LIMIT 1 OFFSET ${OFFSET_DEPTH - 1}`,
  )
  const anchor = anchorRows[0]
  if (!anchor) throw new Error('Anchor row not found')

  const offsetSql = `
    SELECT id, request_id, model, upstream, http_status, ttft_ms, latency_ms, total_tokens, cost_micros, created_at
    FROM request_logs
    WHERE tenant_id = 1
    ORDER BY created_at DESC, id DESC
    LIMIT ${PAGE_SIZE} OFFSET ${OFFSET_DEPTH}
  `
  const cursorSql = `
    SELECT id, request_id, model, upstream, http_status, ttft_ms, latency_ms, total_tokens, cost_micros, created_at
    FROM request_logs
    WHERE tenant_id = 1
      AND (created_at < ? OR (created_at = ? AND id < ?))
    ORDER BY created_at DESC, id DESC
    LIMIT ${PAGE_SIZE}
  `

  // EXPLAIN 分析（MySQL 8.4 中对 DESC 复合索引，展开为 OR 形式才能触发 range + key_len=19 + ICP，而元组比较会退化为 ref key_len=4）
  const explainOffset = await prisma.$queryRawUnsafe<Array<Record<string, unknown>>>(`EXPLAIN ${offsetSql}`)
  const explainCursor = await prisma.$queryRawUnsafe<Array<Record<string, unknown>>>(
    `EXPLAIN ${cursorSql}`,
    anchor.created_at,
    anchor.created_at,
    anchor.id,
  )

  // 预热 1 次 + 正式测 5 次
  await prisma.$queryRawUnsafe<LogRow[]>(offsetSql)
  await prisma.$queryRawUnsafe<LogRow[]>(cursorSql, anchor.created_at, anchor.created_at, anchor.id)

  const offsetStats = await benchQuery(() => prisma.$queryRawUnsafe<LogRow[]>(offsetSql), RUNS)
  const cursorStats = await benchQuery(
    () => prisma.$queryRawUnsafe<LogRow[]>(cursorSql, anchor.created_at, anchor.created_at, anchor.id),
    RUNS,
  )

  // 验证两边返回的 20 条记录 ID 完全一致
  const offsetIds = offsetStats.lastResult.map((r) => r.id.toString()).join(',')
  const cursorIds = cursorStats.lastResult.map((r) => r.id.toString()).join(',')
  const exactMatch = offsetIds === cursorIds && offsetStats.lastResult.length === PAGE_SIZE

  const fmtExplain = (row: Record<string, unknown> | undefined) => {
    if (!row) return 'n/a'
    const vals = Object.values(row)
    // MySQL EXPLAIN 列顺序: id, select_type, table, partitions, type, possible_keys, key, key_len, ref, rows, filtered, Extra
    return `type=${vals[4]} | key=${vals[6]} | key_len=${vals[7]} | est_rows=${vals[9]} | Extra=${vals[11]}`
  }
  const speedup = offsetStats.avgMs / Math.max(cursorStats.avgMs, 0.01)

  console.log(`\n--- Benchmark Results ---`)
  console.log(
    `[1] OFFSET ${OFFSET_DEPTH.toLocaleString()} LIMIT ${PAGE_SIZE} : avg=${offsetStats.avgMs.toFixed(2)} ms (min=${offsetStats.minMs.toFixed(2)}, max=${offsetStats.maxMs.toFixed(2)})`,
  )
  console.log(`    EXPLAIN: ${fmtExplain(explainOffset[0])}`)
  console.log(
    `[2] Cursor (created_at, id)  : avg=${cursorStats.avgMs.toFixed(2)} ms (min=${cursorStats.minMs.toFixed(2)}, max=${cursorStats.maxMs.toFixed(2)})`,
  )
  console.log(`    EXPLAIN: ${fmtExplain(explainCursor[0])}`)
  console.log(`\nSpeedup Ratio                : ${speedup.toFixed(1)}x faster (${((1 - cursorStats.avgMs / offsetStats.avgMs) * 100).toFixed(2)}% latency reduction)`)
  console.log(`Exact 20-Row ID Match        : ${exactMatch}`)

  if (process.env.CLEANUP === '1') {
    console.log(`CLEANUP=1 set, deleting synthetic bench_exp4_* rows...`)
    await prisma.$executeRawUnsafe(`DELETE FROM request_logs WHERE request_id LIKE 'bench_exp4_%'`)
  }

  if (!exactMatch) process.exitCode = 1
}

main()
  .catch((err) => {
    console.error(err)
    process.exit(1)
  })
  .finally(async () => {
    await prisma.$disconnect()
  })
