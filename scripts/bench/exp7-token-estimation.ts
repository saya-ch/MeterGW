import { performance } from 'node:perf_hooks'
import {
  estimateTokensConservative,
  estimateTokensNaiveDiv4,
  estimateTokensWeightedCharset,
} from '../../apps/server/src/gateway/token-estimator.js'

// =========================================================================
// 实验 7：预扣 Token 估算精度、穿仓风险、资金冻结率与 CPU 耗时量化权衡
//
// 使用本机真实上游（http://127.0.0.1:3425，模型 auto/deepseek-v4.1-flash）返回的
// usage.prompt_tokens 作为 Ground Truth，横跨 5 类真实语料（纯中文、纯英文、
// 中英混排、代码+JSON 工具调用、长上下文多轮对话）共 20 组样本，量化对比：
//   1. Naive (len / 4)
//   2. Conservative (len * 1.0)
//   3. Weighted Charset (1.00x，纯校准精度)
//   4. Weighted Charset (1.15x，生产预扣安全冗余)
//   5. Weighted Charset (1.25x，更高安全冗余)
// =========================================================================

const UPSTREAM_URL = process.env.REAL_UPSTREAM_URL ?? 'http://127.0.0.1:3425/v1/chat/completions'
const MODEL = process.env.REAL_UPSTREAM_MODEL ?? 'auto/deepseek-v4.1-flash'
const API_KEY = process.env.REAL_UPSTREAM_KEY ?? 'local'

interface Sample {
  id: string
  category: 'zh_prose' | 'en_prose' | 'mixed_tech' | 'code_json' | 'long_context'
  body: Record<string, unknown>
}

function repeatToLen(unit: string, targetChars: number): string {
  let out = ''
  while (out.length < targetChars) out += unit
  return out.slice(0, targetChars)
}

function buildCorpus(): Sample[] {
  const zhUnit =
    '多租户大模型网关在高并发流式代理场景下，必须解决预扣额度防透支、慢客户端背压防内存溢出以及上游故障熔断切备三大核心问题。通过将限流与预扣合并进单次原子脚本，可以显著降低网络往返延迟并保证资金账本强一致。'
  const enUnit =
    'A multi-tenant LLM API gateway must guarantee atomic quota reservation under high concurrency, enforce end-to-end SSE backpressure against slow consumers, and route sessions with Rendezvous Hashing to maximize upstream prefix KV cache hit rates. '
  const mixedUnit =
    '在 MeterGW 中，我们采用 Fastify + undici Keep-Alive Pool 代理 /v1/chat/completions 与 /v1/responses，结合 Redis Lua 原子执行 O(1) 加权滑动窗口限流和 BIGINT 微元预扣，最后通过 Redis Stream 异步批量聚合落库到 MySQL 8.4。'
  const codeUnit = `export async function admitAndReserve(req: AdmitRequest): Promise<AdmitResult> {
  const res = await redis.eval(ADMIT_WEIGHTED_LUA, 6, key1, key2, key3, key4, key5, key6, req.tokens, req.reservedMicros);
  if (res[0] === 0) return { ok: false, code: res[1] === 'RATE_LIMITED' ? 'RATE_LIMITED' : 'INSUFFICIENT_BALANCE' };
  return { ok: true, remainingMicros: BigInt(res[1]) };
}\n`

  const sampleTools = [
    {
      type: 'function',
      function: {
        name: 'query_tenant_ledger',
        description: 'Query settled ledger entries for a tenant within a time window using cursor pagination.',
        parameters: {
          type: 'object',
          properties: {
            tenantId: { type: 'integer' },
            cursor: { type: 'string' },
            limit: { type: 'integer', default: 20 },
          },
          required: ['tenantId'],
        },
      },
    },
  ]

  return [
    // 1. 纯中文（短/中/长/超长）
    { id: 'zh-200', category: 'zh_prose', body: { messages: [{ role: 'user', content: repeatToLen(zhUnit, 200) }] } },
    { id: 'zh-800', category: 'zh_prose', body: { messages: [{ role: 'user', content: repeatToLen(zhUnit, 800) }] } },
    { id: 'zh-2500', category: 'zh_prose', body: { messages: [{ role: 'user', content: repeatToLen(zhUnit, 2500) }] } },
    { id: 'zh-6000', category: 'zh_prose', body: { messages: [{ role: 'user', content: repeatToLen(zhUnit, 6000) }] } },

    // 2. 纯英文
    { id: 'en-200', category: 'en_prose', body: { messages: [{ role: 'user', content: repeatToLen(enUnit, 200) }] } },
    { id: 'en-800', category: 'en_prose', body: { messages: [{ role: 'user', content: repeatToLen(enUnit, 800) }] } },
    { id: 'en-2500', category: 'en_prose', body: { messages: [{ role: 'user', content: repeatToLen(enUnit, 2500) }] } },
    { id: 'en-6000', category: 'en_prose', body: { messages: [{ role: 'user', content: repeatToLen(enUnit, 6000) }] } },

    // 3. 中英混排技术文本
    { id: 'mix-300', category: 'mixed_tech', body: { messages: [{ role: 'user', content: repeatToLen(mixedUnit, 300) }] } },
    { id: 'mix-1200', category: 'mixed_tech', body: { messages: [{ role: 'user', content: repeatToLen(mixedUnit, 1200) }] } },
    { id: 'mix-3500', category: 'mixed_tech', body: { messages: [{ role: 'user', content: repeatToLen(mixedUnit, 3500) }] } },
    { id: 'mix-7000', category: 'mixed_tech', body: { messages: [{ role: 'user', content: repeatToLen(mixedUnit, 7000) }] } },

    // 4. 代码 + JSON + Tools Schema
    {
      id: 'code-400',
      category: 'code_json',
      body: { messages: [{ role: 'user', content: repeatToLen(codeUnit, 400) }], tools: sampleTools },
    },
    {
      id: 'code-1500',
      category: 'code_json',
      body: { messages: [{ role: 'user', content: repeatToLen(codeUnit, 1500) }], tools: sampleTools },
    },
    {
      id: 'code-4000',
      category: 'code_json',
      body: { messages: [{ role: 'user', content: repeatToLen(codeUnit, 4000) }], tools: sampleTools },
    },
    {
      id: 'code-8000',
      category: 'code_json',
      body: { messages: [{ role: 'user', content: repeatToLen(codeUnit, 8000) }], tools: sampleTools },
    },

    // 5. 长上下文多轮对话（8K ~ 16K 字符）
    {
      id: 'long-zh-12k',
      category: 'long_context',
      body: {
        messages: [
          { role: 'system', content: '你是一名资深分布式系统架构师。' },
          { role: 'user', content: repeatToLen(zhUnit, 4000) },
          { role: 'assistant', content: repeatToLen(mixedUnit, 4000) },
          { role: 'user', content: repeatToLen(zhUnit, 4000) },
        ],
      },
    },
    {
      id: 'long-mix-16k',
      category: 'long_context',
      body: {
        messages: [
          { role: 'system', content: 'You are a staff backend engineer reviewing gateway code.' },
          { role: 'user', content: repeatToLen(codeUnit, 5000) },
          { role: 'assistant', content: repeatToLen(mixedUnit, 5500) },
          { role: 'user', content: repeatToLen(enUnit, 5500) },
        ],
      },
    },
  ]
}

async function fetchGroundTruthPromptTokens(body: Record<string, unknown>): Promise<number> {
  const res = await fetch(UPSTREAM_URL, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${API_KEY}`,
    },
    body: JSON.stringify({
      model: MODEL,
      stream: false,
      max_tokens: 1,
      ...body,
    }),
  })
  if (!res.ok) {
    const txt = await res.text()
    throw new Error(`Upstream HTTP ${res.status}: ${txt.slice(0, 200)}`)
  }
  const json = (await res.json()) as { usage?: { prompt_tokens?: number } }
  const pt = json.usage?.prompt_tokens
  if (typeof pt !== 'number' || pt <= 0) {
    throw new Error(`Missing usage.prompt_tokens in response: ${JSON.stringify(json).slice(0, 200)}`)
  }
  return pt
}

interface EvalRow {
  id: string
  category: Sample['category']
  actual: number
  est: number
}

function summarizeStrategy(name: string, rows: EvalRow[], cpuUs16k: number) {
  const n = rows.length
  const ratios = rows.map((r) => r.est / r.actual)
  const apes = rows.map((r) => Math.abs(r.est - r.actual) / r.actual)
  const mape = (apes.reduce((a, b) => a + b, 0) / n) * 100
  const avgRatio = ratios.reduce((a, b) => a + b, 0) / n
  const minRatio = Math.min(...ratios)
  const maxRatio = Math.max(...ratios)

  const underCount = rows.filter((r) => r.est < r.actual).length
  const underRate = (underCount / n) * 100

  const zhRows = rows.filter((r) => r.category === 'zh_prose')
  const zhMinRatio = Math.min(...zhRows.map((r) => r.est / r.actual))
  const zhUnderRate = (zhRows.filter((r) => r.est < r.actual).length / zhRows.length) * 100

  // 模拟业务影响：假设租户余额恰好够 10 次真实请求（budget = 10 * actual），
  // 并发发起 10 次请求，能放行 floor(10 * actual / est) 次，其余为「因高估预扣导致的假 402 误拒率」
  let totalReqs = 0
  let false402 = 0
  for (const r of rows) {
    const budgetTokens = 10 * r.actual
    const admitted = Math.min(10, Math.floor(budgetTokens / r.est))
    totalReqs += 10
    false402 += 10 - admitted
  }
  const false402Rate = (false402 / totalReqs) * 100

  return {
    name,
    mape: `${mape.toFixed(1)}%`,
    underRate: `${underRate.toFixed(1)}% (${underCount}/${n})`,
    zhUnder: `${zhUnderRate.toFixed(0)}% (min ${zhMinRatio.toFixed(2)}x)`,
    freezeRatio: `${avgRatio.toFixed(2)}x (max ${maxRatio.toFixed(2)}x)`,
    false402Rate: `${false402Rate.toFixed(1)}%`,
    cpuUs16k: `${cpuUs16k.toFixed(1)} us`,
  }
}

function benchCpuUs(fn: () => number, iterations = 1000): number {
  for (let i = 0; i < 50; i++) fn() // warmup
  const t0 = performance.now()
  for (let i = 0; i < iterations; i++) fn()
  return ((performance.now() - t0) * 1000) / iterations
}

async function main() {
  console.log(`\n=== MeterGW Exp 7: Token Pre-Estimation Accuracy vs Overdraft vs Freeze Tradeoff ===`)
  console.log(`Ground Truth Upstream : ${UPSTREAM_URL} (model=${MODEL})`)

  const corpus = buildCorpus()
  const groundTruths: Array<{ sample: Sample; actual: number }> = []

  // 并发度控制为 3，快速拿满 18 条真实 Ground Truth
  for (let i = 0; i < corpus.length; i += 3) {
    const slice = corpus.slice(i, i + 3)
    const results = await Promise.all(
      slice.map(async (sample) => {
        const actual = await fetchGroundTruthPromptTokens(sample.body)
        return { sample, actual }
      }),
    )
    groundTruths.push(...results)
  }

  console.log(`\nCollected ${groundTruths.length} real Ground Truth prompt_tokens samples.`)

  const longSample = corpus.find((c) => c.id === 'long-mix-16k')!
  const strategies: Array<{ name: string; fn: (b: Record<string, unknown>) => number }> = [
    { name: 'Naive (len / 4)', fn: estimateTokensNaiveDiv4 },
    { name: 'Conservative (len * 1.0)', fn: estimateTokensConservative },
    { name: 'Weighted Charset (1.00x)', fn: (b) => estimateTokensWeightedCharset(b, 1.0) },
    { name: 'Weighted Charset (1.15x)', fn: (b) => estimateTokensWeightedCharset(b, 1.15) },
    { name: 'Weighted Charset (1.25x)', fn: (b) => estimateTokensWeightedCharset(b, 1.25) },
  ]

  const summaryRows = strategies.map((s) => {
    const evalRows: EvalRow[] = groundTruths.map(({ sample, actual }) => ({
      id: sample.id,
      category: sample.category,
      actual,
      est: s.fn(sample.body),
    }))
    const cpuUs = benchCpuUs(() => s.fn(longSample.body), 1000)
    return summarizeStrategy(s.name, evalRows, cpuUs)
  })

  console.log(`\n--- Strategy Tradeoff Summary ---`)
  console.table(summaryRows)

  console.log(`\n--- Per-Sample Detail (Naive vs Weighted 1.15x vs Actual) ---`)
  console.table(
    groundTruths.map(({ sample, actual }) => {
      const naive = estimateTokensNaiveDiv4(sample.body)
      const weighted115 = estimateTokensWeightedCharset(sample.body, 1.15)
      return {
        id: sample.id,
        category: sample.category,
        actual,
        naive,
        'naive/act': (naive / actual).toFixed(2) + 'x',
        weighted115,
        'w115/act': (weighted115 / actual).toFixed(2) + 'x',
      }
    }),
  )
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
