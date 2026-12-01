import autocannon from 'autocannon'

// =========================================================================
// 实验 1：高并发吞吐与延迟基准脚本（Baseline vs Optimized 同口径对照）
//
// 前提：
//   1. 已启动 Docker (MySQL + Redis) 并运行 pnpm db:seed
//   2. 已启动 Mock LLM 上游：pnpm dev:mock-primary (端口 4801)
//   3. 已启动 MeterGW Server：pnpm dev:server (端口 3800)
//
// 口径说明：
//   - 通过 x-mock-ttft-ms=0 & x-mock-chunk-delay-ms=0 消除上游人工延迟，
//     聚焦测量网关自身的鉴权、限流、代理、计费与落库吞吐开销。
//   - 默认 50 并发、持续 10 秒，输出 QPS、P50/P95/P99 与 2xx/非2xx 统计。
// =========================================================================

const TARGET_URL = process.env.BENCH_URL ?? 'http://127.0.0.1:3800/v1/chat/completions'
const API_KEY = process.env.BENCH_API_KEY ?? 'mgw_dev_000000000000000000000001'
const CONNECTIONS = Number(process.env.BENCH_CONNECTIONS ?? 50)
const DURATION_SEC = Number(process.env.BENCH_DURATION ?? 10)
const STREAM = process.env.BENCH_STREAM !== '0'

async function main() {
  console.log('=== MeterGW Experiment 1: Throughput & Latency ===')
  console.log(`Target      : ${TARGET_URL}`)
  console.log(`Connections : ${CONNECTIONS}`)
  console.log(`Duration    : ${DURATION_SEC}s`)
  console.log(`Mode        : stream=${STREAM}`)

  const result = await autocannon({
    url: TARGET_URL,
    method: 'POST',
    connections: CONNECTIONS,
    duration: DURATION_SEC,
    headers: {
      'content-type': 'application/json',
      authorization: `Bearer ${API_KEY}`,
      'x-mock-ttft-ms': '0',
      'x-mock-chunk-delay-ms': '0',
      'x-mock-chunk-count': '3',
    },
    body: JSON.stringify({
      model: 'mock-gpt-4o-mini',
      stream: STREAM,
      messages: [{ role: 'user', content: 'benchmark ping' }],
    }),
  })

  console.log('\n--- Benchmark Summary ---')
  console.log(`Requests/sec (Avg) : ${result.requests.average.toFixed(1)} QPS`)
  console.log(`Total Requests     : ${result.requests.total}`)
  console.log(`2xx / Non-2xx      : ${result['2xx']} / ${result.non2xx} (errors: ${result.errors}, timeouts: ${result.timeouts})`)
  console.log(
    `Latency (ms)       : p50=${result.latency.p50} | p90=${result.latency.p90} | p99=${result.latency.p99} | max=${result.latency.max}`,
  )
  console.log(`Throughput (Avg)   : ${(result.throughput.average / 1024).toFixed(1)} KB/s`)
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
