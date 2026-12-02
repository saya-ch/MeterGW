import http from 'node:http'

// =========================================================================
// 实验 3：慢客户端 SSE 背压控流与内存稳定性压测
//
// 原理：
//   50 个并发慢客户端订阅大块 SSE 流（单请求 100 chunk × 32KB ≈ 3.2MB，总推流 ~160MB），
//   但客户端有意暂停消费（res.pause()）模拟弱网/卡死前端：
//   - 若无背压控流，Node.js 会将上游流无限缓冲在 ServerResponse 内存队列中，导致 RSS/Heap 飙升；
//   - 开启 res.write() 返回值检测 + waitForDrainOrTimeout 后，服务端暂停从上游拉取并在超时后主动掐断，
//     V8 Heap 与 RSS 始终保持平稳，且 /health 持续可用。
// =========================================================================

const BASE_URL = process.env.TARGET_URL ?? 'http://127.0.0.1:3800'
const API_KEY = process.env.API_KEY ?? 'mgw_dev_000000000000000000000001'
const CONCURRENCY = Number(process.env.CONCURRENCY ?? 50)
const CHUNK_COUNT = Number(process.env.CHUNK_COUNT ?? 100)
const CHUNK_BYTES = Number(process.env.CHUNK_BYTES ?? 32_768)
const PAUSE_MS = Number(process.env.PAUSE_MS ?? 4_500)

function parseMetric(text: string, metricName: string): number {
  let sum = 0
  let found = false
  for (const line of text.split('\n')) {
    if (!line || line.startsWith('#')) continue
    if (line.startsWith(metricName + ' ') || line.startsWith(metricName + '{')) {
      const parts = line.trim().split(/\s+/)
      const val = Number(parts[parts.length - 1])
      if (Number.isFinite(val)) {
        sum += val
        found = true
      }
    }
  }
  return found ? sum : 0
}

async function fetchMetrics() {
  const res = await fetch(`${BASE_URL}/metrics`)
  const text = await res.text()
  return {
    heapUsedMb: parseMetric(text, 'metergw_nodejs_heap_size_used_bytes') / (1024 * 1024),
    rssMb: parseMetric(text, 'metergw_process_resident_memory_bytes') / (1024 * 1024),
    backpressureTimeouts: parseMetric(text, 'metergw_backpressure_timeouts_total'),
    clientAborts: parseMetric(text, 'metergw_client_aborts_total'),
  }
}

function runSlowClient(id: number): Promise<{ id: number; status: number; bytes: number; endedNormally: boolean; error?: string }> {
  return new Promise((resolve) => {
    const url = new URL('/v1/chat/completions', BASE_URL)
    const payload = JSON.stringify({
      model: 'mock-gpt-4o-mini',
      stream: true,
      max_tokens: 200,
      messages: [{ role: 'user', content: `Slow consumer #${id} backpressure test` }],
    })

    let bytes = 0
    let status = 0
    let settled = false
    const finish = (endedNormally: boolean, error?: string) => {
      if (settled) return
      settled = true
      resolve({ id, status, bytes, endedNormally, error })
    }

    const req = http.request(
      {
        hostname: url.hostname,
        port: url.port,
        path: url.pathname,
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload),
          Authorization: `Bearer ${API_KEY}`,
          'x-mock-ttft-ms': '0',
          'x-mock-chunk-delay-ms': '0',
          'x-mock-chunk-count': String(CHUNK_COUNT),
          'x-mock-chunk-bytes': String(CHUNK_BYTES),
        },
      },
      (res) => {
        status = res.statusCode ?? 0
        // 模拟慢客户端：收到响应头后立刻暂停消费，让 TCP 接收窗口填满触发服务端背压
        res.pause()
        const timer = setTimeout(() => {
          res.resume()
        }, PAUSE_MS)

        res.on('data', (chunk: Buffer) => {
          bytes += chunk.length
        })
        res.on('end', () => {
          clearTimeout(timer)
          finish(true)
        })
        res.on('close', () => {
          clearTimeout(timer)
          finish(false)
        })
        res.on('error', (err) => {
          clearTimeout(timer)
          finish(false, err.message)
        })
      },
    )

    req.on('error', (err) => finish(false, err.message))
    req.write(payload)
    req.end()
  })
}

async function main() {
  const health = (await (await fetch(`${BASE_URL}/health`)).json()) as { mode: string; activeStreams?: number }
  const before = await fetchMetrics()

  console.log(`\n=== MeterGW Exp 3: Slow-Consumer SSE Backpressure & Memory Stability ===`)
  console.log(`Target: ${BASE_URL} | Mode: ${health.mode}`)
  console.log(
    `Load: ${CONCURRENCY} slow clients × (${CHUNK_COUNT} chunks × ${CHUNK_BYTES} B ≈ ${((CHUNK_COUNT * CHUNK_BYTES) / (1024 * 1024)).toFixed(1)} MB/req, pause=${PAUSE_MS}ms)`,
  )
  console.log(`Before: heapUsed=${before.heapUsedMb.toFixed(1)} MB | RSS=${before.rssMb.toFixed(1)} MB | bpTimeouts=${before.backpressureTimeouts}`)

  let peakHeapMb = before.heapUsedMb
  let peakRssMb = before.rssMb
  let healthOk = true

  const sampler = setInterval(async () => {
    try {
      const m = await fetchMetrics()
      if (m.heapUsedMb > peakHeapMb) peakHeapMb = m.heapUsedMb
      if (m.rssMb > peakRssMb) peakRssMb = m.rssMb
    } catch {
      healthOk = false
    }
  }, 300)

  const t0 = Date.now()
  const results = await Promise.all(Array.from({ length: CONCURRENCY }, (_, i) => runSlowClient(i + 1)))
  clearInterval(sampler)
  const elapsedMs = Date.now() - t0

  // 等待 500ms 让服务端完成流清理与指标刷新
  await new Promise((r) => setTimeout(r, 500))
  const after = await fetchMetrics()
  const healthAfter = (await (await fetch(`${BASE_URL}/health`)).json()) as { status: string; activeStreams?: number }

  const http200 = results.filter((r) => r.status === 200).length
  const cutByServer = results.filter((r) => !r.endedNormally).length
  const completedNormally = results.filter((r) => r.endedNormally).length
  const bpDelta = after.backpressureTimeouts - before.backpressureTimeouts

  console.log(`\n--- Results (${(elapsedMs / 1000).toFixed(2)}s) ---`)
  console.log(`HTTP 200 Streams        : ${http200}/${CONCURRENCY}`)
  console.log(`Completed / Cut-off     : ${completedNormally} completed / ${cutByServer} cut-off`)
  console.log(`Backpressure Timeouts Δ : ${bpDelta}`)
  console.log(`Peak V8 Heap Used       : ${peakHeapMb.toFixed(1)} MB (delta +${(peakHeapMb - before.heapUsedMb).toFixed(1)} MB)`)
  console.log(`Peak Process RSS        : ${peakRssMb.toFixed(1)} MB (delta +${(peakRssMb - before.rssMb).toFixed(1)} MB)`)
  console.log(`After Heap / RSS        : ${after.heapUsedMb.toFixed(1)} MB / ${after.rssMb.toFixed(1)} MB`)
  console.log(`Server Health After     : ${healthAfter.status} | activeStreams=${healthAfter.activeStreams ?? 'n/a'} | probeOk=${healthOk}`)
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
