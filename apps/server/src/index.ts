import Fastify from 'fastify'
import { randomUUID } from 'node:crypto'
import { registerAdminRoutes } from './admin/routes.js'
import { ReserveReconciler } from './billing/reconciler.js'
import { BillingWorker } from './billing/stream.js'
import { config } from './config/env.js'
import { handleBaselineProxy } from './gateway/baseline.js'
import { abortAllActiveStreams, getActiveStreamCount, handleOptimizedProxy } from './gateway/optimized.js'
import { closeAllUpstreamPools } from './gateway/upstream-pool.js'
import { metricsRegistry } from './infra/metrics.js'
import { prisma } from './infra/prisma.js'
import { redis } from './infra/redis.js'

// =========================================================================
// MeterGW Server 主入口
// 支持 GATEWAY_MODE=baseline | optimized 环境变量一键切换，供实验 1 同口径对照
// =========================================================================

let draining = false
const enableWorkers = config.gatewayMode === 'optimized' && process.env.DISABLE_BILLING_WORKER !== '1'
const billingWorker = enableWorkers ? new BillingWorker() : null
const reconciler = enableWorkers ? new ReserveReconciler() : null

const app = Fastify({
  logger: process.env.LOG_LEVEL ? { level: process.env.LOG_LEVEL } : true,
  genReqId: (req) => {
    const incoming = req.headers['x-request-id']
    return typeof incoming === 'string' && incoming.length > 0 ? incoming : randomUUID()
  },
})

app.addHook('onRequest', async (request, reply) => {
  const origin = request.headers.origin
  if (origin) {
    reply.header('Access-Control-Allow-Origin', origin)
    reply.header('Access-Control-Allow-Credentials', 'true')
    reply.header('Access-Control-Allow-Headers', 'Authorization, Content-Type, X-Request-Id, X-Session-Id')
    reply.header('Access-Control-Allow-Methods', 'GET, POST, PUT, PATCH, DELETE, OPTIONS')
    reply.header('Access-Control-Expose-Headers', 'X-Request-Id, X-MeterGW-Upstream')
  }
  if (request.method === 'OPTIONS') {
    return reply.code(204).send()
  }
})

app.addHook('onSend', async (request, reply) => {
  reply.header('x-request-id', request.id)
})

// 1. 健康检查：优雅停机期间立刻返回 503 通知上游 LB 摘流
app.get('/health', async (_request, reply) => {
  if (draining) {
    return reply.code(503).send({ status: 'draining' })
  }
  return {
    status: 'ok',
    service: 'metergw-server',
    mode: config.gatewayMode,
    rateLimitAlgo: config.rateLimitAlgo,
    activeStreams: getActiveStreamCount(),
    timestamp: new Date().toISOString(),
  }
})

// 1b. Prometheus 可观测性指标
app.get('/metrics', async (_request, reply) => {
  reply.header('Content-Type', metricsRegistry.contentType)
  return metricsRegistry.metrics()
})

// 2. 模型列表接口（BigInt 单价统一转为 string 序列化）
app.get('/v1/models', async () => {
  const models = await prisma.modelConfig.findMany({
    where: { status: 'ACTIVE' },
    orderBy: { id: 'asc' },
  })
  return {
    object: 'list',
    data: models.map((m) => ({
      id: m.name,
      object: 'model',
      context_window: m.contextWindowTokens,
      max_output_tokens: m.maxOutputTokens,
      capabilities: m.capabilities,
      pricing_micros_per_1k: {
        input: m.inputPriceMicrosPer1k.toString(),
        cached_input: m.cachedInputPriceMicrosPer1k.toString(),
        output: m.outputPriceMicrosPer1k.toString(),
      },
    })),
  }
})

// 3. 数据面核心入口：兼容 Chat Completions 与 Responses API 双协议透明透传
app.post('/v1/chat/completions', async (request, reply) => {
  return config.gatewayMode === 'optimized'
    ? handleOptimizedProxy(request, reply, 'chat_completions')
    : handleBaselineProxy(request, reply, 'chat_completions')
})

app.post('/v1/responses', async (request, reply) => {
  return config.gatewayMode === 'optimized'
    ? handleOptimizedProxy(request, reply, 'responses')
    : handleBaselineProxy(request, reply, 'responses')
})

// 4. 控制面 Admin API（JWT 双 Token + Redis 轮换 + API Key 管理 + 游标分页日志）
registerAdminRoutes(app)

// =========================================================================
// 优雅停机（SIGTERM / SIGINT）
// 1. /health 立即返 503 摘流
// 2. app.close() 拒绝新连接并等待在途请求完成
// 3. 停止巡检 & 等待 BillingWorker 完成当前批次 MySQL 事务并 XACK
// 4. 安全关闭 MySQL / Redis 连接池
// =========================================================================
async function shutdown(signal: string) {
  if (draining) return
  draining = true
  app.log.info({ signal }, 'Starting graceful shutdown...')
  const forceTimer = setTimeout(() => {
    app.log.error('Graceful shutdown timed out, forcing exit')
    process.exit(1)
  }, config.shutdownGraceMs)
  forceTimer.unref()

  try {
    // 若超过宽限时间 80% 仍有在途 SSE，主动中止上游触发结算投递
    const streamAbortTimer = setTimeout(() => {
      if (getActiveStreamCount() > 0) {
        app.log.warn({ activeStreams: getActiveStreamCount() }, 'Aborting remaining active SSE streams on shutdown')
        abortAllActiveStreams()
      }
    }, Math.floor(config.shutdownGraceMs * 0.8))
    streamAbortTimer.unref()

    await app.close()
    clearTimeout(streamAbortTimer)
    await closeAllUpstreamPools()
    reconciler?.stop()
    if (billingWorker) {
      await billingWorker.stop()
    }
    await prisma.$disconnect()
    if (redis.status === 'ready' || redis.status === 'connecting') {
      await redis.quit()
    }
    process.exit(0)
  } catch (err) {
    app.log.error(err, 'Error during shutdown')
    process.exit(1)
  }
}

process.on('SIGINT', () => void shutdown('SIGINT'))
process.on('SIGTERM', () => void shutdown('SIGTERM'))

if (billingWorker && reconciler) {
  await billingWorker.start()
  reconciler.start(30_000)
}

await app.listen({ port: config.port, host: '0.0.0.0' })
app.log.info(
  { port: config.port, mode: config.gatewayMode, rateLimitAlgo: config.rateLimitAlgo },
  'MeterGW server started',
)
