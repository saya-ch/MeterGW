import Fastify from 'fastify'
import { randomUUID } from 'node:crypto'
import { config } from './config/env.js'
import { handleBaselineProxy } from './gateway/baseline.js'
import { prisma } from './infra/prisma.js'
import { redis } from './infra/redis.js'

// =========================================================================
// MeterGW Server 主入口（阶段 1：Baseline 模式 + 健康检查 + 模型列表 + 优雅停机）
// =========================================================================

let draining = false

const app = Fastify({
  logger: true,
  genReqId: (req) => {
    const incoming = req.headers['x-request-id']
    return typeof incoming === 'string' && incoming.length > 0 ? incoming : randomUUID()
  },
})

// 响应头自动回写全链路 X-Request-Id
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
    timestamp: new Date().toISOString(),
  }
})

// 2. 模型列表接口（BigInt 单价统一转为 string 序列化，符合 AGENT.md 红线）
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
  return handleBaselineProxy(request, reply, 'chat_completions')
})

app.post('/v1/responses', async (request, reply) => {
  return handleBaselineProxy(request, reply, 'responses')
})

// =========================================================================
// 优雅停机（SIGTERM / SIGINT）
// 1. /health 立即返 503 摘流
// 2. app.close() 拒绝新连接并等待在途请求完成
// 3. 安全关闭 MySQL / Redis 连接池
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
    await app.close()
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

await app.listen({ port: config.port, host: '0.0.0.0' })
app.log.info({ port: config.port, mode: config.gatewayMode }, 'MeterGW server started')
