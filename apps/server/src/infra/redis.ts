import { Redis } from 'ioredis'
import { config } from '../config/env.js'

// =========================================================================
// Redis 单例客户端（ioredis）
// 说明：
//   - maxRetriesPerRequest: 1 让数据面快速 Fail-Closed 返回 503，避免雪崩堆积
//   - lazyConnect: true 允许按需建连，方便单元测试与启动日志控制
// =========================================================================

export const redis = new Redis(config.redisUrl, {
  maxRetriesPerRequest: 1,
  enableReadyCheck: true,
  lazyConnect: true,
})

export async function ensureRedisConnected(): Promise<void> {
  if (redis.status === 'wait') {
    await redis.connect()
  }
}
