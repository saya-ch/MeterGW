import { Cluster, Redis } from 'ioredis'
import { config } from '../config/env.js'

// =========================================================================
// Redis 单例客户端（ioredis，支持单机 Redis 与 Redis Cluster 一键切换）
// 说明：
//   - 未设置 REDIS_CLUSTER_NODES 时，默认连接单机 REDIS_URL
//   - 设置 REDIS_CLUSTER_NODES=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 时，
//     自动启用 ioredis Cluster；数据面全部 Lua 脚本均通过 {t:<tenantId>} Hash Tag
//     保证同租户多 Key 落在同一哈希槽，零 CROSSSLOT 报错
// =========================================================================

export type RedisClient = Redis | Cluster

export function createRedisClient(blocking = false): RedisClient {
  const clusterRaw = process.env.REDIS_CLUSTER_NODES?.trim()
  if (clusterRaw) {
    const nodes = clusterRaw
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean)
      .map((entry) => {
        const [host, portStr] = entry.split(':')
        return { host: host || '127.0.0.1', port: Number(portStr || 6379) }
      })

    const natMapRaw = process.env.REDIS_CLUSTER_NAT_MAP?.trim()
    const natMap = natMapRaw ? (JSON.parse(natMapRaw) as Record<string, { host: string; port: number }>) : undefined

    return new Cluster(nodes, {
      lazyConnect: true,
      enableReadyCheck: true,
      natMap,
      redisOptions: {
        maxRetriesPerRequest: blocking ? null : 1,
      },
    })
  }

  return new Redis(config.redisUrl, {
    maxRetriesPerRequest: blocking ? null : 1,
    enableReadyCheck: true,
    lazyConnect: true,
  })
}

export const redis: RedisClient = createRedisClient()

export async function ensureRedisConnected(): Promise<void> {
  if (redis.status === 'wait') {
    await redis.connect()
  }
}
