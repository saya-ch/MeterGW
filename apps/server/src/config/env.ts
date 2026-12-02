// =========================================================================
// 集中环境变量与运行模式配置
//
// 这里把散落在各处的环境变量（process.env）统一收拢成一个 config 对象。
// 好处是：别的地方只需要 import { config }，不用到处读 process.env，
// 而且每个配置项都有默认值，本地开发什么都不设也能跑起来。
// =========================================================================

// 网关运行模式：
// - 'baseline'：阶段 1 的朴素模式，鉴权直连 MySQL、请求日志同步写库，用来做性能对照基准；
// - 'optimized'：阶段 2 之后的优化模式，走 Redis 缓存、Lua 原子限流与预扣、异步结算。
// 两种模式共用同一套接口，切换只是改环境变量，方便做实验对比。
export type GatewayMode = 'baseline' | 'optimized'

// 限流算法：
// - 'zset'：用 Redis 有序集合（ZSet）记录每次请求时间戳的"滑动日志"，精确但内存占用高；
// - 'weighted'：用两个计数器做"加权滑动窗口"近似，内存固定为 O(1)，是默认方案。
export type RateLimitAlgo = 'zset' | 'weighted'

// AppConfig 描述整个应用需要哪些配置项，以及它们各自的类型。
// 有了这个接口，写 config.xxx 时编辑器能自动补全，写错字段名会立刻报错。
export interface AppConfig {
  port: number // HTTP 服务监听端口
  databaseUrl: string // MySQL 连接串（Prisma 使用）
  redisUrl: string // Redis 连接串（限流、缓存、队列使用）
  gatewayMode: GatewayMode // 运行模式：baseline 或 optimized
  rateLimitAlgo: RateLimitAlgo // 限流算法：zset 或 weighted
  upstreamApiKey: string // 调用上游模型服务时携带的 Bearer 密钥（mock 服务默认用 'local'）
  // 分层超时（单位都是毫秒）。流式代理把"慢"拆成几个阶段分别设上限，避免一个超时管所有情况：
  connectTimeoutMs: number // 建立到上游的 TCP/HTTP 连接最多等多久
  ttftTimeoutMs: number // 发出请求后，等第一个 token 返回（TTFT = Time To First Token）最多等多久
  streamIdleTimeoutMs: number // 流式输出中途，连续多久没收到新数据就判定卡死并中断
  backpressureTimeoutMs: number // 客户端收得太慢（背压）导致写缓冲堵住时，最多容忍多久再断开
  shutdownGraceMs: number // 收到停机信号后，留给在途请求处理完的宽限时间
  jwtSecret: string // Control Plane JWT HS256 签名密钥
  jwtAccessTtlSec: number // Access Token 有效期（秒，默认 15 分钟）
  jwtRefreshTtlSec: number // Refresh Token 有效期（秒，默认 7 天）
}

// readInt 是一个小工具：从环境变量读一个整数，读不到或格式不对就用默认值。
// 为什么要专门写它？因为 process.env 里取出来的永远是字符串，
// 而且用户可能填了 "abc" 或 "-5" 这种非法值，直接 Number() 会得到 NaN 或负数，
// 后面拿去做超时计算就会出诡异问题，所以这里统一做一次校验和兜底。
function readInt(name: string, fallback: number): number {
  const raw = process.env[name] // 读环境变量，没设置时是 undefined
  if (!raw) return fallback // 空字符串 / 未设置，直接用默认值
  const n = Number(raw) // 把字符串转成数字，非数字会得到 NaN
  // Number.isFinite 排除 NaN 和 Infinity；n >= 0 排除负数（超时、端口都不该是负的）
  // Math.floor 去掉小数部分，保证是整数
  return Number.isFinite(n) && n >= 0 ? Math.floor(n) : fallback
}

// config 是全局唯一的配置对象，模块一加载就会执行一次（立即求值）。
// 其他文件 import 它，拿到的都是同一份数据。
export const config: AppConfig = {
  // 端口：没设 PORT 就默认 3800（避开常用的 3000/8080，减少本地端口冲突）
  port: readInt('PORT', 3800),

  // ?? 是"空值合并运算符"：左边是 null/undefined 时才用右边的默认值。
  // 注意它和 || 的区别：如果左边是空字符串 ''，|| 会当成假值去用默认值，?? 不会。
  databaseUrl: process.env.DATABASE_URL ?? 'mysql://root:root@127.0.0.1:3306/metergw',
  redisUrl: process.env.REDIS_URL ?? 'redis://127.0.0.1:6379',

  // 只有明确写成 'optimized' 才进优化模式，其他任何值（包括没设）都回落到 baseline，
  // 这样默认行为是"最朴素、最容易排查问题"的模式，避免误配后悄悄启用复杂逻辑。
  gatewayMode: process.env.GATEWAY_MODE === 'optimized' ? 'optimized' : 'baseline',

  // 限流算法：只有明确写 'zset' 才用滑动日志，否则默认用更省内存的加权窗口。
  rateLimitAlgo: process.env.RATELIMIT_ALGO === 'zset' ? 'zset' : 'weighted',

  // 上游密钥：本地 mock 上游不校验真实密钥，所以默认给个占位值 'local'。
  upstreamApiKey: process.env.UPSTREAM_API_KEY ?? 'local',

  // 下面几个超时的默认值都是"经验上的合理值"，可以按实际网络和上游情况调整：
  connectTimeoutMs: readInt('CONNECT_TIMEOUT_MS', 3_000), // 连接 3 秒
  ttftTimeoutMs: readInt('TTFT_TIMEOUT_MS', 30_000), // 首 token 30 秒（大模型首字有时确实慢）
  streamIdleTimeoutMs: readInt('STREAM_IDLE_TIMEOUT_MS', 60_000), // 流式空闲 60 秒
  backpressureTimeoutMs: readInt('BACKPRESSURE_TIMEOUT_MS', 10_000), // 慢客户端背压 10 秒
  shutdownGraceMs: readInt('SHUTDOWN_GRACE_MS', 15_000), // 停机宽限 15 秒
  jwtSecret: process.env.JWT_SECRET ?? 'metergw-dev-jwt-secret-change-in-prod',
  jwtAccessTtlSec: readInt('JWT_ACCESS_TTL_SEC', 900),
  jwtRefreshTtlSec: readInt('JWT_REFRESH_TTL_SEC', 604_800),
}
