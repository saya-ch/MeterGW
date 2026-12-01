import { PrismaClient } from '@prisma/client'

// =========================================================================
// MySQL Prisma 单例客户端
//
// 【为什么这里只 new 一次】
// Prisma 内部会维护一个数据库连接池（一组预先建立、反复复用的连接）。
// 每 new 一次 PrismaClient 就等于开一个新的连接池，而 MySQL 的 max_connections
// 是有限的（比如默认 151）。如果每个请求里都 new 一个，池子越开越多，
// 很快就把 MySQL 的连接数占满，导致后来所有请求都连不上数据库。
//
// 所以整个 Node.js 进程必须共用下面这一个实例：模块只会加载一次，
// 导出的 prisma 就是全局唯一的那份，其他文件 import 它即可。
// =========================================================================

export const prisma = new PrismaClient({
  // log 控制 Prisma 打印什么日志。
  // 默认只打印警告和错误（线上保持安静）；
  // 调试时把环境变量 PRISMA_LOG 设成 1，就会额外打印每一条 SQL，
  // 方便查看某次请求到底查了什么、慢在哪。
  log: process.env.PRISMA_LOG === '1' ? ['query', 'warn', 'error'] : ['warn', 'error'],
})

/**
 * 计算一次请求该收多少钱（单位：微元，1 元 = 1,000,000 微元）。
 *
 * 【为什么全程用整数】
 * 钱不能用小数存，否则会出现 0.1 + 0.2 = 0.30000000000000004 这种精度问题，
 * 累积起来就对不上账。所以这里用 bigint（大整数），全程零浮点。
 *
 * 【计费规则】
 * 费用 = 未命中缓存的输入费用 + 命中缓存的输入费用 + 输出费用
 *   - 输入单价按「每 1000 token」给出，所以 token 数要除以 1000；
 *   - 命中 Prompt Cache 的那部分输入，享受更低的折价单价；
 *   - reasoning（思考）token 已经包含在 completionTokens 里，不重复计算。
 *
 * 【为什么公式里要 + 999n】
 * 单价是「每 1000 token」多少钱，而实际 token 数往往除不满 1000。
 * 直接做整数除法会「把零头舍掉」，也就是少收钱。
 * 举个例子：单价 333 微元/千 token，用户只用了 1 个 token，
 * 真实费用是 0.333 微元。
 *   - 直接除：1 * 333 / 1000 = 0    → 舍成 0 白干一场
 *   - 先加 999：(1 * 333 + 999) / 1000 = 1332 / 1000 = 1 → 收 1 微元
 * 「加 999 再除 1000」就是向上取整（ceiling）的标准写法：
 * 只要费用不是零，就至少收 1 微元，保证平台不会因舍入而少收一分钱。
 *
 * @param params 输入/输出的 token 数，以及三种单价（都是 bigint）
 * @returns 本次请求的总费用，单位微元
 */
export function calculateCostMicros(params: {
  promptTokens: number // 输入 token 总数
  cachedPromptTokens: number // 其中命中缓存、享受折价的 token 数
  completionTokens: number // 输出 token 数（含推理 token）
  inputPriceMicrosPer1k: bigint // 普通输入单价：微元 / 1000 token
  cachedInputPriceMicrosPer1k: bigint // 缓存输入单价：微元 / 1000 token
  outputPriceMicrosPer1k: bigint // 输出单价：微元 / 1000 token
}): bigint {
  // 先做一轮「防御性归一」：上游返回的 usage 可能缺字段或出现负数/脏数据，
  // 这里用 Math.max(0, ...) 兜底成非负数，避免后面算出负费用去扣用户余额。
  const prompt = BigInt(Math.max(0, params.promptTokens))

  // 缓存命中数不能超过输入总数（上游理论上不会给出更大的值，但防一手）。
  const cached = BigInt(Math.max(0, Math.min(params.cachedPromptTokens, params.promptTokens)))

  // 未命中缓存、需要按原价计费的输入部分。
  const uncached = prompt - cached

  const completion = BigInt(Math.max(0, params.completionTokens))

  // 三笔费用各自独立计算，最后相加。
  // 公式统一是：(token 数 × 单价 + 999) / 1000 —— 乘完加 999 再除，就是向上取整。
  // 这里全程 bigint 运算（末尾的 n 是 BigInt 字面量后缀），不会掉进浮点精度坑。
  const uncachedCost = (uncached * params.inputPriceMicrosPer1k + 999n) / 1000n
  const cachedCost = (cached * params.cachedInputPriceMicrosPer1k + 999n) / 1000n
  const outputCost = (completion * params.outputPriceMicrosPer1k + 999n) / 1000n

  return uncachedCost + cachedCost + outputCost
}
