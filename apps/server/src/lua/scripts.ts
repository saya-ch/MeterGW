// =========================================================================
// MeterGW Redis Lua 原子脚本集合（Phase 2 Step 2）
//
// 所有同租户多 Key 均携带 Redis Cluster Hash Tag `{t:<tenantId>}`，
// 保证在单机 Redis 与 Redis Cluster 16384 槽下均落入同一 Slot，零 CROSSSLOT 报错。
//
// 严格执行顺序（先全校验，后统一写入，任何拒绝均不产生副作用）：
//   1. Key + Tenant 两级 RPM / TPM 滑动窗口校验 -> 失败返回 ["RATE_LIMITED", scope, retryAfterSec]
//   2. 余额 Key 存在性校验                     -> 缺失返回 ["QUOTA_MISS"]
//   3. 余额充足性校验 (balance >= reserve)     -> 不足返回 ["INSUFFICIENT_BALANCE", balance]
//   4. 原子写入：更新限流计数 + DECRBY quota + HSET reserve + ZADD reserve:pending
// =========================================================================

/**
 * 演进版：O(1) 加权滑动窗口计数器（Sliding Window Counter）+ 原子余额预扣
 *
 * KEYS (11 个，全部同槽 {t:<tenantId>}):
 *   1: quota:{t:id}
 *   2: reserve:{t:id}:{reqId}
 *   3: reserve:pending:{t:id}
 *   4: rl:rpm:key:{t:id}:{keyId}:{prevWin}
 *   5: rl:rpm:key:{t:id}:{keyId}:{currWin}
 *   6: rl:tpm:key:{t:id}:{keyId}:{prevWin}
 *   7: rl:tpm:key:{t:id}:{keyId}:{currWin}
 *   8: rl:rpm:tenant:{t:id}:{prevWin}
 *   9: rl:rpm:tenant:{t:id}:{currWin}
 *  10: rl:tpm:tenant:{t:id}:{prevWin}
 *  11: rl:tpm:tenant:{t:id}:{currWin}
 *
 * ARGV (13 个):
 *   1: nowMs
 *   2: windowMs (60000)
 *   3: elapsedInWindowMs (nowMs % windowMs)
 *   4: estTokens (prompt + maxOutput)
 *   5: keyRpmLimit
 *   6: keyTpmLimit
 *   7: tenantRpmLimit
 *   8: tenantTpmLimit
 *   9: reservedMicros
 *  10: reqId
 *  11: expireAtMs (nowMs + reserveTtlMs)
 *  12: snapshotJson (单价与元数据快照)
 *  13: counterTtlSec (130)
 */
export const ADMIT_WEIGHTED_LUA = `
local nowMs = tonumber(ARGV[1])
local windowMs = tonumber(ARGV[2])
local elapsedMs = tonumber(ARGV[3])
local estTokens = tonumber(ARGV[4])
local keyRpmLimit = tonumber(ARGV[5])
local keyTpmLimit = tonumber(ARGV[6])
local tenantRpmLimit = tonumber(ARGV[7])
local tenantTpmLimit = tonumber(ARGV[8])
local reservedMicros = tonumber(ARGV[9])
local reqId = ARGV[10]
local expireAtMs = tonumber(ARGV[11])
local snapshotJson = ARGV[12]
local counterTtlSec = tonumber(ARGV[13])

-- 上一窗口权重：距离当前窗口结束越远，上一窗口占比越大
local prevWeight = (windowMs - elapsedMs) / windowMs
local retryAfterSec = math.max(1, math.ceil((windowMs - elapsedMs) / 1000))

local function checkWeighted(prevKey, currKey, delta, limit)
  if limit <= 0 then return true end
  local prevVal = tonumber(redis.call('GET', prevKey) or '0')
  local currVal = tonumber(redis.call('GET', currKey) or '0')
  local estimated = prevVal * prevWeight + currVal
  return (estimated + delta) <= limit
end

-- Step 1: 两级 RPM / TPM 校验（全部先检，不产生写副作用）
if not checkWeighted(KEYS[4], KEYS[5], 1, keyRpmLimit) then
  return {'RATE_LIMITED', 'key_rpm', tostring(retryAfterSec)}
end
if not checkWeighted(KEYS[6], KEYS[7], estTokens, keyTpmLimit) then
  return {'RATE_LIMITED', 'key_tpm', tostring(retryAfterSec)}
end
if not checkWeighted(KEYS[8], KEYS[9], 1, tenantRpmLimit) then
  return {'RATE_LIMITED', 'tenant_rpm', tostring(retryAfterSec)}
end
if not checkWeighted(KEYS[10], KEYS[11], estTokens, tenantTpmLimit) then
  return {'RATE_LIMITED', 'tenant_tpm', tostring(retryAfterSec)}
end

-- Step 2: 校验余额缓存是否存在（缺失交由应用层分布式锁单飞回填）
local balanceStr = redis.call('GET', KEYS[1])
if not balanceStr then
  return {'QUOTA_MISS', 'quota_missing', '0'}
end
local balance = tonumber(balanceStr)

-- Step 3: 校验余额充足性（防并发透支）
if balance < reservedMicros then
  return {'INSUFFICIENT_BALANCE', tostring(balance), '0'}
end

-- Step 4: 全部校验通过，原子提交写入
local function bump(currKey, delta)
  local v = redis.call('INCRBY', currKey, delta)
  if v == delta then
    redis.call('EXPIRE', currKey, counterTtlSec)
  end
end

bump(KEYS[5], 1)
bump(KEYS[7], estTokens)
bump(KEYS[9], 1)
bump(KEYS[11], estTokens)

local remaining = redis.call('DECRBY', KEYS[1], reservedMicros)
redis.call('HSET', KEYS[2],
  'reservedMicros', tostring(reservedMicros),
  'createdAt', tostring(nowMs),
  'snapshot', snapshotJson
)
redis.call('EXPIRE', KEYS[2], 300)
redis.call('ZADD', KEYS[3], expireAtMs, reqId)

return {'OK', tostring(remaining), '0'}
`

/**
 * 基线对照版：ZSet 滑动日志（Sliding Window Log）+ 原子余额预扣
 * 用于实验 6 对比 O(N) 内存膨胀与 TPM 遍历耗时 vs O(1) 加权滑动窗口计数器
 *
 * KEYS (7 个，全部同槽 {t:<tenantId>}):
 *   1: quota:{t:id}
 *   2: reserve:{t:id}:{reqId}
 *   3: reserve:pending:{t:id}
 *   4: rl:z:rpm:key:{t:id}:{keyId}
 *   5: rl:z:tpm:key:{t:id}:{keyId}
 *   6: rl:z:rpm:tenant:{t:id}
 *   7: rl:z:tpm:tenant:{t:id}
 *
 * ARGV (12 个):
 *   1: nowMs
 *   2: windowMs (60000)
 *   3: estTokens
 *   4: keyRpmLimit
 *   5: keyTpmLimit
 *   6: tenantRpmLimit
 *   7: tenantTpmLimit
 *   8: reservedMicros
 *   9: reqId
 *  10: expireAtMs
 *  11: snapshotJson
 *  12: zsetTtlSec (65)
 */
export const ADMIT_ZSET_LUA = `
local nowMs = tonumber(ARGV[1])
local windowMs = tonumber(ARGV[2])
local estTokens = tonumber(ARGV[3])
local keyRpmLimit = tonumber(ARGV[4])
local keyTpmLimit = tonumber(ARGV[5])
local tenantRpmLimit = tonumber(ARGV[6])
local tenantTpmLimit = tonumber(ARGV[7])
local reservedMicros = tonumber(ARGV[8])
local reqId = ARGV[9]
local expireAtMs = tonumber(ARGV[10])
local snapshotJson = ARGV[11]
local zsetTtlSec = tonumber(ARGV[12])

local minScore = nowMs - windowMs

local function checkZsetRpm(zkey, limit)
  if limit <= 0 then return true end
  redis.call('ZREMRANGEBYSCORE', zkey, '-inf', minScore)
  local count = redis.call('ZCARD', zkey)
  return (count + 1) <= limit
end

-- 注意：TPM 滑动日志必须遍历窗口内所有 member 解析并累加 tokens，时间复杂度 O(N)
local function checkZsetTpm(zkey, limit)
  if limit <= 0 then return true end
  redis.call('ZREMRANGEBYSCORE', zkey, '-inf', minScore)
  local members = redis.call('ZRANGE', zkey, 0, -1)
  local sum = 0
  for i = 1, #members do
    local sep = string.find(members[i], ':', 1, true)
    if sep then
      sum = sum + (tonumber(string.sub(members[i], sep + 1)) or 0)
    end
  end
  return (sum + estTokens) <= limit
end

-- Step 1: 两级限流校验
if not checkZsetRpm(KEYS[4], keyRpmLimit) then
  return {'RATE_LIMITED', 'key_rpm', '1'}
end
if not checkZsetTpm(KEYS[5], keyTpmLimit) then
  return {'RATE_LIMITED', 'key_tpm', '1'}
end
if not checkZsetRpm(KEYS[6], tenantRpmLimit) then
  return {'RATE_LIMITED', 'tenant_rpm', '1'}
end
if not checkZsetTpm(KEYS[7], tenantTpmLimit) then
  return {'RATE_LIMITED', 'tenant_tpm', '1'}
end

-- Step 2 & 3: 余额存在与充足性校验
local balanceStr = redis.call('GET', KEYS[1])
if not balanceStr then
  return {'QUOTA_MISS', 'quota_missing', '0'}
end
local balance = tonumber(balanceStr)
if balance < reservedMicros then
  return {'INSUFFICIENT_BALANCE', tostring(balance), '0'}
end

-- Step 4: 原子提交写入
local tpmMember = reqId .. ':' .. tostring(estTokens)
redis.call('ZADD', KEYS[4], nowMs, reqId)
redis.call('EXPIRE', KEYS[4], zsetTtlSec)
redis.call('ZADD', KEYS[5], nowMs, tpmMember)
redis.call('EXPIRE', KEYS[5], zsetTtlSec)
redis.call('ZADD', KEYS[6], nowMs, reqId)
redis.call('EXPIRE', KEYS[6], zsetTtlSec)
redis.call('ZADD', KEYS[7], nowMs, tpmMember)
redis.call('EXPIRE', KEYS[7], zsetTtlSec)

local remaining = redis.call('DECRBY', KEYS[1], reservedMicros)
redis.call('HSET', KEYS[2],
  'reservedMicros', tostring(reservedMicros),
  'createdAt', tostring(nowMs),
  'snapshot', snapshotJson
)
redis.call('EXPIRE', KEYS[2], 300)
redis.call('ZADD', KEYS[3], expireAtMs, reqId)

return {'OK', tostring(remaining), '0'}
`

/**
 * 结算/释放预扣单原子脚本（两道幂等闸门中的 Redis 二次闸门）
 * 仅当 reserve:{t:id}:{reqId} 仍然存在时，才退/扣差额并删除预扣单，防崩溃重放重复退钱！
 *
 * KEYS (3 个，全部同槽 {t:<tenantId>}):
 *   1: quota:{t:id}
 *   2: reserve:{t:id}:{reqId}
 *   3: reserve:pending:{t:id}
 *
 * ARGV (2 个):
 *   1: reqId
 *   2: actualMicros (释放/退款时传 0)
 *
 * 返回：[applied (1|0), deltaMicros, newBalance]
 */
export const SETTLE_RESERVE_LUA = `
local reqId = ARGV[1]
local actualMicros = tonumber(ARGV[2])

local reservedStr = redis.call('HGET', KEYS[2], 'reservedMicros')
if not reservedStr then
  -- 预扣单已不存在（已结算或已释放），幂等跳过，绝不重复退钱
  return {'0', '0', '0'}
end

local reservedMicros = tonumber(reservedStr)
local delta = reservedMicros - actualMicros

redis.call('DEL', KEYS[2])
redis.call('ZREM', KEYS[3], reqId)

local newBalance = 0
if redis.call('EXISTS', KEYS[1]) == 1 then
  newBalance = redis.call('INCRBY', KEYS[1], delta)
end

return {'1', tostring(delta), tostring(newBalance)}
`

/**
 * 分布式锁安全释放脚本：校验 ownerToken 一致才 DEL，防止锁过期后误删别人持有的锁
 *
 * KEYS[1]: lockKey
 * ARGV[1]: ownerToken
 */
export const RELEASE_LOCK_LUA = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
else
  return 0
end
`
