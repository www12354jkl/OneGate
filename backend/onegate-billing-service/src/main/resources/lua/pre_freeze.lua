--[[
  ========================================================================
  OneGate 核心原子预冻结脚本 (pre_freeze.lua)
  入参说明:
    KEYS[1]: 租户可用余额 Key (onegate:quota:avail:{tenant_id})
    KEYS[2]: 租户冻结总额 Key (onegate:quota:frozen:{tenant_id})
    KEYS[3]: 请求状态凭证 Key (onegate:req:{req_id})
    KEYS[4]: 租户自然分钟 RPM 计数 Key (onegate:rate:rpm:{tenant_id}:{epoch_min})

    ARGV[1]: 本次声明最大预冻结 Token 数 (freeze_tokens)
    ARGV[2]: 每分钟允许最大请求次数 (rpm_limit)
    ARGV[3]: 租户唯一标识 (tenant_id)

  返回值契约:
     1: 预冻结成功
     0: req_id 已存在 (幂等重入拦截)
    -1: 触发 RPM 限流 (不扣减任何配额)
    -2: 可用余额不足 (网关据此进入 5s 本地短路)
  ========================================================================
--]]

local availKey = KEYS[1]
local frozenKey = KEYS[2]
local reqKey = KEYS[3]
local rpmKey = KEYS[4]

local freezeTokens = tonumber(ARGV[1])
local rpmLimit = tonumber(ARGV[2])
local tenantId = ARGV[3]

-- 1. 检查 req_id 凭证是否已存在 (幂等拦截，防重放)
if redis.call('EXISTS', reqKey) == 1 then
    return 0
end

-- 2. 检查分钟级 RPM 计数器是否超限
local currentRpm = redis.call('GET', rpmKey)
if currentRpm and tonumber(currentRpm) >= rpmLimit then
    return -1
end

-- 3. 检查租户当前可用余额是否充足
local currentAvail = redis.call('GET', availKey)
if not currentAvail or tonumber(currentAvail) < freezeTokens then
    return -2
end

-- 4. 原子执行：累加 RPM 请求频次并设置 120 秒安全过期
redis.call('INCR', rpmKey)
local rpmTtl = redis.call('TTL', rpmKey)
if rpmTtl == -1 then
    redis.call('EXPIRE', rpmKey, 120)
end

-- 5. 原子扣减可用余额、增加冻结余额
redis.call('DECRBY', availKey, freezeTokens)
redis.call('INCRBY', frozenKey, freezeTokens)

-- 6. 写入单次请求状态凭证 Hash
redis.call('HSET', reqKey,
    'status', 'FROZEN',
    'frozen', freezeTokens,
    'tenant_id', tenantId,
    'actual', 0,
    'refund', 0
)
redis.call('EXPIRE', reqKey, 86400) -- 24 小时自动过期防冗余

return 1
