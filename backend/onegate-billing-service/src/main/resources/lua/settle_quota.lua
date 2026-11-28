--[[
  ========================================================================
  OneGate 多退少补异步结算脚本 (settle_quota.lua)
  入参说明:
    KEYS[1]: 租户可用余额 Key (onegate:quota:avail:{tenant_id})
    KEYS[2]: 租户冻结总额 Key (onegate:quota:frozen:{tenant_id})
    KEYS[3]: 请求状态凭证 Key (onegate:req:{req_id})

    ARGV[1]: 上游模型实际消耗 Token 数 (actual_tokens)

  返回值契约:
    >= 0: 结算成功，返回退还差额 Token 数 (frozen_tokens - actual_tokens)
      -1: req_id 不存在或已被结算/回滚 (终态幂等忽略)
  ========================================================================
--]]

local availKey = KEYS[1]
local frozenKey = KEYS[2]
local reqKey = KEYS[3]

local actualTokens = tonumber(ARGV[1])

-- 1. 检查请求凭证是否存在
if redis.call('EXISTS', reqKey) == 0 then
    return -1
end

-- 2. 状态机核验：必须且仅能从 FROZEN 推进到 SETTLED
local status = redis.call('HGET', reqKey, 'status')
if status ~= 'FROZEN' then
    -- 该请求已经 SETTLED 或已 ROLLED_BACK，直接幂等忽略
    return -1
end

-- 3. 读取当初预冻结金额
local frozenTokens = tonumber(redis.call('HGET', reqKey, 'frozen'))
if not frozenTokens then
    frozenTokens = 0
end

-- 4. 计算多退少补差额 (退还额度 = 预冻结额度 - 实际消耗)
local refundTokens = frozenTokens - actualTokens
local overDeduct = 0
if refundTokens < 0 then
    -- 极端情况下实际消耗超过预估冻结上限，不退额度，从可用额度补扣差额并记录 over_deduct 供审计告警
    overDeduct = actualTokens - frozenTokens
    redis.call('DECRBY', availKey, overDeduct)
    refundTokens = 0
else
    -- 正常情况多退：将未用完差额补回可用额度
    redis.call('INCRBY', availKey, refundTokens)
end

-- 5. 释放全部冻结配额 (防守性判断：避免低于 0)
local currentFrozen = tonumber(redis.call('GET', frozenKey) or '0')
if currentFrozen < frozenTokens then
    redis.call('SET', frozenKey, '0')
else
    redis.call('DECRBY', frozenKey, frozenTokens)
end

-- 6. 状态机持久化为 SETTLED 终态并记录账单明细
redis.call('HSET', reqKey,
    'status', 'SETTLED',
    'actual', actualTokens,
    'refund', refundTokens,
    'over_deduct', overDeduct
)

return refundTokens
