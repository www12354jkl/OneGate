--[[
  ========================================================================
  OneGate 异常中断与 5 分钟死信超时回滚脚本 (rollback_quota.lua)
  入参说明:
    KEYS[1]: 租户可用余额 Key (onegate:quota:avail:{tenant_id})
    KEYS[2]: 租户冻结总额 Key (onegate:quota:frozen:{tenant_id})
    KEYS[3]: 请求状态凭证 Key (onegate:req:{req_id})

    无需传入回滚金额，直接从 reqKey 读取当时冻结的 frozen 数值，防止传错金额导致资金错乱。

  返回值契约:
    > 0: 回滚成功，返回全额释放并退回可用额度的 Token 数 (frozen_tokens)
      0: 请求已结算(SETTLED)或已回滚过(ROLLED_BACK)，正常空操作忽略
  ========================================================================
--]]

local availKey = KEYS[1]
local frozenKey = KEYS[2]
local reqKey = KEYS[3]

-- 1. 检查凭证是否存在
if redis.call('EXISTS', reqKey) == 0 then
    return 0
end

-- 2. 状态机核验：绝不回滚已结算的请求，亦不重复回滚
local status = redis.call('HGET', reqKey, 'status')
if status ~= 'FROZEN' then
    return 0
end

-- 3. 读取当初预冻结金额
local frozenTokens = tonumber(redis.call('HGET', reqKey, 'frozen'))
if not frozenTokens or frozenTokens <= 0 then
    redis.call('HSET', reqKey, 'status', 'ROLLED_BACK')
    return 0
end

-- 4. 全额释放冻结余额，全额补回可用额度 (防守性判断：避免低于 0)
local currentFrozen = tonumber(redis.call('GET', frozenKey) or '0')
if currentFrozen < frozenTokens then
    redis.call('SET', frozenKey, '0')
else
    redis.call('DECRBY', frozenKey, frozenTokens)
end
redis.call('INCRBY', availKey, frozenTokens)

-- 5. 状态机流转为终态 ROLLED_BACK
redis.call('HSET', reqKey,
    'status', 'ROLLED_BACK',
    'rollback', frozenTokens
)

return frozenTokens
