package com.onegate.billing.consumer;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.onegate.billing.entity.TokenLedger;
import com.onegate.billing.mapper.TenantAccountMapper;
import com.onegate.billing.mapper.TokenLedgerMapper;
import com.onegate.common.constant.RabbitMqConstants;
import com.onegate.common.constant.RedisKeyConstants;
import com.onegate.common.dto.SettleMessage;
import com.onegate.common.dto.SettleQuotaRequest;
import com.onegate.common.dto.SettleQuotaResponse;
import com.onegate.common.enums.QuotaLedgerState;
import com.onegate.common.api.QuotaBillingRpcService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

/**
 * RabbitMQ 异步多退少补结算消费者：
 * 1. 调用 settle_quota.lua 执行 Redis 状态推进与多退少补
 * 2. 插入 ai_token_ledger 流水表（基于 uk_req_id 唯一索引防重，支持 Redis 成功但 DB 瞬时异常后的重试补偿）
 * 3. 更新 ai_tenant_account 租户账户已用配额与可用配额
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class QuotaSettleConsumer {

    private final QuotaBillingRpcService quotaBillingRpcService;
    private final TokenLedgerMapper tokenLedgerMapper;
    private final TenantAccountMapper tenantAccountMapper;
    private final StringRedisTemplate stringRedisTemplate;

    @Transactional(rollbackFor = Exception.class)
    @RabbitListener(queues = RabbitMqConstants.SETTLE_QUEUE)
    public void handleSettleMessage(SettleMessage msg) {
        if (msg == null || msg.getReqId() == null || msg.getTenantId() == null) {
            log.warn("[QuotaSettleConsumer] 收到无效结算消息: {}", msg);
            return;
        }

        String reqId = msg.getReqId();
        String tenantId = msg.getTenantId();
        int actualTokens = msg.getActualTokens() != null ? msg.getActualTokens() : 0;
        int frozenTokens = msg.getFrozenTokens() != null ? msg.getFrozenTokens() : 500;

        log.info("[QuotaSettleConsumer] 开始异步结算: reqId={}, tenantId={}, frozenTokens={}, actualTokens={}",
                reqId, tenantId, frozenTokens, actualTokens);

        // 1. 调用 settle_quota.lua 脚本执行 Redis 配额核算与状态推进
        SettleQuotaRequest settleReq = SettleQuotaRequest.builder()
                .reqId(reqId)
                .tenantId(tenantId)
                .actualTokens(actualTokens)
                .build();
        SettleQuotaResponse settleResp = quotaBillingRpcService.settleQuota(settleReq);

        int refundTokens = Math.max(0, frozenTokens - actualTokens);

        // 若 Lua 返回非成功（例如 -1），需区分是「重复投递且已落库」还是「前次 Redis 成功但 DB 事务回滚后的重试补偿」
        if (settleResp == null || !settleResp.isSuccess()) {
            TokenLedger existingLedger = tokenLedgerMapper.selectOne(
                    new LambdaQueryWrapper<TokenLedger>().eq(TokenLedger::getReqId, reqId)
            );
            if (existingLedger != null && QuotaLedgerState.SETTLED.name().equals(existingLedger.getStatus())) {
                log.info("[QuotaSettleConsumer] 请求已完成 Redis 与 MySQL 结算，幂等忽略: reqId={}", reqId);
                return;
            }
            Object redisStatus = stringRedisTemplate.opsForHash()
                    .get(RedisKeyConstants.getReqRecordKey(reqId), "status");
            if (!QuotaLedgerState.SETTLED.name().equals(redisStatus)) {
                log.info("[QuotaSettleConsumer] 请求非待结算状态(redisStatus={})，幂等忽略: reqId={}", redisStatus, reqId);
                return;
            }
            Object redisRefund = stringRedisTemplate.opsForHash()
                    .get(RedisKeyConstants.getReqRecordKey(reqId), "refund");
            if (redisRefund != null) {
                refundTokens = Integer.parseInt(redisRefund.toString());
            }
            log.warn("[QuotaSettleConsumer] 检测到 Redis 已 SETTLED 但 MySQL 未落库，执行重试补偿持久化: reqId={}", reqId);
        } else if (settleResp.getRefundTokens() != null) {
            refundTokens = settleResp.getRefundTokens();
        }

        // 2. MySQL 持久化：基于 uk_req_id 插入 Token 唯一流水表，仅首次跃迁为 SETTLED 时扣减账户
        boolean shouldDeductAccount = false;
        try {
            TokenLedger ledger = TokenLedger.builder()
                    .reqId(reqId)
                    .tenantId(tenantId)
                    .modelName(msg.getModelName() != null ? msg.getModelName() : "unknown")
                    .channelCode(msg.getChannelCode() != null ? msg.getChannelCode() : "default")
                    .frozenTokens(frozenTokens)
                    .actualTokens(actualTokens)
                    .refundTokens(refundTokens)
                    .status(QuotaLedgerState.SETTLED.name())
                    .createdAt(LocalDateTime.now())
                    .updatedAt(LocalDateTime.now())
                    .build();
            tokenLedgerMapper.insert(ledger);
            shouldDeductAccount = true;
        } catch (DuplicateKeyException e) {
            log.warn("[QuotaSettleConsumer] 流水 uk_req_id 唯一索引命中，检查状态: reqId={}", reqId);
            TokenLedger existing = tokenLedgerMapper.selectOne(
                    new LambdaQueryWrapper<TokenLedger>().eq(TokenLedger::getReqId, reqId)
            );
            if (existing != null && !QuotaLedgerState.SETTLED.name().equals(existing.getStatus())) {
                existing.setStatus(QuotaLedgerState.SETTLED.name());
                existing.setActualTokens(actualTokens);
                existing.setRefundTokens(refundTokens);
                existing.setUpdatedAt(LocalDateTime.now());
                tokenLedgerMapper.updateById(existing);
                shouldDeductAccount = true;
            }
        }

        // 3. MySQL 持久化：仅当流水首次变为 SETTLED 时扣减租户账户可用额度并累加实耗
        if (shouldDeductAccount) {
            tenantAccountMapper.deductSettledQuota(tenantId, actualTokens);
            log.info("[QuotaSettleConsumer] 异步结算完成! reqId={}, actualTokens={}, refundTokens={}",
                    reqId, actualTokens, refundTokens);
        } else {
            log.info("[QuotaSettleConsumer] 流水已处于 SETTLED 终态，跳过账户重复扣减: reqId={}", reqId);
        }
    }
}
