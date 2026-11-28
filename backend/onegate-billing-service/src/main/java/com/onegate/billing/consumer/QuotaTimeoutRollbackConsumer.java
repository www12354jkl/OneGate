package com.onegate.billing.consumer;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.onegate.billing.entity.TokenLedger;
import com.onegate.billing.mapper.TokenLedgerMapper;
import com.onegate.common.constant.RabbitMqConstants;
import com.onegate.common.dto.RollbackQuotaRequest;
import com.onegate.common.dto.RollbackQuotaResponse;
import com.onegate.common.dto.TimeoutCheckMessage;
import com.onegate.common.enums.QuotaLedgerState;
import com.onegate.common.api.QuotaBillingRpcService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * RabbitMQ 死信超时回滚消费者：
 * 消费从 5 分钟 TTL 延迟队列超时转入 DLX 的悬挂单据消息。
 * 1. 调用 rollback_quota.lua 核查状态，若仍为 FROZEN 则原子释放冻结并退回可用额度
 * 2. 若已为 SETTLED 则幂等忽略
 * 3. 将单据以 ROLLED_BACK 终态落库/更新至 ai_token_ledger
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class QuotaTimeoutRollbackConsumer {

    private final QuotaBillingRpcService quotaBillingRpcService;
    private final TokenLedgerMapper tokenLedgerMapper;

    @RabbitListener(queues = RabbitMqConstants.TIMEOUT_ROLLBACK_QUEUE)
    public void handleTimeoutRollback(TimeoutCheckMessage msg) {
        if (msg == null || msg.getReqId() == null || msg.getTenantId() == null) {
            log.warn("[QuotaTimeoutRollbackConsumer] 收到无效死信消息: {}", msg);
            return;
        }

        String reqId = msg.getReqId();
        String tenantId = msg.getTenantId();
        int freezeTokens = msg.getFreezeTokens() != null ? msg.getFreezeTokens() : 500;

        log.info("[QuotaTimeoutRollbackConsumer] 收到超时回滚死信消息: reqId={}, tenantId={}, freezeTokens={}",
                reqId, tenantId, freezeTokens);

        // 1. 调用 rollback_quota.lua 脚本执行 Redis 回滚
        RollbackQuotaRequest rollbackReq = RollbackQuotaRequest.builder()
                .reqId(reqId)
                .tenantId(tenantId)
                .build();
        RollbackQuotaResponse resp = quotaBillingRpcService.rollbackQuota(rollbackReq);

        if (resp == null || !resp.isRolledBack()) {
            log.info("[QuotaTimeoutRollbackConsumer] 单据已结算或已回滚，死信消息幂等忽略: reqId={}, resp={}", reqId, resp);
            return;
        }

        int rolledBackTokens = resp.getRollbackTokens() != null ? resp.getRollbackTokens() : freezeTokens;
        log.warn("[QuotaTimeoutRollbackConsumer] 悬挂单超时回滚成功! reqId={}, 成功释放并退还 Token: {}", reqId, rolledBackTokens);

        // 2. MySQL 流水状态更新/插入为 ROLLED_BACK
        try {
            TokenLedger ledger = TokenLedger.builder()
                    .reqId(reqId)
                    .tenantId(tenantId)
                    .modelName("unknown")
                    .channelCode("timeout-dlx")
                    .frozenTokens(freezeTokens)
                    .actualTokens(0)
                    .refundTokens(rolledBackTokens)
                    .status(QuotaLedgerState.ROLLED_BACK.name())
                    .createdAt(LocalDateTime.now())
                    .updatedAt(LocalDateTime.now())
                    .build();
            tokenLedgerMapper.insert(ledger);
        } catch (DuplicateKeyException e) {
            log.info("[QuotaTimeoutRollbackConsumer] 流水已存在，更新状态为 ROLLED_BACK: reqId={}", reqId);
            TokenLedger existing = tokenLedgerMapper.selectOne(
                    new LambdaQueryWrapper<TokenLedger>().eq(TokenLedger::getReqId, reqId)
            );
            if (existing != null && !QuotaLedgerState.SETTLED.name().equals(existing.getStatus())) {
                existing.setStatus(QuotaLedgerState.ROLLED_BACK.name());
                existing.setActualTokens(0);
                existing.setRefundTokens(rolledBackTokens);
                existing.setUpdatedAt(LocalDateTime.now());
                tokenLedgerMapper.updateById(existing);
            }
        }
    }
}
