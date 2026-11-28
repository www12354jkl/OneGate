package com.onegate.billing.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.onegate.billing.entity.ModelChannel;
import com.onegate.billing.entity.TenantAccount;
import com.onegate.billing.mapper.ModelChannelMapper;
import com.onegate.billing.mapper.TenantAccountMapper;
import com.onegate.common.api.QuotaBillingRpcService;
import com.onegate.common.constant.RabbitMqConstants;
import com.onegate.common.constant.RedisKeyConstants;
import com.onegate.common.dto.ModelChannelDTO;
import com.onegate.common.dto.PreFreezeRequest;
import com.onegate.common.dto.PreFreezeResult;
import com.onegate.common.dto.RollbackQuotaRequest;
import com.onegate.common.dto.RollbackQuotaResponse;
import com.onegate.common.dto.SettleQuotaRequest;
import com.onegate.common.dto.SettleQuotaResponse;
import com.onegate.common.dto.TenantAccountDTO;
import com.onegate.common.dto.TenantAuthDTO;
import com.onegate.common.dto.TimeoutCheckMessage;
import lombok.extern.slf4j.Slf4j;
import org.apache.dubbo.config.annotation.DubboService;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 配额计费核心 RPC 服务实现类
 */
@Slf4j
@Service
@DubboService
public class QuotaBillingRpcServiceImpl implements QuotaBillingRpcService {

    private final StringRedisTemplate stringRedisTemplate;
    private final DefaultRedisScript<Long> preFreezeScript;
    private final DefaultRedisScript<Long> settleQuotaScript;
    private final DefaultRedisScript<Long> rollbackQuotaScript;
    private final TenantAccountMapper tenantAccountMapper;
    private final ModelChannelMapper modelChannelMapper;
    private final RabbitTemplate rabbitTemplate;

    public QuotaBillingRpcServiceImpl(
            StringRedisTemplate stringRedisTemplate,
            @Qualifier("preFreezeScript") DefaultRedisScript<Long> preFreezeScript,
            @Qualifier("settleQuotaScript") DefaultRedisScript<Long> settleQuotaScript,
            @Qualifier("rollbackQuotaScript") DefaultRedisScript<Long> rollbackQuotaScript,
            TenantAccountMapper tenantAccountMapper,
            ModelChannelMapper modelChannelMapper,
            RabbitTemplate rabbitTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.preFreezeScript = preFreezeScript;
        this.settleQuotaScript = settleQuotaScript;
        this.rollbackQuotaScript = rollbackQuotaScript;
        this.tenantAccountMapper = tenantAccountMapper;
        this.modelChannelMapper = modelChannelMapper;
        this.rabbitTemplate = rabbitTemplate;
    }

    @Override
    public PreFreezeResult preFreezeQuota(PreFreezeRequest request) {
        String reqId = request.getReqId();
        String tenantId = request.getTenantId();
        Integer freezeTokens = request.getFreezeTokens();
        if (freezeTokens == null || freezeTokens <= 0) {
            freezeTokens = 500; // 默认防守上限
        }

        // 1. 缓存预热与冷启动兜底：确保 Redis 可用与冻结键已从 MySQL 载入
        ensureTenantQuotaWarmUp(tenantId);

        // 2. 确定 RPM 限流阈值
        int rpmLimit = request.getRpmLimit() != null && request.getRpmLimit() > 0
                ? request.getRpmLimit()
                : getTenantRpmLimit(tenantId);

        long epochMin = System.currentTimeMillis() / 60000;

        List<String> keys = Arrays.asList(
                RedisKeyConstants.getAvailKey(tenantId),
                RedisKeyConstants.getFrozenKey(tenantId),
                RedisKeyConstants.getReqRecordKey(reqId),
                RedisKeyConstants.getRpmKey(tenantId, epochMin)
        );

        Long result = stringRedisTemplate.execute(
                preFreezeScript,
                keys,
                String.valueOf(freezeTokens),
                String.valueOf(rpmLimit), 
                tenantId
        );

        if (result == null) {
            log.error("[preFreezeQuota] Redis Lua 执行返回空, reqId: {}, tenantId: {}", reqId, tenantId);
            return PreFreezeResult.fail(-99, "Redis 预冻结异常", reqId);
        }

        if (result == 1) {
            log.info("[preFreezeQuota] 预冻结成功! reqId: {}, tenantId: {}, freezeTokens: {}", reqId, tenantId, freezeTokens);
            // 发送 5 分钟 TTL 延迟检查消息至 RabbitMQ 延迟队列
            sendTimeoutDelayMessage(reqId, tenantId, freezeTokens);
            return PreFreezeResult.success(reqId);
        } else if (result == 0) {
            log.warn("[preFreezeQuota] 幂等拦截：该请求已存在, reqId: {}", reqId);
            return PreFreezeResult.duplicate(reqId);
        } else if (result == -1) {
            log.warn("[preFreezeQuota] 触发 RPM 请求频次限制! tenantId: {}, rpmLimit: {}", tenantId, rpmLimit);
            return PreFreezeResult.rateLimit(reqId);
        } else if (result == -2) {
            log.warn("[preFreezeQuota] 租户可用配额不足! tenantId: {}, freezeTokens: {}", tenantId, freezeTokens);
            return PreFreezeResult.insufficientQuota(reqId);
        } else {
            return PreFreezeResult.fail(result.intValue(), "未知状态码: " + result, reqId);
        }
    }

    @Override
    public TenantAuthDTO getTenantByApiKey(String apiKey) {
        if (apiKey == null || apiKey.trim().isEmpty()) {
            return null;
        }
        TenantAccount account = tenantAccountMapper.selectOne(
                new LambdaQueryWrapper<TenantAccount>()
                        .eq(TenantAccount::getApiKey, apiKey.trim())
        );
        if (account == null) {
            return null;
        }
        return TenantAuthDTO.builder()
                .tenantId(account.getTenantId())
                .apiKey(account.getApiKey())
                .status(account.getStatus())
                .rpmLimit(account.getRpmLimit())
                .build();
    }

    @Override
    public List<ModelChannelDTO> listActiveChannels(String modelName) {
        LambdaQueryWrapper<ModelChannel> wrapper = new LambdaQueryWrapper<ModelChannel>()
                .eq(ModelChannel::getStatus, 1);
        if (modelName != null && !modelName.trim().isEmpty()) {
            wrapper.eq(ModelChannel::getModelName, modelName.trim());
        }
        wrapper.orderByDesc(ModelChannel::getWeight);

        List<ModelChannel> channels = modelChannelMapper.selectList(wrapper);
        if (channels == null || channels.isEmpty()) {
            return Collections.emptyList();
        }
        return channels.stream().map(ch -> ModelChannelDTO.builder()
                .id(ch.getId())
                .channelCode(ch.getChannelCode())
                .modelName(ch.getModelName())
                .baseUrl(ch.getBaseUrl())
                .maskedKey(ch.getMaskedKey())
                .weight(ch.getWeight())
                .status(ch.getStatus())
                .build()
        ).collect(Collectors.toList());
    }

    @Override
    public SettleQuotaResponse settleQuota(SettleQuotaRequest request) {
        String reqId = request.getReqId();
        String tenantId = request.getTenantId();
        int actualTokens = request.getActualTokens() != null ? request.getActualTokens() : 0;

        List<String> keys = Arrays.asList(
                RedisKeyConstants.getAvailKey(tenantId),
                RedisKeyConstants.getFrozenKey(tenantId),
                RedisKeyConstants.getReqRecordKey(reqId)
        );

        Long refund = stringRedisTemplate.execute(
                settleQuotaScript,
                keys,
                String.valueOf(actualTokens)
        );

        if (refund == null || refund < 0) {
            log.info("[settleQuota] 请求无需结算或已终态幂等忽略, reqId: {}, refund: {}", reqId, refund);
            return SettleQuotaResponse.ignored(reqId, "单据不存在或已非冻结态，幂等忽略");
        }

        log.info("[settleQuota] 结算成功! reqId: {}, actualTokens: {}, refundTokens: {}", reqId, actualTokens, refund);
        return SettleQuotaResponse.success(reqId, refund.intValue());
    }

    @Override
    public RollbackQuotaResponse rollbackQuota(RollbackQuotaRequest request) {
        String reqId = request.getReqId();
        String tenantId = request.getTenantId();

        List<String> keys = Arrays.asList(
                RedisKeyConstants.getAvailKey(tenantId),
                RedisKeyConstants.getFrozenKey(tenantId),
                RedisKeyConstants.getReqRecordKey(reqId)
        );

        Long rollback = stringRedisTemplate.execute(
                rollbackQuotaScript,
                keys
        );

        if (rollback == null || rollback <= 0) {
            log.info("[rollbackQuota] 单据无需回滚或已终态幂等忽略, reqId: {}, rollback: {}", reqId, rollback);
            return RollbackQuotaResponse.ignored(reqId, "单据已结算或已回滚，幂等忽略");
        }

        log.info("[rollbackQuota] 回滚成功! reqId: {}, 全额退回冻结配额: {}", reqId, rollback);
        return RollbackQuotaResponse.success(reqId, rollback.intValue());
    }

    @Override
    public TenantAccountDTO getTenantAccount(String tenantId) {
        TenantAccount account = tenantAccountMapper.selectOne(
                new LambdaQueryWrapper<TenantAccount>()
                        .eq(TenantAccount::getTenantId, tenantId)
        );
        if (account == null) {
            return null;
        }

        // 读取实时 Redis 余额
        String availStr = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(tenantId));
        String frozenStr = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(tenantId));

        Long realAvail = availStr != null ? Long.parseLong(availStr) : account.getAvailQuota();
        Long realFrozen = frozenStr != null ? Long.parseLong(frozenStr) : account.getFrozenQuota();

        return TenantAccountDTO.builder()
                .id(account.getId())
                .tenantId(account.getTenantId())
                .apiKey(account.getApiKey())
                .initQuota(account.getInitQuota())
                .availQuota(realAvail)
                .frozenQuota(realFrozen)
                .usedQuota(account.getUsedQuota())
                .rpmLimit(account.getRpmLimit())
                .status(account.getStatus())
                .updatedAt(account.getUpdatedAt())
                .build();
    }

    /**
     * 确保租户配额已在 Redis 中预热
     */
    private void ensureTenantQuotaWarmUp(String tenantId) {
        String availKey = RedisKeyConstants.getAvailKey(tenantId);
        String frozenKey = RedisKeyConstants.getFrozenKey(tenantId);

        if (Boolean.FALSE.equals(stringRedisTemplate.hasKey(availKey))) {
            TenantAccount account = tenantAccountMapper.selectOne(
                    new LambdaQueryWrapper<TenantAccount>()
                            .eq(TenantAccount::getTenantId, tenantId)
            );
            if (account != null) {
                stringRedisTemplate.opsForValue().setIfAbsent(availKey, String.valueOf(account.getAvailQuota()));
                stringRedisTemplate.opsForValue().setIfAbsent(frozenKey, String.valueOf(account.getFrozenQuota()));
            }
        }
    }

    private int getTenantRpmLimit(String tenantId) {
        TenantAccount account = tenantAccountMapper.selectOne(
                new LambdaQueryWrapper<TenantAccount>()
                        .eq(TenantAccount::getTenantId, tenantId)
        );
        return account != null && account.getRpmLimit() != null ? account.getRpmLimit() : 60;
    }

    private void sendTimeoutDelayMessage(String reqId, String tenantId, Integer freezeTokens) {
        if (rabbitTemplate != null) {
            try {
                TimeoutCheckMessage msg = TimeoutCheckMessage.builder()
                        .reqId(reqId)
                        .tenantId(tenantId)
                        .freezeTokens(freezeTokens)
                        .timestamp(System.currentTimeMillis())
                        .build();
                rabbitTemplate.convertAndSend(
                        RabbitMqConstants.BILLING_EXCHANGE,
                        RabbitMqConstants.TIMEOUT_DELAY_ROUTING_KEY,
                        msg
                );
            } catch (Exception e) {
                log.warn("[sendTimeoutDelayMessage] 投递 5min 延迟消息失败 (MQ可能未初始化路由，将在Stage 3激活): {}", e.getMessage());
            }
        }
    }
}
