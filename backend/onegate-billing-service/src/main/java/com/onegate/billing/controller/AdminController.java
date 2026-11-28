package com.onegate.billing.controller;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.onegate.billing.entity.ModelChannel;
import com.onegate.billing.entity.TenantAccount;
import com.onegate.billing.entity.TokenLedger;
import com.onegate.billing.mapper.ModelChannelMapper;
import com.onegate.billing.mapper.TenantAccountMapper;
import com.onegate.billing.mapper.TokenLedgerMapper;
import com.onegate.common.constant.RabbitMqConstants;
import com.onegate.common.constant.RedisKeyConstants;
import com.onegate.common.dto.PreFreezeRequest;
import com.onegate.common.dto.PreFreezeResult;
import com.onegate.common.dto.TimeoutCheckMessage;
import com.onegate.common.api.QuotaBillingRpcService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.*;

/**
 * OneGate 账本管控与对账控制台 RESTful API：
 * 1. 黄金对账接口 (核对账实守恒等式)
 * 2. 租户配额初始化/一键重置 (用于压测前环境快速就绪)
 * 3. 悬挂死账演练接口 (测试 5min / 短秒级 TTL 死信自动回滚)
 * 4. Token 流水明细查询
 * 5. 模型渠道权重与启停管控
 */
@RestController
@RequestMapping("/admin")
@CrossOrigin(origins = "*")
@Slf4j
@RequiredArgsConstructor
public class AdminController {

    private final TenantAccountMapper tenantAccountMapper;
    private final TokenLedgerMapper tokenLedgerMapper;
    private final ModelChannelMapper modelChannelMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final QuotaBillingRpcService quotaBillingRpcService;
    private final RabbitTemplate rabbitTemplate;

    /**
     * 黄金对账接口：核对公式 init_quota == redis_avail + redis_frozen + SUM(settled_actual_tokens)
     */
    @GetMapping("/reconcile/{tenantId}")
    public ResponseEntity<?> reconcile(@PathVariable("tenantId") String tenantId) {
        TenantAccount account = tenantAccountMapper.selectOne(
                new LambdaQueryWrapper<TenantAccount>().eq(TenantAccount::getTenantId, tenantId)
        );
        if (account == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("success", false, "message", "租户不存在: " + tenantId));
        }

        String availStr = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(tenantId));
        String frozenStr = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(tenantId));

        long redisAvail = availStr != null ? Long.parseLong(availStr) : account.getAvailQuota();
        long redisFrozen = frozenStr != null ? Long.parseLong(frozenStr) : account.getFrozenQuota();
        long settledActualTokens = tokenLedgerMapper.sumSettledActualTokens(tenantId);
        long initQuota = account.getInitQuota();

        long totalCalculated = redisAvail + redisFrozen + settledActualTokens;
        long diffTokens = initQuota - totalCalculated;
        boolean balanced = (diffTokens == 0);

        Long ledgerCount = tokenLedgerMapper.selectCount(
                new LambdaQueryWrapper<TokenLedger>().eq(TokenLedger::getTenantId, tenantId)
        );

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("tenantId", tenantId);
        resp.put("initQuota", initQuota);
        resp.put("redisAvail", redisAvail);
        resp.put("redisFrozen", redisFrozen);
        resp.put("settledActualTokens", settledActualTokens);
        resp.put("totalCalculated", totalCalculated);
        resp.put("diffTokens", diffTokens);
        resp.put("balanced", balanced);
        resp.put("ledgerCount", ledgerCount != null ? ledgerCount : 0);
        resp.put("mysqlUsedQuota", account.getUsedQuota());
        resp.put("mysqlAvailQuota", account.getAvailQuota());
        resp.put("mysqlFrozenQuota", account.getFrozenQuota());
        resp.put("formula", String.format("initQuota(%d) == redisAvail(%d) + redisFrozen(%d) + sumActual(%d) => diff=%d",
                initQuota, redisAvail, redisFrozen, settledActualTokens, diffTokens));

        return ResponseEntity.ok(resp);
    }

    /**
     * 一键重置租户配额与清理测试流水 (用于每次压测或演示前恢复干净的基准状态)
     */
    public ResponseEntity<?> resetQuota(String tenantId, Long quota, Map<String, Object> body) {
        return resetQuota(tenantId, quota, null, body);
    }

    @PostMapping("/tenant/reset-quota")
    public ResponseEntity<?> resetQuota(
            @RequestParam(value = "tenantId", defaultValue = "tenant_001") String tenantId,
            @RequestParam(value = "quota", defaultValue = "10000") Long quota,
            @RequestParam(value = "rpmLimit", required = false) Integer rpmLimit,
            @RequestBody(required = false) Map<String, Object> body) {
        if (body != null) {
            if (body.get("tenantId") != null) {
                tenantId = body.get("tenantId").toString();
            }
            if (body.get("quota") != null) {
                quota = Long.parseLong(body.get("quota").toString());
            }
            if (body.get("rpmLimit") != null) {
                rpmLimit = Integer.parseInt(body.get("rpmLimit").toString());
            }
        }

        // 1. 更新 MySQL 账户表
        TenantAccount account = tenantAccountMapper.selectOne(
                new LambdaQueryWrapper<TenantAccount>().eq(TenantAccount::getTenantId, tenantId)
        );
        if (account != null) {
            account.setInitQuota(quota);
            account.setAvailQuota(quota);
            account.setFrozenQuota(0L);
            account.setUsedQuota(0L);
            account.setStatus(1);
            if (rpmLimit != null) {
                account.setRpmLimit(rpmLimit);
            }
            account.setUpdatedAt(LocalDateTime.now());
            tenantAccountMapper.updateById(account);
        }

        // 2. 清空该租户的历史测试流水
        tokenLedgerMapper.delete(
                new LambdaQueryWrapper<TokenLedger>().eq(TokenLedger::getTenantId, tenantId)
        );

        // 3. 重置 Redis 缓存
        stringRedisTemplate.opsForValue().set(RedisKeyConstants.getAvailKey(tenantId), String.valueOf(quota));
        stringRedisTemplate.opsForValue().set(RedisKeyConstants.getFrozenKey(tenantId), "0");

        // 4. 清理当前及前后 1 分钟的 RPM 限流计数器
        long epochMin = System.currentTimeMillis() / 60000;
        stringRedisTemplate.delete(RedisKeyConstants.getRpmKey(tenantId, epochMin));
        stringRedisTemplate.delete(RedisKeyConstants.getRpmKey(tenantId, epochMin - 1));
        stringRedisTemplate.delete(RedisKeyConstants.getRpmKey(tenantId, epochMin + 1));

        log.info("[AdminController] 租户配额重置成功: tenantId={}, quota={}", tenantId, quota);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("success", true);
        result.put("tenantId", tenantId);
        result.put("quota", quota);
        result.put("message", "租户配额与流水重置就绪");
        return ResponseEntity.ok(result);
    }

    /**
     * 死信回滚演练接口：模拟只预冻结不结算的悬挂请求
     * 支持传入 ttlSeconds (例如 3 或 5 秒)，用于演示秒级超时 DLX 自动回滚
     */
    @PostMapping("/test/freeze-only")
    public ResponseEntity<?> freezeOnly(
            @RequestParam(value = "tenantId", defaultValue = "tenant_001") String tenantId,
            @RequestParam(value = "freezeTokens", defaultValue = "500") Integer freezeTokens,
            @RequestParam(value = "ttlSeconds", required = false) Integer ttlSeconds,
            @RequestBody(required = false) Map<String, Object> body) {
        if (body != null) {
            if (body.get("tenantId") != null) {
                tenantId = body.get("tenantId").toString();
            }
            if (body.get("freezeTokens") != null) {
                freezeTokens = Integer.parseInt(body.get("freezeTokens").toString());
            }
            if (body.get("ttlSeconds") != null) {
                ttlSeconds = Integer.parseInt(body.get("ttlSeconds").toString());
            }
        }

        String reqId = "test_hang_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        PreFreezeRequest request = PreFreezeRequest.builder()
                .reqId(reqId)
                .tenantId(tenantId)
                .freezeTokens(freezeTokens)
                .build();

        PreFreezeResult result = quotaBillingRpcService.preFreezeQuota(request);
        if (!result.isSuccess()) {
            return ResponseEntity.badRequest().body(Map.of(
                    "success", false,
                    "reqId", reqId,
                    "code", result.getCode(),
                    "message", result.getMessage()
            ));
        }

        // 若指定了秒级短 TTL (例如 2 秒)，发送到测试专用延迟队列，秒级进入 DLX 自动回滚
        if (ttlSeconds != null && ttlSeconds > 0 && rabbitTemplate != null) {
            TimeoutCheckMessage msg = TimeoutCheckMessage.builder()
                    .reqId(reqId)
                    .tenantId(tenantId)
                    .freezeTokens(freezeTokens)
                    .timestamp(System.currentTimeMillis())
                    .build();
            rabbitTemplate.convertAndSend(
                    RabbitMqConstants.BILLING_EXCHANGE,
                    RabbitMqConstants.TEST_DELAY_ROUTING_KEY,
                    msg
            );
        }

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("success", true);
        resp.put("reqId", reqId);
        resp.put("tenantId", tenantId);
        resp.put("freezeTokens", freezeTokens);
        resp.put("ttlSeconds", ttlSeconds != null ? ttlSeconds : 300);
        resp.put("message", "预冻结成功，单据已挂起。若不发起结算，将在 TTL 到期后自动进入 DLX 死信回滚");
        return ResponseEntity.ok(resp);
    }

    /**
     * 查询计费流水明细
     */
    @GetMapping("/ledger/list")
    public ResponseEntity<?> listLedgers(
            @RequestParam(value = "tenantId", required = false) String tenantId,
            @RequestParam(value = "limit", defaultValue = "50") Integer limit) {
        LambdaQueryWrapper<TokenLedger> wrapper = new LambdaQueryWrapper<>();
        if (StringUtils.hasText(tenantId)) {
            wrapper.eq(TokenLedger::getTenantId, tenantId);
        }
        wrapper.orderByDesc(TokenLedger::getId);
        wrapper.last("LIMIT " + Math.min(Math.max(limit, 1), 200));

        List<TokenLedger> list = tokenLedgerMapper.selectList(wrapper);
        return ResponseEntity.ok(list);
    }

    /**
     * 动态调整模型渠道权重与启停状态
     */
    @PostMapping("/channel/weight")
    public ResponseEntity<?> updateChannelWeight(
            @RequestParam(value = "channelCode", required = false) String channelCode,
            @RequestParam(value = "weight", required = false) Integer weight,
            @RequestParam(value = "status", required = false) Integer status,
            @RequestBody(required = false) Map<String, Object> body) {
        if (body != null) {
            if (body.get("channelCode") != null) {
                channelCode = body.get("channelCode").toString();
            }
            if (body.get("weight") != null) {
                weight = Integer.parseInt(body.get("weight").toString());
            }
            if (body.get("status") != null) {
                status = Integer.parseInt(body.get("status").toString());
            }
        }

        if (!StringUtils.hasText(channelCode)) {
            return ResponseEntity.badRequest().body(Map.of("success", false, "message", "channelCode 不能为空"));
        }

        ModelChannel channel = modelChannelMapper.selectOne(
                new LambdaQueryWrapper<ModelChannel>().eq(ModelChannel::getChannelCode, channelCode)
        );
        if (channel == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("success", false, "message", "渠道不存在: " + channelCode));
        }

        if (weight != null) {
            channel.setWeight(weight);
        }
        if (status != null) {
            channel.setStatus(status);
        }
        modelChannelMapper.updateById(channel);

        return ResponseEntity.ok(Map.of(
                "success", true,
                "channelCode", channel.getChannelCode(),
                "modelName", channel.getModelName(),
                "weight", channel.getWeight(),
                "status", channel.getStatus()
        ));
    }

    /**
     * 查询渠道列表
     */
    @GetMapping("/channel/list")
    public ResponseEntity<?> listChannels() {
        List<ModelChannel> channels = modelChannelMapper.selectList(
                new LambdaQueryWrapper<ModelChannel>().orderByDesc(ModelChannel::getWeight)
        );
        return ResponseEntity.ok(channels);
    }

    /**
     * 查询租户账户详情
     */
    @GetMapping("/tenant/account/{tenantId}")
    public ResponseEntity<?> getTenantAccount(@PathVariable("tenantId") String tenantId) {
        return ResponseEntity.ok(quotaBillingRpcService.getTenantAccount(tenantId));
    }
}
