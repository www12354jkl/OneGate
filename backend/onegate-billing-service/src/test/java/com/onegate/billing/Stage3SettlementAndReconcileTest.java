package com.onegate.billing;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.onegate.billing.consumer.QuotaSettleConsumer;
import com.onegate.billing.consumer.QuotaTimeoutRollbackConsumer;
import com.onegate.billing.controller.AdminController;
import com.onegate.billing.entity.ModelChannel;
import com.onegate.billing.entity.TenantAccount;
import com.onegate.billing.entity.TokenLedger;
import com.onegate.billing.mapper.ModelChannelMapper;
import com.onegate.billing.mapper.TenantAccountMapper;
import com.onegate.billing.mapper.TokenLedgerMapper;
import com.onegate.common.enums.QuotaLedgerState;
import com.onegate.common.constant.RabbitMqConstants;
import com.onegate.common.constant.RedisKeyConstants;
import com.onegate.common.dto.*;
import com.onegate.common.api.QuotaBillingRpcService;
import org.junit.jupiter.api.*;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.ResponseEntity;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class Stage3SettlementAndReconcileTest {

    @Autowired
    private QuotaBillingRpcService quotaBillingRpcService;

    @Autowired
    private QuotaSettleConsumer quotaSettleConsumer;

    @Autowired
    private QuotaTimeoutRollbackConsumer quotaTimeoutRollbackConsumer;

    @Autowired
    private AdminController adminController;

    @Autowired
    private TenantAccountMapper tenantAccountMapper;

    @Autowired
    private TokenLedgerMapper tokenLedgerMapper;

    @Autowired
    private ModelChannelMapper modelChannelMapper;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Autowired(required = false)
    private RabbitTemplate rabbitTemplate;

    private static final String TENANT_ID = "tenant_stage3_test";
    private static final long INIT_QUOTA = 10000L;

    @BeforeEach
    public void setUp() {
        // 初始化或重置测试租户
        TenantAccount account = tenantAccountMapper.selectOne(
                new LambdaQueryWrapper<TenantAccount>().eq(TenantAccount::getTenantId, TENANT_ID)
        );
        if (account == null) {
            account = TenantAccount.builder()
                    .tenantId(TENANT_ID)
                    .apiKey("sk-stage3-test-key")
                    .initQuota(INIT_QUOTA)
                    .availQuota(INIT_QUOTA)
                    .frozenQuota(0L)
                    .usedQuota(0L)
                    .rpmLimit(100)
                    .status(1)
                    .createdAt(LocalDateTime.now())
                    .updatedAt(LocalDateTime.now())
                    .build();
            tenantAccountMapper.insert(account);
        } else {
            account.setInitQuota(INIT_QUOTA);
            account.setAvailQuota(INIT_QUOTA);
            account.setFrozenQuota(0L);
            account.setUsedQuota(0L);
            account.setStatus(1);
            tenantAccountMapper.updateById(account);
        }

        // 清空测试流水与 Redis 键
        tokenLedgerMapper.delete(new LambdaQueryWrapper<TokenLedger>().eq(TokenLedger::getTenantId, TENANT_ID));
        stringRedisTemplate.opsForValue().set(RedisKeyConstants.getAvailKey(TENANT_ID), String.valueOf(INIT_QUOTA));
        stringRedisTemplate.opsForValue().set(RedisKeyConstants.getFrozenKey(TENANT_ID), "0");
    }

    /**
     * 1. 测试异步多退少补结算流程与幂等拦截 (QuotaSettleConsumer)
     */
    @Test
    @Order(1)
    public void testAsyncSettleAndIdempotency() {
        String reqId = "req_settle_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        int freezeTokens = 500;
        int actualTokens = 180;
        int expectedRefund = freezeTokens - actualTokens; // 320

        // 步骤 1: 预冻结 500 Token
        PreFreezeResult freezeRes = quotaBillingRpcService.preFreezeQuota(PreFreezeRequest.builder()
                .reqId(reqId)
                .tenantId(TENANT_ID)
                .freezeTokens(freezeTokens)
                .build());
        assertTrue(freezeRes.isSuccess());

        String availAfterFreeze = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TENANT_ID));
        String frozenAfterFreeze = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(TENANT_ID));
        assertEquals("9500", availAfterFreeze);
        assertEquals("500", frozenAfterFreeze);

        // 步骤 2: 消费结算消息
        SettleMessage msg = SettleMessage.builder()
                .reqId(reqId)
                .tenantId(TENANT_ID)
                .frozenTokens(freezeTokens)
                .actualTokens(actualTokens)
                .modelName("deepseek-chat")
                .channelCode("deepseek_ch1")
                .timestamp(System.currentTimeMillis())
                .build();

        quotaSettleConsumer.handleSettleMessage(msg);

        // 步骤 3: 验证 Redis 状态
        String availAfterSettle = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TENANT_ID));
        String frozenAfterSettle = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(TENANT_ID));
        assertEquals("9820", availAfterSettle, "Redis 可用额度应退还 320，变为 9820");
        assertEquals("0", frozenAfterSettle, "Redis 冻结额度应清零");

        // 步骤 4: 验证 MySQL 流水表与租户表
        TokenLedger ledger = tokenLedgerMapper.selectOne(
                new LambdaQueryWrapper<TokenLedger>().eq(TokenLedger::getReqId, reqId)
        );
        assertNotNull(ledger);
        assertEquals(QuotaLedgerState.SETTLED.name(), ledger.getStatus());
        assertEquals(actualTokens, ledger.getActualTokens());
        assertEquals(expectedRefund, ledger.getRefundTokens());

        TenantAccount account = tenantAccountMapper.selectOne(
                new LambdaQueryWrapper<TenantAccount>().eq(TenantAccount::getTenantId, TENANT_ID)
        );
        assertNotNull(account);
        assertEquals(180L, account.getUsedQuota());
        assertEquals(9820L, account.getAvailQuota());

        // 步骤 5: 重复消费相同消息 (测试幂等性)
        quotaSettleConsumer.handleSettleMessage(msg);

        // 再次核对账户，不应二次扣减
        account = tenantAccountMapper.selectOne(
                new LambdaQueryWrapper<TenantAccount>().eq(TenantAccount::getTenantId, TENANT_ID)
        );
        assertEquals(180L, account.getUsedQuota(), "幂等消费后已用额度不得发生二次扣减");
        assertEquals(9820L, account.getAvailQuota(), "幂等消费后可用额度不得发生二次扣减");

        // 步骤 6: 验证黄金对账公式
        long sumActual = tokenLedgerMapper.sumSettledActualTokens(TENANT_ID);
        long redisAvail = Long.parseLong(stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TENANT_ID)));
        long redisFrozen = Long.parseLong(stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(TENANT_ID)));
        assertEquals(INIT_QUOTA, redisAvail + redisFrozen + sumActual, "黄金对账等式必须 100% 成立 (误差 0 Token)");
    }

    /**
     * 2. 测试超时悬挂单死信回滚流程 (QuotaTimeoutRollbackConsumer)
     */
    @Test
    @Order(2)
    public void testTimeoutRollbackAndIdempotency() {
        String reqId = "req_hang_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        int freezeTokens = 500;

        // 步骤 1: 预冻结 500 Token (模拟请求挂起)
        PreFreezeResult freezeRes = quotaBillingRpcService.preFreezeQuota(PreFreezeRequest.builder()
                .reqId(reqId)
                .tenantId(TENANT_ID)
                .freezeTokens(freezeTokens)
                .build());
        assertTrue(freezeRes.isSuccess());

        // 步骤 2: 模拟死信到期触发回滚消费
        TimeoutCheckMessage msg = TimeoutCheckMessage.builder()
                .reqId(reqId)
                .tenantId(TENANT_ID)
                .freezeTokens(freezeTokens)
                .timestamp(System.currentTimeMillis())
                .build();

        quotaTimeoutRollbackConsumer.handleTimeoutRollback(msg);

        // 步骤 3: 验证 Redis 状态 (全额退还)
        String availAfterRollback = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TENANT_ID));
        String frozenAfterRollback = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(TENANT_ID));
        assertEquals("10000", availAfterRollback, "Redis 可用额度应全额恢复为 10000");
        assertEquals("0", frozenAfterRollback, "Redis 冻结额度应清零");

        // 步骤 4: 验证 MySQL 流水表
        TokenLedger ledger = tokenLedgerMapper.selectOne(
                new LambdaQueryWrapper<TokenLedger>().eq(TokenLedger::getReqId, reqId)
        );
        assertNotNull(ledger);
        assertEquals(QuotaLedgerState.ROLLED_BACK.name(), ledger.getStatus());
        assertEquals(0, ledger.getActualTokens());
        assertEquals(freezeTokens, ledger.getRefundTokens());

        // 步骤 5: 验证已回滚单据不能再被结算 (终态幂等)
        SettleQuotaResponse settleResp = quotaBillingRpcService.settleQuota(SettleQuotaRequest.builder()
                .reqId(reqId)
                .tenantId(TENANT_ID)
                .actualTokens(200)
                .build());
        assertFalse(settleResp.isSuccess(), "已回滚单据绝不能被再次结算");

        // 步骤 6: 重复消费死信消息 (幂等安全)
        quotaTimeoutRollbackConsumer.handleTimeoutRollback(msg);
        assertEquals("10000", stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TENANT_ID)));

        // 黄金对账公式核对
        long sumActual = tokenLedgerMapper.sumSettledActualTokens(TENANT_ID);
        long redisAvail = Long.parseLong(stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TENANT_ID)));
        long redisFrozen = Long.parseLong(stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(TENANT_ID)));
        assertEquals(INIT_QUOTA, redisAvail + redisFrozen + sumActual, "黄金对账等式必须成立");
    }

    /**
     * 3. 测试 AdminController 对账接口、重置配额与渠道权重调整接口
     */
    @Test
    @Order(3)
    @SuppressWarnings("unchecked")
    public void testAdminControllerEndpoints() {
        // 1. 调用重置接口
        ResponseEntity<?> resetResp = adminController.resetQuota(TENANT_ID, 20000L, null);
        assertTrue(resetResp.getStatusCode().is2xxSuccessful());
        Map<String, Object> resetBody = (Map<String, Object>) resetResp.getBody();
        assertNotNull(resetBody);
        assertEquals(true, resetBody.get("success"));
        assertEquals(20000L, resetBody.get("quota"));

        // 2. 调用对账接口
        ResponseEntity<?> reconcileResp = adminController.reconcile(TENANT_ID);
        assertTrue(reconcileResp.getStatusCode().is2xxSuccessful());
        Map<String, Object> recBody = (Map<String, Object>) reconcileResp.getBody();
        assertNotNull(recBody);
        assertEquals(true, recBody.get("balanced"));
        assertEquals(0L, recBody.get("diffTokens"));
        assertEquals(20000L, recBody.get("initQuota"));
        assertEquals(20000L, recBody.get("redisAvail"));
        assertEquals(0L, recBody.get("redisFrozen"));

        // 3. 测试悬挂单测试接口 (/admin/test/freeze-only)
        ResponseEntity<?> freezeOnlyResp = adminController.freezeOnly(TENANT_ID, 600, 3, null);
        assertTrue(freezeOnlyResp.getStatusCode().is2xxSuccessful());
        Map<String, Object> freezeBody = (Map<String, Object>) freezeOnlyResp.getBody();
        assertNotNull(freezeBody);
        assertEquals(true, freezeBody.get("success"));
        assertEquals(600, freezeBody.get("freezeTokens"));

        // 此时已冻结 600，验证对账依然平衡 (avail 19400 + frozen 600 == 20000)
        ResponseEntity<?> reconcileAfterFreeze = adminController.reconcile(TENANT_ID);
        Map<String, Object> recAfterFreezeBody = (Map<String, Object>) reconcileAfterFreeze.getBody();
        assertNotNull(recAfterFreezeBody);
        assertEquals(true, recAfterFreezeBody.get("balanced"));
        assertEquals(0L, recAfterFreezeBody.get("diffTokens"));
        assertEquals(19400L, recAfterFreezeBody.get("redisAvail"));
        assertEquals(600L, recAfterFreezeBody.get("redisFrozen"));

        // 4. 测试渠道权重调整接口
        ResponseEntity<?> weightResp = adminController.updateChannelWeight("mock_ch1", 95, 1, null);
        assertTrue(weightResp.getStatusCode().is2xxSuccessful());
        ModelChannel channel = modelChannelMapper.selectOne(
                new LambdaQueryWrapper<ModelChannel>().eq(ModelChannel::getChannelCode, "mock_ch1")
        );
        assertNotNull(channel);
        assertEquals(95, channel.getWeight());

        // 5. 测试流水列表查询接口
        ResponseEntity<?> listResp = adminController.listLedgers(TENANT_ID, 10);
        assertTrue(listResp.getStatusCode().is2xxSuccessful());
        List<TokenLedger> ledgers = (List<TokenLedger>) listResp.getBody();
        assertNotNull(ledgers);
    }

    /**
     * 4. 真实 RabbitMQ 短 TTL 延迟队列与 DLX 死信回滚端到端集成测试
     */
    @Test
    @Order(4)
    @SuppressWarnings("unchecked")
    public void testRabbitMqDlxEndToEnd() throws InterruptedException {
        if (rabbitTemplate == null) {
            return;
        }

        String dlxTenantId = "tenant_dlx_test";
        TenantAccount account = tenantAccountMapper.selectOne(
                new LambdaQueryWrapper<TenantAccount>().eq(TenantAccount::getTenantId, dlxTenantId)
        );
        if (account == null) {
            account = TenantAccount.builder()
                    .tenantId(dlxTenantId)
                    .apiKey("sk-dlx-test-key")
                    .initQuota(10000L)
                    .availQuota(10000L)
                    .frozenQuota(0L)
                    .usedQuota(0L)
                    .rpmLimit(100)
                    .status(1)
                    .createdAt(LocalDateTime.now())
                    .updatedAt(LocalDateTime.now())
                    .build();
            tenantAccountMapper.insert(account);
        }

        // 先重置租户配额为 10,000
        adminController.resetQuota(dlxTenantId, 10000L, null);

        // 调用 freeze-only 设置 2 秒短 TTL
        ResponseEntity<?> resp = adminController.freezeOnly(dlxTenantId, 500, 2, null);
        assertTrue(resp.getStatusCode().is2xxSuccessful());
        Map<String, Object> body = (Map<String, Object>) resp.getBody();
        String reqId = (String) body.get("reqId");

        // 立即检查：冻结金额应为 500，可用应为 9500
        assertEquals("500", stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(dlxTenantId)));
        assertEquals("9500", stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(dlxTenantId)));

        // 等待 3.5 秒让 RabbitMQ 延迟队列消息过期并流入 DLX，再由 QuotaTimeoutRollbackConsumer 异步消费回滚
        TimeUnit.MILLISECONDS.sleep(3500);

        // 检查：冻结金额应已自动归零，可用额度已全额恢复为 10000
        String frozenAfterDlx = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(dlxTenantId));
        String availAfterDlx = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(dlxTenantId));
        assertEquals("0", frozenAfterDlx, "死信回滚后冻结金额应自动归零");
        assertEquals("10000", availAfterDlx, "死信回滚后可用金额应全额恢复");

        // 黄金对账检查
        ResponseEntity<?> recResp = adminController.reconcile(dlxTenantId);
        Map<String, Object> recMap = (Map<String, Object>) recResp.getBody();
        assertNotNull(recMap);
        assertEquals(true, recMap.get("balanced"), "DLX 回滚后对账必须平衡");
        assertEquals(0L, recMap.get("diffTokens"), "DLX 回滚后差额必须为 0");
    }
}
