package com.onegate.billing;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.onegate.billing.controller.AdminController;
import com.onegate.billing.entity.TenantAccount;
import com.onegate.billing.entity.TokenLedger;
import com.onegate.billing.mapper.TenantAccountMapper;
import com.onegate.billing.mapper.TokenLedgerMapper;
import com.onegate.common.constant.RabbitMqConstants;
import com.onegate.common.constant.RedisKeyConstants;
import com.onegate.common.dto.PreFreezeRequest;
import com.onegate.common.dto.PreFreezeResult;
import com.onegate.common.dto.SettleMessage;
import com.onegate.common.api.QuotaBillingRpcService;
import org.junit.jupiter.api.*;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.ResponseEntity;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Stage 5: 高并发压测与黄金对账验收集成测试
 * 1. 场景 A: 50 虚拟线程并发抢最后 500 Token 临界额度 (100% 零超卖校验)
 * 2. 场景 B: 1000 并发全链路多退少补压测与黄金对账恒等式核对
 */
@SpringBootTest
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class Stage5BenchmarkAndReconcileIntegrationTest {

    @Autowired
    private QuotaBillingRpcService quotaBillingRpcService;

    @Autowired
    private AdminController adminController;

    @Autowired
    private TenantAccountMapper tenantAccountMapper;

    @Autowired
    private TokenLedgerMapper tokenLedgerMapper;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private org.springframework.amqp.core.AmqpAdmin amqpAdmin;

    private static final String TENANT_SCENARIO_A = "tenant_bench_a";
    private static final String TENANT_SCENARIO_B = "tenant_bench_b";

    @BeforeEach
    void setupTenants() {
        try {
            amqpAdmin.purgeQueue(RabbitMqConstants.SETTLE_QUEUE, false);
        } catch (Exception ignored) {
        }
        initTenantAccount(TENANT_SCENARIO_A, 500L, 10000);
        initTenantAccount(TENANT_SCENARIO_B, 1000000L, 100000);
    }

    private void initTenantAccount(String tenantId, long quota, int rpmLimit) {
        TenantAccount account = tenantAccountMapper.selectOne(
                new LambdaQueryWrapper<TenantAccount>().eq(TenantAccount::getTenantId, tenantId)
        );
        if (account == null) {
            account = TenantAccount.builder()
                    .tenantId(tenantId)
                    .apiKey("sk-" + tenantId)
                    .initQuota(quota)
                    .availQuota(quota)
                    .frozenQuota(0L)
                    .usedQuota(0L)
                    .rpmLimit(rpmLimit)
                    .status(1)
                    .createdAt(LocalDateTime.now())
                    .updatedAt(LocalDateTime.now())
                    .build();
            tenantAccountMapper.insert(account);
        } else {
            account.setInitQuota(quota);
            account.setAvailQuota(quota);
            account.setFrozenQuota(0L);
            account.setUsedQuota(0L);
            account.setRpmLimit(rpmLimit);
            account.setStatus(1);
            account.setUpdatedAt(LocalDateTime.now());
            tenantAccountMapper.updateById(account);
        }

        tokenLedgerMapper.delete(new LambdaQueryWrapper<TokenLedger>().eq(TokenLedger::getTenantId, tenantId));
        stringRedisTemplate.opsForValue().set(RedisKeyConstants.getAvailKey(tenantId), String.valueOf(quota));
        stringRedisTemplate.opsForValue().set(RedisKeyConstants.getFrozenKey(tenantId), "0");

        long epochMin = System.currentTimeMillis() / 60000;
        stringRedisTemplate.delete(RedisKeyConstants.getRpmKey(tenantId, epochMin));
        stringRedisTemplate.delete(RedisKeyConstants.getRpmKey(tenantId, epochMin - 1));
        stringRedisTemplate.delete(RedisKeyConstants.getRpmKey(tenantId, epochMin + 1));
    }

    @Test
    @Order(1)
    @DisplayName("[场景 A] 50 虚拟线程并发抢最后 500 Token 临界额度: 恰好 1 笔成功，49 笔拒绝，透支=0")
    void testScenarioA_50ConcurrencyOverdraftPrevention() throws Exception {
        int concurrency = 50;
        int freezeTokens = 500;

        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger rejectedCount = new AtomicInteger(0);
        AtomicInteger otherCount = new AtomicInteger(0);

        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch finishGate = new CountDownLatch(concurrency);

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < concurrency; i++) {
                final int idx = i;
                executor.submit(() -> {
                    try {
                        startGate.await();
                        String reqId = "req_a_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
                        PreFreezeRequest req = PreFreezeRequest.builder()
                                .reqId(reqId)
                                .tenantId(TENANT_SCENARIO_A)
                                .freezeTokens(freezeTokens)
                                .rpmLimit(10000)
                                .build();
                        PreFreezeResult result = quotaBillingRpcService.preFreezeQuota(req);
                        if (result.isSuccess()) {
                            successCount.incrementAndGet();
                        } else if (result.getCode() == -2) {
                            rejectedCount.incrementAndGet();
                        } else {
                            otherCount.incrementAndGet();
                        }
                    } catch (Exception e) {
                        e.printStackTrace();
                    } finally {
                        finishGate.countDown();
                    }
                });
            }

            // 瞬间同时放行所有 50 个虚拟线程
            startGate.countDown();
            assertTrue(finishGate.await(10, TimeUnit.SECONDS), "并发测试超时");
        }

        System.out.printf("【场景 A 测试结果】成功=%d, 额度不足拒绝=%d, 其它=%d%n",
                successCount.get(), rejectedCount.get(), otherCount.get());

        assertEquals(1, successCount.get(), "50 并发抢 500 额度，预期恰好 1 笔成功");
        assertEquals(49, rejectedCount.get(), "50 并发抢 500 额度，预期恰好 49 笔被拒");
        assertEquals(0, otherCount.get(), "不应产生其它未知错误码");

        // 校验 Redis 与数据库余额
        String redisAvailStr = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TENANT_SCENARIO_A));
        String redisFrozenStr = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(TENANT_SCENARIO_A));
        long redisAvail = Long.parseLong(redisAvailStr != null ? redisAvailStr : "0");
        long redisFrozen = Long.parseLong(redisFrozenStr != null ? redisFrozenStr : "0");

        assertEquals(0L, redisAvail, "可用额度应当恰好归零");
        assertEquals(500L, redisFrozen, "冻结额度应当恰好为 500");
        assertTrue(redisAvail >= 0, "可用额度绝不允许产生负数（零透支）");
    }

    @Test
    @Order(2)
    @DisplayName("[场景 B] 1000 虚拟线程全链路多退少补压测与黄金对账恒等式核对 (diffTokens == 0)")
    void testScenarioB_1000ConcurrencyMultiRefundAndReconcile() throws Exception {
        int totalRequests = 1000;
        int freezeTokens = 500;
        long initQuota = 1000000L;

        AtomicInteger preFreezeSuccess = new AtomicInteger(0);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch finishGate = new CountDownLatch(totalRequests);

        long t0 = System.currentTimeMillis();

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < totalRequests; i++) {
                final int idx = i;
                executor.submit(() -> {
                    try {
                        startGate.await();
                        String reqId = "req_b_" + idx + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
                        PreFreezeRequest req = PreFreezeRequest.builder()
                                .reqId(reqId)
                                .tenantId(TENANT_SCENARIO_B)
                                .freezeTokens(freezeTokens)
                                .rpmLimit(200000)
                                .build();
                        PreFreezeResult result = quotaBillingRpcService.preFreezeQuota(req);
                        if (result.isSuccess()) {
                            preFreezeSuccess.incrementAndGet();

                            // 模拟上游大模型生成 100~350 真实 Token 数
                            int actualTokens = 100 + (idx % 251);
                            int refundTokens = freezeTokens - actualTokens;

                            // 投递异步结算消息到 RabbitMQ
                            SettleMessage msg = SettleMessage.builder()
                                    .reqId(reqId)
                                    .tenantId(TENANT_SCENARIO_B)
                                    .modelName("deepseek-chat")
                                    .channelCode("mock_ch1")
                                    .frozenTokens(freezeTokens)
                                    .actualTokens(actualTokens)
                                    .timestamp(System.currentTimeMillis())
                                    .build();
                            rabbitTemplate.convertAndSend(
                                    RabbitMqConstants.BILLING_EXCHANGE,
                                    RabbitMqConstants.SETTLE_ROUTING_KEY,
                                    msg
                            );
                        }
                    } catch (Exception e) {
                        e.printStackTrace();
                    } finally {
                        finishGate.countDown();
                    }
                });
            }

            // 发令枪起跑
            startGate.countDown();
            assertTrue(finishGate.await(30, TimeUnit.SECONDS), "1000 请求发射超时");
        }

        long sendElapsed = System.currentTimeMillis() - t0;
        System.out.printf("【场景 B 发射完毕】1000 笔预冻结+MQ投递耗时: %d ms, 成功预冻结: %d%n",
                sendElapsed, preFreezeSuccess.get());
        assertEquals(totalRequests, preFreezeSuccess.get(), "1000 笔预冻结应全部成功");

        // 等待消费者排空 RabbitMQ 结算消息并写入 MySQL (最多等待 60 秒)
        int maxWaitSeconds = 60;
        Long ledgerCount = 0L;
        for (int i = 0; i < maxWaitSeconds * 10; i++) {
            ledgerCount = tokenLedgerMapper.selectCount(
                    new LambdaQueryWrapper<TokenLedger>().eq(TokenLedger::getTenantId, TENANT_SCENARIO_B)
            );
            if (ledgerCount != null && ledgerCount >= totalRequests) {
                break;
            }
            Thread.sleep(100);
        }

        assertEquals((long) totalRequests, ledgerCount, "1000 条流水必须全部落库");

        // 执行黄金对账验证
        ResponseEntity<?> response = adminController.reconcile(TENANT_SCENARIO_B);
        assertNotNull(response);
        assertEquals(200, response.getStatusCode().value());

        @SuppressWarnings("unchecked")
        Map<String, Object> reconcileData = (Map<String, Object>) response.getBody();
        assertNotNull(reconcileData);

        System.out.println("【黄金对账核验数据】");
        reconcileData.forEach((k, v) -> System.out.printf("  %s: %s%n", k, v));

        assertEquals(initQuota, ((Number) reconcileData.get("initQuota")).longValue(), "初始额度对账基准匹配");
        assertEquals(0L, ((Number) reconcileData.get("redisFrozen")).longValue(), "终态冻结额度必须完全归零");
        assertEquals(0L, ((Number) reconcileData.get("diffTokens")).longValue(), "差额 diffTokens 必须严格等于 0");
        assertTrue((Boolean) reconcileData.get("balanced"), "balanced 必须为 true (账实完全守恒)");

        // 验证 MySQL 账户表的累计扣减也是守恒的
        TenantAccount accountAfter = tenantAccountMapper.selectOne(
                new LambdaQueryWrapper<TenantAccount>().eq(TenantAccount::getTenantId, TENANT_SCENARIO_B)
        );
        assertNotNull(accountAfter);
        long settledSum = tokenLedgerMapper.sumSettledActualTokens(TENANT_SCENARIO_B);
        assertEquals(settledSum, accountAfter.getUsedQuota(), "MySQL used_quota 必须等于已结算流水 actual_tokens 之和");
        assertEquals(0L, accountAfter.getFrozenQuota(), "MySQL frozen_quota 终态必须为 0");
        assertEquals(initQuota - settledSum, accountAfter.getAvailQuota(), "MySQL avail_quota 必须等于 init_quota - used_quota");
    }
}
