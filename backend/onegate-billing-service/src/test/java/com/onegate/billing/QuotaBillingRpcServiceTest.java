package com.onegate.billing;

import com.onegate.common.api.QuotaBillingRpcService;
import com.onegate.common.constant.RedisKeyConstants;
import com.onegate.common.dto.PreFreezeRequest;
import com.onegate.common.dto.PreFreezeResult;
import com.onegate.common.dto.RollbackQuotaRequest;
import com.onegate.common.dto.RollbackQuotaResponse;
import com.onegate.common.dto.SettleQuotaRequest;
import com.onegate.common.dto.SettleQuotaResponse;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.UUID;

@SpringBootTest
public class QuotaBillingRpcServiceTest {

    @Autowired
    private QuotaBillingRpcService quotaBillingRpcService;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    private static final String TEST_TENANT = "tenant_test_stage2";

    @BeforeEach
    public void setup() {
        // 重置测试租户的 Redis 额度与 RPM 计数: 初始可用 1000, 冻结 0
        stringRedisTemplate.opsForValue().set(RedisKeyConstants.getAvailKey(TEST_TENANT), "1000");
        stringRedisTemplate.opsForValue().set(RedisKeyConstants.getFrozenKey(TEST_TENANT), "0");
        long epochMin = System.currentTimeMillis() / 60000;
        stringRedisTemplate.delete(RedisKeyConstants.getRpmKey(TEST_TENANT, epochMin));
    }

    @Test
    @DisplayName("测试1：正常预扣成功 & 重复请求幂等拦截")
    public void testPreFreezeSuccessAndIdempotency() {
        String reqId = "req_test_" + UUID.randomUUID();

        // 1. 首次预冻结 500
        PreFreezeRequest req = PreFreezeRequest.builder()
                .reqId(reqId)
                .tenantId(TEST_TENANT)
                .freezeTokens(500)
                .rpmLimit(60)
                .build();

        PreFreezeResult res1 = quotaBillingRpcService.preFreezeQuota(req);
        Assertions.assertEquals(1, res1.getCode(), "首次预冻结应该返回 1 (成功)");

        // 验证 Redis 状态
        String avail = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TEST_TENANT));
        String frozen = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(TEST_TENANT));
        Assertions.assertEquals("500", avail, "可用额度扣减 500 后应为 500");
        Assertions.assertEquals("500", frozen, "冻结额度增加 500 后应为 500");

        // 验证凭证 Hash
        String status = (String) stringRedisTemplate.opsForHash().get(RedisKeyConstants.getReqRecordKey(reqId), "status");
        Assertions.assertEquals("FROZEN", status, "凭证状态应为 FROZEN");

        // 2. 相同 req_id 再次请求，触发幂等拦截
        PreFreezeResult res2 = quotaBillingRpcService.preFreezeQuota(req);
        Assertions.assertEquals(0, res2.getCode(), "重复请求应该返回 0 (幂等重入拦截)");

        // 验证额度未被重复扣减
        avail = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TEST_TENANT));
        Assertions.assertEquals("500", avail, "重复请求不应扣减额度");
    }

    @Test
    @DisplayName("测试2：余额不足时拦截 (-2)")
    public void testPreFreezeInsufficientQuota() {
        String reqId = "req_insufficient_" + UUID.randomUUID();

        // 请求冻结 1500 (可用只有 1000)
        PreFreezeRequest req = PreFreezeRequest.builder()
                .reqId(reqId)
                .tenantId(TEST_TENANT)
                .freezeTokens(1500)
                .rpmLimit(60)
                .build();

        PreFreezeResult res = quotaBillingRpcService.preFreezeQuota(req);
        Assertions.assertEquals(-2, res.getCode(), "余额不足应返回 -2");

        String avail = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TEST_TENANT));
        Assertions.assertEquals("1000", avail, "余额不足时可用额度保持不变");
    }

    @Test
    @DisplayName("测试3：RPM 频次超限拦截 (-1)")
    public void testPreFreezeRpmLimit() {
        // 使用独立租户 ID 避免不同用例之间自然分钟并发干扰
        String rpmTenant = "tenant_rpm_" + UUID.randomUUID();
        stringRedisTemplate.opsForValue().set(RedisKeyConstants.getAvailKey(rpmTenant), "10000");
        stringRedisTemplate.opsForValue().set(RedisKeyConstants.getFrozenKey(rpmTenant), "0");

        // 设置极低限制 rpmLimit = 2
        int rpmLimit = 2;

        PreFreezeRequest req1 = PreFreezeRequest.builder()
                .reqId("req_rpm_1_" + UUID.randomUUID())
                .tenantId(rpmTenant)
                .freezeTokens(100)
                .rpmLimit(rpmLimit)
                .build();
        PreFreezeResult res1 = quotaBillingRpcService.preFreezeQuota(req1);
        Assertions.assertEquals(1, res1.getCode(), "第 1 次应该成功");

        PreFreezeRequest req2 = PreFreezeRequest.builder()
                .reqId("req_rpm_2_" + UUID.randomUUID())
                .tenantId(rpmTenant)
                .freezeTokens(100)
                .rpmLimit(rpmLimit)
                .build();
        PreFreezeResult res2 = quotaBillingRpcService.preFreezeQuota(req2);
        Assertions.assertEquals(1, res2.getCode(), "第 2 次应该成功");

        PreFreezeRequest req3 = PreFreezeRequest.builder()
                .reqId("req_rpm_3_" + UUID.randomUUID())
                .tenantId(rpmTenant)
                .freezeTokens(100)
                .rpmLimit(rpmLimit)
                .build();
        PreFreezeResult res3 = quotaBillingRpcService.preFreezeQuota(req3);
        Assertions.assertEquals(-1, res3.getCode(), "第 3 次超出 RPM 限制，应返回 -1");
    }

    @Test
    @DisplayName("测试4：多退少补结算 (settle_quota.lua) & 重复结算幂等")
    public void testSettleQuotaMultiRefundAndIdempotency() {
        String reqId = "req_settle_" + UUID.randomUUID();

        // 1. 先冻结 500 (此时可用 500, 冻结 500)
        quotaBillingRpcService.preFreezeQuota(PreFreezeRequest.builder()
                .reqId(reqId)
                .tenantId(TEST_TENANT)
                .freezeTokens(500)
                .rpmLimit(60)
                .build());

        // 2. 模拟模型响应，实际消耗 180 Token
        SettleQuotaRequest settleReq = SettleQuotaRequest.builder()
                .reqId(reqId)
                .tenantId(TEST_TENANT)
                .actualTokens(180)
                .build();

        SettleQuotaResponse settleRes = quotaBillingRpcService.settleQuota(settleReq);
        Assertions.assertTrue(settleRes.isSuccess(), "结算应该成功");
        Assertions.assertEquals(320, settleRes.getRefundTokens(), "500 - 180 应该退还 320 Token");

        // 验证 Redis 额度变动: avail = 500 + 320 = 820, frozen = 500 - 500 = 0
        String avail = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TEST_TENANT));
        String frozen = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(TEST_TENANT));
        Assertions.assertEquals("820", avail, "可用额度应退回差额恢复至 820");
        Assertions.assertEquals("0", frozen, "冻结额度应全部释放归 0");

        // 验证凭证状态变迁为 SETTLED
        String status = (String) stringRedisTemplate.opsForHash().get(RedisKeyConstants.getReqRecordKey(reqId), "status");
        Assertions.assertEquals("SETTLED", status, "凭证状态应变迁为 SETTLED");

        // 3. 模拟重复结算消费
        SettleQuotaResponse repeatRes = quotaBillingRpcService.settleQuota(settleReq);
        Assertions.assertFalse(repeatRes.isSuccess(), "已结算单据重复结算应被忽略");
        Assertions.assertEquals(-1, repeatRes.getCode(), "重复结算返回 -1 幂等忽略");

        // 验证余额未受重复影响
        avail = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TEST_TENANT));
        Assertions.assertEquals("820", avail, "重复结算不应改变可用余额");
    }

    @Test
    @DisplayName("测试5：异常或死信回滚 (rollback_quota.lua) & 重复回滚幂等")
    public void testRollbackQuotaTimeoutAndIdempotency() {
        String reqId = "req_rollback_" + UUID.randomUUID();

        // 1. 预冻结 500
        quotaBillingRpcService.preFreezeQuota(PreFreezeRequest.builder()
                .reqId(reqId)
                .tenantId(TEST_TENANT)
                .freezeTokens(500)
                .rpmLimit(60)
                .build());

        // 2. 模拟上游调用异常或 5min TTL 死信超时回滚
        RollbackQuotaRequest rollbackReq = RollbackQuotaRequest.builder()
                .reqId(reqId)
                .tenantId(TEST_TENANT)
                .reason("5min TTL 到期超时回滚")
                .build();

        RollbackQuotaResponse rollbackRes = quotaBillingRpcService.rollbackQuota(rollbackReq);
        Assertions.assertTrue(rollbackRes.isRolledBack(), "回滚应该成功");
        Assertions.assertEquals(500, rollbackRes.getRollbackTokens(), "应全额退回 500 冻结额度");

        // 验证额度恢复: avail 恢复为 1000, frozen 归 0
        String avail = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TEST_TENANT));
        String frozen = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(TEST_TENANT));
        Assertions.assertEquals("1000", avail, "回滚后可用额度应全额恢复至 1000");
        Assertions.assertEquals("0", frozen, "回滚后冻结额度应归 0");

        // 验证凭证状态为 ROLLED_BACK
        String status = (String) stringRedisTemplate.opsForHash().get(RedisKeyConstants.getReqRecordKey(reqId), "status");
        Assertions.assertEquals("ROLLED_BACK", status, "凭证状态应变迁为 ROLLED_BACK");

        // 3. 模拟重复死信或重复回滚
        RollbackQuotaResponse repeatRollback = quotaBillingRpcService.rollbackQuota(rollbackReq);
        Assertions.assertEquals(0, repeatRollback.getCode(), "已回滚单据重复回滚应返回 0 忽略");

        avail = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TEST_TENANT));
        Assertions.assertEquals("1000", avail, "重复回滚不应增加额度");
    }

    @Test
    @DisplayName("测试6：已结算的单据绝不被死信误回滚 (状态机排他性)")
    public void testSettledCannotBeRolledBack() {
        String reqId = "req_safe_" + UUID.randomUUID();

        // 1. 预冻结 500
        quotaBillingRpcService.preFreezeQuota(PreFreezeRequest.builder()
                .reqId(reqId)
                .tenantId(TEST_TENANT)
                .freezeTokens(500)
                .rpmLimit(60)
                .build());

        // 2. 正常结算实耗 200 (退款 300, avail 变为 800)
        quotaBillingRpcService.settleQuota(SettleQuotaRequest.builder()
                .reqId(reqId)
                .tenantId(TEST_TENANT)
                .actualTokens(200)
                .build());

        String availAfterSettle = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TEST_TENANT));
        Assertions.assertEquals("800", availAfterSettle);

        // 3. 5 分钟死信消息到达触发回滚
        RollbackQuotaResponse rollbackRes = quotaBillingRpcService.rollbackQuota(RollbackQuotaRequest.builder()
                .reqId(reqId)
                .tenantId(TEST_TENANT)
                .reason("死信兜底核对")
                .build());

        Assertions.assertEquals(0, rollbackRes.getCode(), "对已 SETTLED 的单据执行回滚必须被严格忽略返回 0");

        // 验证额度绝不发生任何漂移
        String availFinal = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TEST_TENANT));
        String frozenFinal = stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(TEST_TENANT));
        Assertions.assertEquals("800", availFinal, "已结算单据在死信到达后可用余额不可被错误增加");
        Assertions.assertEquals("0", frozenFinal, "冻结余额仍应为 0");
    }

    @Test
    @DisplayName("测试7：极端场景 actual > frozen 少补扣减并记录 over_deduct 审计字段")
    public void testSettleQuotaOverFrozenAudit() {
        String reqId = "req_over_" + UUID.randomUUID();

        // 1. 预冻结 300 (avail: 1000 -> 700, frozen: 0 -> 300)
        quotaBillingRpcService.preFreezeQuota(PreFreezeRequest.builder()
                .reqId(reqId)
                .tenantId(TEST_TENANT)
                .freezeTokens(300)
                .rpmLimit(60)
                .build());

        // 2. 上游实际消耗 450 > 300，需补扣差额 150 (avail: 700 -> 550, frozen -> 0, refund = 0)
        SettleQuotaResponse res = quotaBillingRpcService.settleQuota(SettleQuotaRequest.builder()
                .reqId(reqId)
                .tenantId(TEST_TENANT)
                .actualTokens(450)
                .build());

        Assertions.assertTrue(res.isSuccess());
        Assertions.assertEquals(0, res.getRefundTokens(), "超冻补扣场景退还额度应为 0");
        Assertions.assertEquals("550", stringRedisTemplate.opsForValue().get(RedisKeyConstants.getAvailKey(TEST_TENANT)));
        Assertions.assertEquals("0", stringRedisTemplate.opsForValue().get(RedisKeyConstants.getFrozenKey(TEST_TENANT)));
        Assertions.assertEquals("150", stringRedisTemplate.opsForHash().get(RedisKeyConstants.getReqRecordKey(reqId), "over_deduct"));
    }
}
