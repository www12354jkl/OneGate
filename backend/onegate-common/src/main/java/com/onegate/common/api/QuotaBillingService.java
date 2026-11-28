package com.onegate.common.api;

import com.onegate.common.dto.PreFreezeRequest;
import com.onegate.common.dto.PreFreezeResponse;
import com.onegate.common.dto.RollbackQuotaRequest;
import com.onegate.common.dto.RollbackQuotaResponse;
import com.onegate.common.dto.SettleQuotaRequest;
import com.onegate.common.dto.SettleQuotaResponse;
import com.onegate.common.dto.TenantAccountDTO;

/**
 * Dubbo RPC 配额与计费核心契约接口
 */
public interface QuotaBillingService {

    /**
     * 1. 预冻结配额 (原子扣减可用余额，增加冻结余额，检查并累加 RPM 限流)
     *
     * @param request 预冻结请求
     * @return 预冻结结果 (code: 1-成功, 0-幂等已存在, -1-限流, -2-可用配额不足)
     */
    PreFreezeResponse preFreezeQuota(PreFreezeRequest request);

    /**
     * 2. 多退少补结算配额 (同步 RPC 或内部调用，扣减冻结，退还差额，落库幂等流水)
     *
     * @param request 结算请求
     * @return 结算结果 (code: >=0 退还金额, -1 忽略)
     */
    SettleQuotaResponse settleQuota(SettleQuotaRequest request);

    /**
     * 3. 回滚冻结配额 (异常中断或 5min TTL 死信超时触发，全额释放冻结余额)
     *
     * @param request 回滚请求
     * @return 回滚结果 (code: >0 回滚金额, 0 忽略)
     */
    RollbackQuotaResponse rollbackQuota(RollbackQuotaRequest request);

    /**
     * 4. 根据租户 ID 查询账户详情
     *
     * @param tenantId 租户 ID
     * @return 账户详情 DTO
     */
    TenantAccountDTO getTenantAccount(String tenantId);

    /**
     * 5. 根据 API Key 查询账户详情 (网关鉴权与鉴权本地缓存预热)
     *
     * @param apiKey API Key (sk-xxx)
     * @return 账户详情 DTO
     */
    TenantAccountDTO getTenantAccountByApiKey(String apiKey);
}
