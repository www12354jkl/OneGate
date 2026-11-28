package com.onegate.common.api;

import com.onegate.common.dto.ModelChannelDTO;
import com.onegate.common.dto.PreFreezeRequest;
import com.onegate.common.dto.PreFreezeResult;
import com.onegate.common.dto.RollbackQuotaRequest;
import com.onegate.common.dto.RollbackQuotaResponse;
import com.onegate.common.dto.SettleQuotaRequest;
import com.onegate.common.dto.SettleQuotaResponse;
import com.onegate.common.dto.TenantAccountDTO;
import com.onegate.common.dto.TenantAuthDTO;

import java.util.List;

/**
 * Dubbo RPC 配额与计费核心契约服务 (onegate-common 定义，billing-service 实现)
 */
public interface QuotaBillingRpcService {

    /**
     * 1. 预冻结配额 (原子校验 RPM 限流 + 扣减可用额度 + 增加冻结额度 + 投递 5min TTL 延迟死信消息)
     *
     * @param request 预冻结请求
     * @return 预冻结结果 (code: 1-成功, 0-幂等已存在, -1-限流, -2-可用配额不足)
     */
    PreFreezeResult preFreezeQuota(PreFreezeRequest request);

    /**
     * 2. 根据 API Key 查询租户鉴权与配置信息 (网关鉴权过滤器与 Caffeine 预热使用)
     *
     * @param apiKey 租户 API Key (如 sk-onegate-001)
     * @return 租户鉴权 DTO (包含 tenantId、status、rpmLimit)
     */
    TenantAuthDTO getTenantByApiKey(String apiKey);

    /**
     * 3. 获取指定模型下当前启用的渠道配置与权重列表 (网关加权路由与熔断器初始化使用)
     *
     * @param modelName 支持的模型名称 (如 deepseek-chat)
     * @return 渠道配置与权重列表
     */
    List<ModelChannelDTO> listActiveChannels(String modelName);

    /**
     * 4. 多退少补结算配额 (由 MQ SettleConsumer 内部调用，亦支持直接 RPC 调用)
     *
     * @param request 结算请求
     * @return 结算结果 (code: >=0 退还差额, -1 幂等忽略)
     */
    SettleQuotaResponse settleQuota(SettleQuotaRequest request);

    /**
     * 5. 回滚冻结配额 (由 MQ TimeoutRollbackConsumer 内部调用，亦支持异常中断直接 RPC 调用)
     *
     * @param request 回滚请求
     * @return 回滚结果 (code: >0 回滚金额, 0 幂等忽略)
     */
    RollbackQuotaResponse rollbackQuota(RollbackQuotaRequest request);

    /**
     * 6. 根据租户 ID 查询完整账户信息
     *
     * @param tenantId 租户 ID
     * @return 账户详情 DTO
     */
    TenantAccountDTO getTenantAccount(String tenantId);
}
