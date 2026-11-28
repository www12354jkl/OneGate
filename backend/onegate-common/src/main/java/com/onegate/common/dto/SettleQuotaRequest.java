package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 多退少补结算请求
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SettleQuotaRequest implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 全局唯一请求 ID
     */
    private String reqId;

    /**
     * 租户 ID
     */
    private String tenantId;

    /**
     * 实际消耗 Token 数 (A)
     */
    private Integer actualTokens;

    /**
     * 模型名称 (用于流水记录)
     */
    private String modelName;

    /**
     * 实际命中的渠道编码
     */
    private String channelCode;
}
