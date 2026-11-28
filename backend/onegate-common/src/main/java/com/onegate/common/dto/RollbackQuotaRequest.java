package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 额度回滚请求
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RollbackQuotaRequest implements Serializable {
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
     * 回滚原因说明 (如 "调用异常" 或 "5min TTL 延迟死信回滚")
     */
    private String reason;
}
