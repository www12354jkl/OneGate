package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 预冻结配额请求
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PreFreezeRequest implements Serializable {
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
     * 预冻结 Token 配额数 (F)
     */
    private Integer freezeTokens;

    /**
     * 当前每分钟最大限流数 (RPM Limit)
     */
    private Integer rpmLimit;
}
