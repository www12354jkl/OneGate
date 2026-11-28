package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 网关 API Key 鉴权与配置 DTO
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TenantAuthDTO implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 租户唯一标识 (如 tenant_001)
     */
    private String tenantId;

    /**
     * API 密钥 (如 sk-onegate-001)
     */
    private String apiKey;

    /**
     * 状态: 1-正常, 0-欠费封禁
     */
    private Integer status;

    /**
     * 每分钟最大请求数限制 (RPM)
     */
    private Integer rpmLimit;
}
