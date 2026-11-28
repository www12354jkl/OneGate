package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 租户账户信息 DTO
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TenantAccountDTO implements Serializable {
    private static final long serialVersionUID = 1L;

    private Long id;
    private String tenantId;
    private String apiKey;
    private Long initQuota;
    private Long availQuota;
    private Long frozenQuota;
    private Long usedQuota;
    private Integer rpmLimit;
    private Integer status;
    private LocalDateTime updatedAt;
}
