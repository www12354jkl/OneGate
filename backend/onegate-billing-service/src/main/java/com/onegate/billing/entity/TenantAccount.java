package com.onegate.billing.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 租户账户表实体 (ai_tenant_account)
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("ai_tenant_account")
public class TenantAccount {

    @TableId(type = IdType.AUTO)
    private Long id;

    /**
     * 租户唯一标识
     */
    private String tenantId;

    /**
     * API 密钥 (sk-xxx)
     */
    private String apiKey;

    /**
     * 初始总配额 (Token 数，对账基准)
     */
    private Long initQuota;

    /**
     * 当前可用配额 (Token 数)
     */
    private Long availQuota;

    /**
     * 当前冻结中配额 (Token 数)
     */
    private Long frozenQuota;

    /**
     * 累计已结算实耗配额 (Token 数)
     */
    private Long usedQuota;

    /**
     * 每分钟最大请求数限制
     */
    private Integer rpmLimit;

    /**
     * 状态: 1-正常, 0-欠费封禁
     */
    private Integer status;

    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
