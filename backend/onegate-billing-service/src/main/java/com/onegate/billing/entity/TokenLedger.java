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
 * Token 唯一流水表实体 (ai_token_ledger)
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("ai_token_ledger")
public class TokenLedger {

    @TableId(type = IdType.AUTO)
    private Long id;

    /**
     * 全局唯一请求 ID (uk_req_id 幂等防重)
     */
    private String reqId;

    /**
     * 所属租户 ID
     */
    private String tenantId;

    /**
     * 请求模型名称
     */
    private String modelName;

    /**
     * 实际命中渠道编码
     */
    private String channelCode;

    /**
     * 预冻结 Token 数 (F)
     */
    private Integer frozenTokens;

    /**
     * 实际消耗 Token 数 (A)
     */
    private Integer actualTokens;

    /**
     * 多退差额 Token 数 (F - A)
     */
    private Integer refundTokens;

    /**
     * 状态: FROZEN / SETTLED / ROLLED_BACK
     */
    private String status;

    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
