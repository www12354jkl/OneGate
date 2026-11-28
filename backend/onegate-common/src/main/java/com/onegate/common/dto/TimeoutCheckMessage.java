package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 延迟超时检查消息 (预冻结成功后发送至 5 分钟 TTL 延迟队列)
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TimeoutCheckMessage implements Serializable {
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
     * 当初预冻结的 Token 数
     */
    private Integer freezeTokens;

    /**
     * 发送时间戳
     */
    private Long timestamp;
}
