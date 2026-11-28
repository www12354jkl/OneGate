package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 异步结算消息 (由网关发送至 RabbitMQ)
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SettleMessage implements Serializable {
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
     * 预冻结 Token 数
     */
    private Integer frozenTokens;

    /**
     * 实际消耗 Token 数
     */
    private Integer actualTokens;

    /**
     * 模型名称
     */
    private String modelName;

    /**
     * 命中的渠道编码
     */
    private String channelCode;

    /**
     * 请求产生时间戳
     */
    private Long timestamp;
}
