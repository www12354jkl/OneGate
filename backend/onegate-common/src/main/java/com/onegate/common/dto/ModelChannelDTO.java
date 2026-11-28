package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 模型渠道配置与权重 DTO
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ModelChannelDTO implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 主键 ID
     */
    private Long id;

    /**
     * 渠道编码 (如 deepseek_ch1)
     */
    private String channelCode;

    /**
     * 支持的模型名称 (如 deepseek-chat)
     */
    private String modelName;

    /**
     * 上游接口地址
     */
    private String baseUrl;

    /**
     * 上游密钥 (真实调用使用)
     */
    private String maskedKey;

    /**
     * 负载均衡权重
     */
    private Integer weight;

    /**
     * 状态: 1-启用, 0-隔离
     */
    private Integer status;
}
