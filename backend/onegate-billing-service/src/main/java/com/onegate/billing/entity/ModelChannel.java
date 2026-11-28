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
 * 大模型渠道表实体 (ai_model_channel)
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("ai_model_channel")
public class ModelChannel {

    @TableId(type = IdType.AUTO)
    private Long id;

    /**
     * 渠道编码 (如 deepseek_ch1)
     */
    private String channelCode;

    /**
     * 支持模型名称
     */
    private String modelName;

    /**
     * 上游接口地址
     */
    private String baseUrl;

    /**
     * 上游密钥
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

    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
