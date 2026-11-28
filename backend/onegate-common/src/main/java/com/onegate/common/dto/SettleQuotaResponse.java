package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 结算响应
 * 返回值契约：
 * >= 0: 结算成功，返回退还差额 Token (frozen - actual)
 * -1: req_id 不存在或已是终态 (SETTLED / ROLLED_BACK)，幂等忽略
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SettleQuotaResponse implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 响应状态码 (>=0 表示退还金额，-1 表示幂等忽略或状态错误)
     */
    private Integer code;

    /**
     * 退还差额 (Token)
     */
    private Integer refundTokens;

    /**
     * 结果提示信息
     */
    private String message;

    /**
     * 全局唯一请求 ID
     */
    private String reqId;

    public boolean isSuccess() {
        return code != null && code >= 0;
    }

    public static SettleQuotaResponse success(String reqId, int refundTokens) {
        return SettleQuotaResponse.builder()
                .code(refundTokens)
                .refundTokens(refundTokens)
                .message("结算成功")
                .reqId(reqId)
                .build();
    }

    public static SettleQuotaResponse ignored(String reqId, String message) {
        return SettleQuotaResponse.builder()
                .code(-1)
                .refundTokens(0)
                .message(message)
                .reqId(reqId)
                .build();
    }
}
