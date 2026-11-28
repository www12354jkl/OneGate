package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 额度回滚响应
 * 返回值契约：
 * > 0: 回滚成功，返回全额退回可用余额的 frozen_tokens
 * 0: req_id 已经 SETTLED 或已回滚过 (死信队列空操作忽略)
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RollbackQuotaResponse implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 响应码 (>0: 回滚金额, 0: 终态幂等忽略)
     */
    private Integer code;

    /**
     * 全额释放并退回可用余额的 Token 数
     */
    private Integer rollbackTokens;

    /**
     * 提示信息
     */
    private String message;

    /**
     * 全局唯一请求 ID
     */
    private String reqId;

    public boolean isRolledBack() {
        return code != null && code > 0;
    }

    public static RollbackQuotaResponse success(String reqId, int rollbackTokens) {
        return RollbackQuotaResponse.builder()
                .code(rollbackTokens)
                .rollbackTokens(rollbackTokens)
                .message("回滚成功，已全额释放冻结配额")
                .reqId(reqId)
                .build();
    }

    public static RollbackQuotaResponse ignored(String reqId, String message) {
        return RollbackQuotaResponse.builder()
                .code(0)
                .rollbackTokens(0)
                .message(message)
                .reqId(reqId)
                .build();
    }
}
