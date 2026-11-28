package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 预冻结响应
 * 错误码契约：
 * 1: 预冻结成功
 * 0: req_id 已存在 (幂等重入放行/重复)
 * -1: 触发 RPM 限流
 * -2: 可用余额不足 (触发欠费短路)
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PreFreezeResponse implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 响应码
     */
    private Integer code;

    /**
     * 结果提示信息
     */
    private String message;

    /**
     * 全局唯一请求 ID
     */
    private String reqId;

    public boolean isSuccess() {
        return code != null && (code == 1 || code == 0);
    }

    public static PreFreezeResponse success(String reqId) {
        return PreFreezeResponse.builder()
                .code(1)
                .message("预冻结成功")
                .reqId(reqId)
                .build();
    }

    public static PreFreezeResponse duplicate(String reqId) {
        return PreFreezeResponse.builder()
                .code(0)
                .message("请求已存在(幂等拦截)")
                .reqId(reqId)
                .build();
    }

    public static PreFreezeResponse rateLimit(String reqId) {
        return PreFreezeResponse.builder()
                .code(-1)
                .message("触发 RPM 请求频次限制")
                .reqId(reqId)
                .build();
    }

    public static PreFreezeResponse insufficientQuota(String reqId) {
        return PreFreezeResponse.builder()
                .code(-2)
                .message("租户可用 Token 配额不足")
                .reqId(reqId)
                .build();
    }

    public static PreFreezeResponse fail(Integer code, String message, String reqId) {
        return PreFreezeResponse.builder()
                .code(code)
                .message(message)
                .reqId(reqId)
                .build();
    }
}
