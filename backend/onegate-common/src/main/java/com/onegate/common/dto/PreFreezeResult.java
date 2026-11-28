package com.onegate.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 预冻结 RPC 响应结果
 * 返回值契约：
 *  1: 预冻结成功
 *  0: req_id 已存在 (幂等重入拦截)
 * -1: 触发 RPM 每分钟请求数限流
 * -2: 可用 Token 余额不足 (网关据此写入本地 Caffeine 欠费短路缓存 5 秒)
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PreFreezeResult implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 响应状态码: 1-成功, 0-幂等拦截, -1-RPM限流, -2-余额不足
     */
    private Integer code;

    /**
     * 结果提示消息
     */
    private String message;

    /**
     * 全局唯一请求 ID
     */
    private String reqId;

    public boolean isSuccess() {
        return code != null && (code == 1 || code == 0);
    }

    public static PreFreezeResult success(String reqId) {
        return PreFreezeResult.builder()
                .code(1)
                .message("预冻结成功")
                .reqId(reqId)
                .build();
    }

    public static PreFreezeResult duplicate(String reqId) {
        return PreFreezeResult.builder()
                .code(0)
                .message("请求已存在(幂等拦截)")
                .reqId(reqId)
                .build();
    }

    public static PreFreezeResult rateLimit(String reqId) {
        return PreFreezeResult.builder()
                .code(-1)
                .message("触发 RPM 请求频次限制")
                .reqId(reqId)
                .build();
    }

    public static PreFreezeResult insufficientQuota(String reqId) {
        return PreFreezeResult.builder()
                .code(-2)
                .message("租户可用 Token 配额不足")
                .reqId(reqId)
                .build();
    }

    public static PreFreezeResult fail(Integer code, String message, String reqId) {
        return PreFreezeResult.builder()
                .code(code)
                .message(message)
                .reqId(reqId)
                .build();
    }
}
