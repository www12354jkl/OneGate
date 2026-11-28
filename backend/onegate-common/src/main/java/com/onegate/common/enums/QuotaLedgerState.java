package com.onegate.common.enums;

import lombok.Getter;

/**
 * 计费流水单状态机终态
 * 状态机转移路径：
 * FROZEN -> SETTLED (正常响应后多退少补结算)
 * FROZEN -> ROLLED_BACK (调用异常或 5min TTL 死信触发全额回滚)
 */
@Getter
public enum QuotaLedgerState {
    FROZEN("FROZEN", "已预冻结"),
    SETTLED("SETTLED", "已结算"),
    ROLLED_BACK("ROLLED_BACK", "已回滚");

    private final String code;
    private final String description;

    QuotaLedgerState(String code, String description) {
        this.code = code;
        this.description = description;
    }

    public static QuotaLedgerState fromCode(String code) {
        for (QuotaLedgerState state : values()) {
            if (state.getCode().equalsIgnoreCase(code)) {
                return state;
            }
        }
        return null;
    }
}
