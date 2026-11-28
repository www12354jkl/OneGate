package com.onegate.common.constant;

/**
 * Redis Key 命名规范常量表
 */
public final class RedisKeyConstants {

    private RedisKeyConstants() {}

    /**
     * 租户当前可用 Token 余额: onegate:quota:avail:{tenant_id} (String / Long)
     */
    public static final String QUOTA_AVAIL_KEY_PREFIX = "onegate:quota:avail:";

    /**
     * 租户当前冻结中 Token 总额: onegate:quota:frozen:{tenant_id} (String / Long)
     */
    public static final String QUOTA_FROZEN_KEY_PREFIX = "onegate:quota:frozen:";

    /**
     * 单次请求凭证 Hash: onegate:req:{req_id}
     * 包含字段:
     * - status: "FROZEN" / "SETTLED" / "ROLLED_BACK"
     * - frozen: 预冻结金额 (int)
     * - tenant_id: 租户标识
     * - actual: 实际消耗 (结算后写入)
     * 过期时间: 24 小时
     */
    public static final String REQ_RECORD_KEY_PREFIX = "onegate:req:";

    /**
     * 租户每分钟请求频次计数器: onegate:rate:rpm:{tenant_id}:{epoch_min} (String / Long)
     * 过期时间: 120 秒
     */
    public static final String RATE_RPM_KEY_PREFIX = "onegate:rate:rpm:";

    public static String getAvailKey(String tenantId) {
        return QUOTA_AVAIL_KEY_PREFIX + tenantId;
    }

    public static String getFrozenKey(String tenantId) {
        return QUOTA_FROZEN_KEY_PREFIX + tenantId;
    }

    public static String getReqRecordKey(String reqId) {
        return REQ_RECORD_KEY_PREFIX + reqId;
    }

    public static String getRpmKey(String tenantId, long epochMinute) {
        return RATE_RPM_KEY_PREFIX + tenantId + ":" + epochMinute;
    }
}
