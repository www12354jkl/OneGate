package com.onegate.billing.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.onegate.billing.entity.TokenLedger;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

@Mapper
public interface TokenLedgerMapper extends BaseMapper<TokenLedger> {

    /**
     * 计算某租户所有已结算请求的 actual_tokens 之和 (黄金对账核心 SQL)
     */
    @Select("SELECT COALESCE(SUM(actual_tokens), 0) FROM ai_token_ledger WHERE tenant_id = #{tenantId} AND status = 'SETTLED'")
    long sumSettledActualTokens(@Param("tenantId") String tenantId);
}
