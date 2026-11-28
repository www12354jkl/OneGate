package com.onegate.billing.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.onegate.billing.entity.TenantAccount;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface TenantAccountMapper extends BaseMapper<TenantAccount> {

    /**
     * 结算时原子累加实耗并扣减可用
     */
    @Update("UPDATE ai_tenant_account SET used_quota = used_quota + #{actual}, avail_quota = avail_quota - #{actual} WHERE tenant_id = #{tenantId}")
    int deductSettledQuota(@Param("tenantId") String tenantId, @Param("actual") int actual);
}
