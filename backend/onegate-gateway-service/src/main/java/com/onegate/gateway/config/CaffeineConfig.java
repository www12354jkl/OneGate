package com.onegate.gateway.config;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.onegate.common.dto.TenantAuthDTO;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.TimeUnit;

/**
 * Caffeine 本地短路与元数据高性能缓存配置：
 * 1. 欠费租户 5 秒极速短路黑名单 (< 0.1ms 拦截超额流量，保护底层 Redis)
 * 2. 租户鉴权元数据 60 秒本地热点缓存
 */
@Configuration
public class CaffeineConfig {

    /**
     * 欠费租户本地短路缓存 (5 秒过期，容量 10,000)
     */
    @Bean("shortCircuitCache")
    public Cache<String, Boolean> shortCircuitCache() {
        return Caffeine.newBuilder()
                .expireAfterWrite(5, TimeUnit.SECONDS)
                .maximumSize(10000)
                .build();
    }

    /**
     * API Key 租户鉴权本地热点缓存 (60 秒过期，容量 5,000)
     */
    @Bean("tenantAuthCache")
    public Cache<String, TenantAuthDTO> tenantAuthCache() {
        return Caffeine.newBuilder()
                .expireAfterWrite(60, TimeUnit.SECONDS)
                .maximumSize(5000)
                .build();
    }
}
