package com.onegate.gateway.controller;

import com.github.benmanes.caffeine.cache.Cache;
import com.onegate.gateway.router.ChannelRouter;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * 网关渠道健康状态与熔断器监控 API
 */
@RestController
@RequestMapping("/v1/gateway")
@CrossOrigin(origins = "*")
@RequiredArgsConstructor
public class HealthController {

    private final ChannelRouter channelRouter;
    private final Cache<String, Boolean> shortCircuitCache;
    private final Cache<String, com.onegate.common.dto.TenantAuthDTO> tenantAuthCache;

    /**
     * 查询各渠道实时健康状态、权重、滑动窗口错误率及熔断状态
     */
    @GetMapping("/channels/health")
    public ResponseEntity<?> getChannelsHealth() {
        List<Map<String, Object>> healthList = channelRouter.getChannelHealthList();
        return ResponseEntity.ok(healthList);
    }

    /**
     * 重置指定渠道的熔断器为 CLOSED
     */
    @PostMapping("/circuit/reset/{channelCode}")
    public ResponseEntity<?> resetCircuit(@PathVariable("channelCode") String channelCode) {
        channelRouter.getCircuitBreaker(channelCode).reset();
        return ResponseEntity.ok(Map.of("success", true, "channelCode", channelCode, "state", "CLOSED"));
    }

    /**
     * 清空本地 Caffeine 欠费短路缓存及租户鉴权缓存 (用于一键重置额度实验)
     */
    @PostMapping("/short-circuit/clear")
    public ResponseEntity<?> clearShortCircuit() {
        shortCircuitCache.invalidateAll();
        if (tenantAuthCache != null) {
            tenantAuthCache.invalidateAll();
        }
        return ResponseEntity.ok(Map.of("success", true, "message", "Caffeine 本地短路与租户缓存已清空"));
    }
}
