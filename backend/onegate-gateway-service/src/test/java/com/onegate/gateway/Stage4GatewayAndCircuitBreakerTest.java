package com.onegate.gateway;

import com.github.benmanes.caffeine.cache.Cache;
import com.onegate.gateway.circuit.SlidingWindowCircuitBreaker;
import com.onegate.gateway.controller.ChatCompletionController;
import com.onegate.gateway.controller.HealthController;
import com.onegate.gateway.controller.MockLlmController;
import com.onegate.gateway.router.ChannelRouter;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties = "onegate.billing.fail-mode=FAIL_OPEN")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class Stage4GatewayAndCircuitBreakerTest {

    @Autowired
    private ChatCompletionController chatCompletionController;

    @Autowired
    private MockLlmController mockLlmController;

    @Autowired
    private ChannelRouter channelRouter;

    @Autowired
    private HealthController healthController;

    @Autowired
    private Cache<String, Boolean> shortCircuitCache;

    @BeforeEach
    public void setUp() {
        // 清理故障配置与短路缓存
        mockLlmController.setFault("deepseek_ch1", false, 200, null);
        mockLlmController.setFault("deepseek_ch2", false, 200, null);
        shortCircuitCache.invalidateAll();
        channelRouter.getCircuitBreaker("deepseek_ch1").reset();
        channelRouter.getCircuitBreaker("deepseek_ch2").reset();
    }

    /**
     * 1. 验证滑动窗口熔断器状态机流转 (CLOSED -> OPEN -> HALF_OPEN -> CLOSED)
     */
    @Test
    @Order(1)
    public void testSlidingWindowCircuitBreakerStateMachine() throws InterruptedException {
        // 创建一个短窗口熔断器：窗口 5 秒，最小 3 次请求，错误率 50%，冷却 500ms
        SlidingWindowCircuitBreaker cb = new SlidingWindowCircuitBreaker("test_ch", 5, 3, 0.50, 500);

        // 初始状态
        assertEquals(SlidingWindowCircuitBreaker.State.CLOSED, cb.getState());
        assertTrue(cb.allowRequest());

        // 记录 1 次成功
        cb.recordSuccess();
        assertEquals(SlidingWindowCircuitBreaker.State.CLOSED, cb.getState());

        // 连续记录 3 次 429 失败 (失败率 3/4 = 75% > 50%)
        cb.recordFailure(429);
        cb.recordFailure(429);
        cb.recordFailure(429);

        // 触发熔断为 OPEN
        assertEquals(SlidingWindowCircuitBreaker.State.OPEN, cb.getState(), "错误率超标应流转至 OPEN 状态");
        assertFalse(cb.allowRequest(), "OPEN 状态下应隔离渠道拦截请求");

        // 等待冷却 600ms
        Thread.sleep(600);

        // 冷却后应可进入 HALF_OPEN
        assertTrue(cb.allowRequest(), "冷却期后应允许试探流量");
        assertEquals(SlidingWindowCircuitBreaker.State.HALF_OPEN, cb.getState(), "状态应处于 HALF_OPEN");

        // 试探成功 -> 恢复 CLOSED
        cb.recordSuccess();
        assertEquals(SlidingWindowCircuitBreaker.State.CLOSED, cb.getState(), "试探成功后应恢复 CLOSED");
        assertTrue(cb.allowRequest());
    }

    /**
     * 2. 验证 Mock LLM 端点仿真与故障注入生效
     */
    @Test
    @Order(2)
    @SuppressWarnings("unchecked")
    public void testMockLlmSimulationAndFaultInjection() {
        // 1. 正常低延迟响应
        ResponseEntity<?> resp = mockLlmController.mockChatCompletion("deepseek_ch1", Map.of("model", "deepseek-chat"));
        assertEquals(HttpStatus.OK, resp.getStatusCode());
        Map<String, Object> body = (Map<String, Object>) resp.getBody();
        assertNotNull(body);
        assertTrue(body.containsKey("choices"));
        assertTrue(body.containsKey("usage"));
        Map<String, Object> usage = (Map<String, Object>) body.get("usage");
        int totalTokens = (int) usage.get("total_tokens");
        assertTrue(totalTokens >= 120 && totalTokens <= 320, "实耗 Token 应在 120~320 随机范围内");

        // 2. 注入 429 故障
        mockLlmController.setFault("deepseek_ch1", true, 429, null);
        ResponseEntity<?> errResp = mockLlmController.mockChatCompletion("deepseek_ch1", Map.of("model", "deepseek-chat"));
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, errResp.getStatusCode(), "故障注入开启后应返回 429");

        // 3. 恢复正常
        mockLlmController.setFault("deepseek_ch1", false, 200, null);
        ResponseEntity<?> okResp = mockLlmController.mockChatCompletion("deepseek_ch1", Map.of("model", "deepseek-chat"));
        assertEquals(HttpStatus.OK, okResp.getStatusCode());
    }

    /**
     * 3. 验证主渠道 429 时秒级自动 Failover 切换至备用渠道
     */
    @Test
    @Order(3)
    public void testChannelRouterFailover() {
        // 正常情况下，forwardWithFailover 调用 deepseek-chat
        ChannelRouter.ForwardResult res1 = channelRouter.forwardWithFailover(
                "deepseek-chat",
                Map.of("model", "deepseek-chat", "messages", List.of(Map.of("role", "user", "content", "hello")))
        );
        assertTrue(res1.isSuccess());
        assertEquals("deepseek_ch1", res1.getChannelCode(), "正常情况下高权重主渠道 deepseek_ch1 优先命中");

        // 注入 deepseek_ch1 故障 (返回 429)
        mockLlmController.setFault("deepseek_ch1", true, 429, null);

        // 再次调用：deepseek_ch1 失败后应自动 Failover 切换到备用渠道 deepseek_ch2，调用依然成功！
        ChannelRouter.ForwardResult res2 = channelRouter.forwardWithFailover(
                "deepseek-chat",
                Map.of("model", "deepseek-chat", "messages", List.of(Map.of("role", "user", "content", "failover test")))
        );
        assertTrue(res2.isSuccess(), "主渠道发生 429 时，备用渠道应自动顶上完成响应");
        assertEquals("deepseek_ch2", res2.getChannelCode(), "应成功 Failover 命中备用渠道 deepseek_ch2");
    }

    /**
     * 4. 验证 API Key 鉴权校验与 Bearer Header 拦截
     */
    @Test
    @Order(4)
    public void testApiKeyAuthentication() {
        // 缺少 Header
        ResponseEntity<?> noAuthResp = chatCompletionController.chatCompletions(null, Map.of("model", "deepseek-chat"));
        assertEquals(HttpStatus.UNAUTHORIZED, noAuthResp.getStatusCode());

        // 错误 Key
        ResponseEntity<?> badKeyResp = chatCompletionController.chatCompletions("Bearer sk-invalid-key-999", Map.of("model", "deepseek-chat"));
        assertEquals(HttpStatus.UNAUTHORIZED, badKeyResp.getStatusCode());

        // 合法 Key (sk-onegate-001)
        ResponseEntity<?> okResp = chatCompletionController.chatCompletions("Bearer sk-onegate-001", Map.of("model", "deepseek-chat"));
        assertEquals(HttpStatus.OK, okResp.getStatusCode());
    }

    /**
     * 5. 验证 Caffeine 5 秒本地短路机制 (< 0.1ms 拦截欠费流量)
     */
    @Test
    @Order(5)
    public void testCaffeineShortCircuit() {
        String testTenant = "tenant_001";

        // 手动将该租户加入欠费短路黑名单 (模拟预冻结返回 -2)
        shortCircuitCache.put(testTenant, Boolean.TRUE);

        long start = System.nanoTime();
        ResponseEntity<?> resp = chatCompletionController.chatCompletions("Bearer sk-onegate-001", Map.of("model", "deepseek-chat"));
        long durationMicros = (System.nanoTime() - start) / 1000;

        assertEquals(HttpStatus.PAYMENT_REQUIRED, resp.getStatusCode(), "欠费短路应返回 402");
        assertTrue(durationMicros < 10000, "Caffeine 本地短路耗时应极短 (< 10ms，实际微秒级)");

        // 清理短路缓存后恢复正常
        shortCircuitCache.invalidate(testTenant);
        ResponseEntity<?> recoveredResp = chatCompletionController.chatCompletions("Bearer sk-onegate-001", Map.of("model", "deepseek-chat"));
        assertEquals(HttpStatus.OK, recoveredResp.getStatusCode());
    }

    /**
     * 6. 验证健康监控与指标统计接口 (/v1/gateway/channels/health)
     */
    @Test
    @Order(6)
    @SuppressWarnings("unchecked")
    public void testHealthController() {
        ResponseEntity<?> resp = healthController.getChannelsHealth();
        assertEquals(HttpStatus.OK, resp.getStatusCode());
        List<Map<String, Object>> list = (List<Map<String, Object>>) resp.getBody();
        assertNotNull(list);
        assertFalse(list.isEmpty());

        Map<String, Object> first = list.get(0);
        assertTrue(first.containsKey("channelCode"));
        assertTrue(first.containsKey("circuitState"));
        assertTrue(first.containsKey("errorRate"));
        assertTrue(first.containsKey("weight"));
    }
}
