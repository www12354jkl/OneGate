package com.onegate.gateway.controller;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.onegate.common.api.QuotaBillingRpcService;
import com.onegate.common.constant.RabbitMqConstants;
import com.onegate.common.dto.*;
import com.onegate.gateway.circuit.SlidingWindowCircuitBreaker;
import com.onegate.gateway.router.ChannelRouter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * OneGate 网关核心升级单元测试（零外部中间件依赖）：
 * 覆盖 Fail-Close 防资损、Prompt+max_tokens 联合预冻结、SSE 流式透传结算、客户端断连即时止损、CAS 滑动窗口熔断状态机。
 */
class GatewayUpgradeUnitTest {

    private Cache<String, Boolean> shortCircuitCache;
    private Cache<String, TenantAuthDTO> tenantAuthCache;
    private MockLlmController mockLlmController;
    private ChannelRouter channelRouter;
    private List<Object> publishedMessages;
    private List<String> publishedRoutingKeys;
    private ChatCompletionController controller;

    @BeforeEach
    void setUp() {
        shortCircuitCache = Caffeine.newBuilder().expireAfterWrite(5, TimeUnit.SECONDS).build();
        tenantAuthCache = Caffeine.newBuilder().expireAfterWrite(60, TimeUnit.SECONDS).build();
        mockLlmController = new MockLlmController();
        mockLlmController.setSimulatedDelay(0);
        channelRouter = new ChannelRouter(new RestTemplate(), mockLlmController);

        publishedMessages = new ArrayList<>();
        publishedRoutingKeys = new ArrayList<>();
        RabbitTemplate stubRabbit = new RabbitTemplate() {
            @Override
            public void convertAndSend(String exchange, String routingKey, Object object) {
                publishedRoutingKeys.add(routingKey);
                publishedMessages.add(object);
            }
        };

        controller = new ChatCompletionController(shortCircuitCache, tenantAuthCache, channelRouter, stubRabbit);
    }

    private QuotaBillingRpcService stubBillingSuccess() {
        return new QuotaBillingRpcService() {
            @Override
            public PreFreezeResult preFreezeQuota(PreFreezeRequest request) {
                return PreFreezeResult.success(request.getReqId());
            }

            @Override
            public TenantAuthDTO getTenantByApiKey(String apiKey) {
                return TenantAuthDTO.builder().tenantId("tenant_001").apiKey(apiKey).status(1).rpmLimit(1000).build();
            }

            @Override
            public List<ModelChannelDTO> listActiveChannels(String modelName) {
                return Collections.emptyList();
            }

            @Override
            public SettleQuotaResponse settleQuota(SettleQuotaRequest request) {
                return SettleQuotaResponse.success(request.getReqId(), 0);
            }

            @Override
            public RollbackQuotaResponse rollbackQuota(RollbackQuotaRequest request) {
                return RollbackQuotaResponse.success(request.getReqId(), 0);
            }

            @Override
            public TenantAccountDTO getTenantAccount(String tenantId) {
                return null;
            }
        };
    }

    @Test
    @DisplayName("测试1：计费 RPC 不可用时默认 FAIL_CLOSE 拒绝放行以防资损")
    void testBillingFailCloseByDefault() {
        controller.configureForTest(null, "FAIL_CLOSE");
        ResponseEntity<?> resp = controller.chatCompletions(
                "Bearer sk-onegate-001",
                Map.of("model", "deepseek-chat", "max_tokens", 500)
        );
        Assertions.assertEquals(HttpStatus.SERVICE_UNAVAILABLE, resp.getStatusCode());
    }

    @Test
    @DisplayName("测试2：长 RAG Prompt 预冻结联合估算（prompt_tokens + max_tokens）")
    void testLongRagPromptFreezeEstimation() {
        String longRagContext = "国家标准TC260-003语料安全抽检要求条款内容。".repeat(40);
        Map<String, Object> body = Map.of(
                "model", "deepseek-chat",
                "max_tokens", 500,
                "messages", List.of(Map.of("role", "user", "content", longRagContext))
        );
        int promptEst = controller.estimatePromptTokens(body);
        int freezeTokens = controller.calculateFreezeTokens(body, promptEst);

        Assertions.assertTrue(promptEst > 400, "长上下文应估算出合理 Prompt Token 数");
        Assertions.assertEquals(promptEst + 500, freezeTokens, "长上下文预冻结应覆盖 Prompt + max_tokens");
    }

    @Test
    @DisplayName("测试3：SSE stream=true 全链路流式转发与末尾 usage 异步多退少补结算")
    void testSseStreamingForwardAndAsyncSettle() throws Exception {
        controller.configureForTest(stubBillingSuccess(), "FAIL_CLOSE");

        ResponseEntity<?> resp = controller.chatCompletions(
                "Bearer sk-onegate-001",
                Map.of("model", "deepseek-chat", "max_tokens", 500, "stream", true)
        );

        Assertions.assertEquals(HttpStatus.OK, resp.getStatusCode());
        Assertions.assertEquals(MediaType.TEXT_EVENT_STREAM, resp.getHeaders().getContentType());
        Assertions.assertInstanceOf(StreamingResponseBody.class, resp.getBody());

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        ((StreamingResponseBody) resp.getBody()).writeTo(baos);
        String sseText = baos.toString(StandardCharsets.UTF_8);

        Assertions.assertTrue(sseText.contains("data: "), "应输出标准 OpenAI SSE data 帧");
        Assertions.assertTrue(sseText.contains("data: [DONE]"), "应以 [DONE] 帧收尾");
        Assertions.assertEquals(1, publishedMessages.size(), "流式结束应精确投递 1 条结算消息");
        Assertions.assertEquals(RabbitMqConstants.SETTLE_ROUTING_KEY, publishedRoutingKeys.get(0));

        SettleMessage settle = (SettleMessage) publishedMessages.get(0);
        Assertions.assertEquals(500, settle.getFrozenTokens());
        Assertions.assertEquals(175, settle.getActualTokens(), "50 prompt + 5*25 completion 应实耗 175 Token");
    }

    @Test
    @DisplayName("测试4：SSE 客户端中途断连立即中止上游并按已输出分片部分结算")
    void testSseClientDisconnectAbortAndPartialSettle() throws Exception {
        controller.configureForTest(stubBillingSuccess(), "FAIL_CLOSE");

        ResponseEntity<?> resp = controller.chatCompletions(
                "Bearer sk-onegate-001",
                Map.of("model", "deepseek-chat", "max_tokens", 500, "stream", true)
        );

        AtomicInteger writes = new AtomicInteger(0);
        OutputStream failingStream = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw new IOException("Broken pipe");
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                // 允许前 2 个分片成功写出，第 3 个分片模拟客户端断连
                if (writes.incrementAndGet() >= 3) {
                    throw new IOException("Connection reset by peer");
                }
            }
        };

        ((StreamingResponseBody) resp.getBody()).writeTo(failingStream);

        Assertions.assertEquals(1, publishedMessages.size(), "中途断连后必须触发一次结清动作防止额度悬挂");
        Assertions.assertEquals(RabbitMqConstants.SETTLE_ROUTING_KEY, publishedRoutingKeys.get(0));
        SettleMessage partialSettle = (SettleMessage) publishedMessages.get(0);
        Assertions.assertEquals(100, partialSettle.getActualTokens(), "仅写出 2 个分片(2*25) + 50 prompt = 100 Token");
    }

    @Test
    @DisplayName("测试5：CAS 环形时间片滑动窗口熔断器状态流转 (CLOSED -> OPEN -> HALF_OPEN -> CLOSED)")
    void testSlidingWindowCircuitBreakerTransitions() throws InterruptedException {
        SlidingWindowCircuitBreaker cb = new SlidingWindowCircuitBreaker("test_ch", 10, 5, 0.5, 80);
        Assertions.assertEquals(SlidingWindowCircuitBreaker.State.CLOSED, cb.getState());

        for (int i = 0; i < 5; i++) {
            cb.recordFailure(429);
        }
        Assertions.assertEquals(SlidingWindowCircuitBreaker.State.OPEN, cb.getState());
        Assertions.assertFalse(cb.allowRequest(), "熔断期间应拦截请求");

        Thread.sleep(100);
        Assertions.assertTrue(cb.allowRequest(), "冷却期过后应进入 HALF_OPEN 放行试探流量");
        Assertions.assertEquals(SlidingWindowCircuitBreaker.State.HALF_OPEN, cb.getState());

        cb.recordSuccess();
        Assertions.assertEquals(SlidingWindowCircuitBreaker.State.CLOSED, cb.getState());
    }
}
