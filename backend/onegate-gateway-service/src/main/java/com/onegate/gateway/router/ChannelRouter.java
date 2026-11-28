package com.onegate.gateway.router;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.onegate.common.api.QuotaBillingRpcService;
import com.onegate.common.dto.ModelChannelDTO;
import com.onegate.gateway.circuit.SlidingWindowCircuitBreaker;
import com.onegate.gateway.controller.MockLlmController;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.dubbo.config.annotation.DubboReference;
import org.springframework.http.*;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.RestTemplate;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BooleanSupplier;

/**
 * 多渠道动态加权路由与滑动窗口 Failover 切换引擎：
 * 1. 查询健康渠道池并执行加权负载均衡
 * 2. 结合滑动窗口熔断器隔离异常渠道（无锁 CAS 环形时间片，适配 Java 21 虚拟线程零 Pinning）
 * 3. 当主渠道返回 429/5xx 时毫秒级自动 Failover 切换备用渠道重试
 * 4. 同时支持非流式 JSON 与 OpenAI 标准 SSE 流式透传（客户端断连即时中止上游请求并估算已输出 Token）
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class ChannelRouter {

    private final RestTemplate restTemplate;
    private final MockLlmController mockLlmController;

    private final HttpClient streamingHttpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    @DubboReference(check = false)
    private QuotaBillingRpcService quotaBillingRpcService;

    private final ConcurrentHashMap<String, SlidingWindowCircuitBreaker> circuitBreakers = new ConcurrentHashMap<>();

    public SlidingWindowCircuitBreaker getCircuitBreaker(String channelCode) {
        return circuitBreakers.computeIfAbsent(channelCode, SlidingWindowCircuitBreaker::new);
    }

    /**
     * 非流式请求转发（带滑动窗口熔断与多渠道 Failover）
     */
    @SuppressWarnings("unchecked")
    public ForwardResult forwardWithFailover(String modelName, Object requestBody) {
        List<ModelChannelDTO> candidatesToTry = resolveCandidateChannels(modelName);
        if (candidatesToTry.isEmpty()) {
            return ForwardResult.builder()
                    .success(false)
                    .statusCode(503)
                    .errorMessage("未找到支持模型 [" + modelName + "] 的可用渠道")
                    .build();
        }

        for (int i = 0; i < candidatesToTry.size(); i++) {
            ModelChannelDTO channel = selectByWeight(candidatesToTry, i);
            String channelCode = channel.getChannelCode();
            SlidingWindowCircuitBreaker cb = getCircuitBreaker(channelCode);
            String targetUrl = normalizeCompletionsUrl(channel.getBaseUrl());

            log.info("[ChannelRouter] 尝试路由模型 [{}] 至渠道 [{}] (权重: {}, 状态: {}), 目标地址: {}",
                    modelName, channelCode, channel.getWeight(), cb.getState(), targetUrl);

            try {
                if (mockLlmController != null && targetUrl.contains("/mock/llm/")) {
                    Map<String, Object> bodyMap = (requestBody instanceof Map)
                            ? (Map<String, Object>) requestBody
                            : Collections.emptyMap();
                    ResponseEntity<?> mockResp = mockLlmController.mockChatCompletion(channelCode, bodyMap);

                    if (mockResp.getStatusCode().is2xxSuccessful()) {
                        cb.recordSuccess();
                        return ForwardResult.builder()
                                .success(true)
                                .channelCode(channelCode)
                                .statusCode(mockResp.getStatusCode().value())
                                .responseBody(JSON.toJSONString(mockResp.getBody()))
                                .build();
                    } else {
                        int statusCode = mockResp.getStatusCode().value();
                        cb.recordFailure(statusCode);
                        log.warn("[ChannelRouter] 渠道 [{}] 直通响应异常 (HTTP {}), Failover 切换备用渠道...", channelCode, statusCode);
                        continue;
                    }
                }

                HttpHeaders headers = new HttpHeaders();
                headers.setContentType(MediaType.APPLICATION_JSON);
                if (StringUtils.hasText(channel.getMaskedKey()) && !channel.getMaskedKey().contains("*")) {
                    headers.setBearerAuth(channel.getMaskedKey());
                }
                HttpEntity<Object> entity = new HttpEntity<>(requestBody, headers);

                ResponseEntity<String> response = restTemplate.exchange(
                        targetUrl,
                        HttpMethod.POST,
                        entity,
                        String.class
                );

                if (response.getStatusCode().is2xxSuccessful()) {
                    cb.recordSuccess();
                    return ForwardResult.builder()
                            .success(true)
                            .channelCode(channelCode)
                            .statusCode(response.getStatusCode().value())
                            .responseBody(response.getBody())
                            .build();
                } else {
                    int statusCode = response.getStatusCode().value();
                    cb.recordFailure(statusCode);
                    log.warn("[ChannelRouter] 渠道 [{}] 响应异常 (HTTP {}), Failover 切换备用渠道...", channelCode, statusCode);
                }
            } catch (HttpStatusCodeException ex) {
                int statusCode = ex.getStatusCode().value();
                cb.recordFailure(statusCode);
                log.warn("[ChannelRouter] 渠道 [{}] 抛出 HTTP {} 异常, Failover 切换备用渠道...", channelCode, statusCode);
            } catch (Exception ex) {
                cb.recordFailure(504);
                log.warn("[ChannelRouter] 渠道 [{}] 网络异常 ({}), Failover 切换备用渠道...", channelCode, ex.getMessage());
            }
        }

        return ForwardResult.builder()
                .success(false)
                .statusCode(503)
                .errorMessage("模型 [" + modelName + "] 下所有候选渠道均调用失败或处于熔断隔离状态")
                .build();
    }

    /**
     * SSE 流式转发（支持 OpenAI stream=true + stream_options.include_usage，支持客户端断连实时取消与估算计量）。
     */
    public StreamForwardResult forwardStreamWithFailover(
            String modelName,
            Map<String, Object> requestBody,
            int estimatedPromptTokens,
            MockLlmController.SseChunkWriter chunkWriter,
            BooleanSupplier cancelledSupplier) {

        List<ModelChannelDTO> candidatesToTry = resolveCandidateChannels(modelName);
        if (candidatesToTry.isEmpty()) {
            return StreamForwardResult.builder()
                    .success(false)
                    .statusCode(503)
                    .errorMessage("未找到支持模型 [" + modelName + "] 的可用渠道")
                    .build();
        }

        for (int i = 0; i < candidatesToTry.size(); i++) {
            ModelChannelDTO channel = selectByWeight(candidatesToTry, i);
            String channelCode = channel.getChannelCode();
            SlidingWindowCircuitBreaker cb = getCircuitBreaker(channelCode);
            String targetUrl = normalizeCompletionsUrl(channel.getBaseUrl());

            // 1. 本地 Mock 流式直通分支
            if (mockLlmController != null && targetUrl.contains("/mock/llm/")) {
                MockLlmController.MockStreamResult mockRes = mockLlmController.streamMockChatCompletion(
                        channelCode, requestBody, chunkWriter, cancelledSupplier
                );
                if (!mockRes.success()) {
                    cb.recordFailure(mockRes.statusCode());
                    log.warn("[ChannelRouter-SSE] Mock 渠道 [{}] 异常 (HTTP {}), Failover 切换...", channelCode, mockRes.statusCode());
                    continue;
                }
                cb.recordSuccess();
                return StreamForwardResult.builder()
                        .success(true)
                        .channelCode(channelCode)
                        .statusCode(200)
                        .actualTokens(mockRes.totalTokens())
                        .emittedTokens(mockRes.emittedTokens())
                        .abortedByClient(mockRes.abortedByClient())
                        .build();
            }

            // 2. 外部真实 OpenAI 兼容端点 SSE 流式透传（自动注入 stream_options.include_usage）
            Map<String, Object> upstreamBody = new LinkedHashMap<>(requestBody != null ? requestBody : Collections.emptyMap());
            upstreamBody.put("stream", true);
            upstreamBody.putIfAbsent("stream_options", Map.of("include_usage", true));

            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder()
                    .uri(URI.create(targetUrl))
                    .timeout(Duration.ofSeconds(60))
                    .header("Content-Type", "application/json")
                    .header("Accept", "text/event-stream")
                    .POST(HttpRequest.BodyPublishers.ofString(JSON.toJSONString(upstreamBody), StandardCharsets.UTF_8));
            if (StringUtils.hasText(channel.getMaskedKey()) && !channel.getMaskedKey().contains("*")) {
                reqBuilder.header("Authorization", "Bearer " + channel.getMaskedKey());
            }

            try {
                HttpResponse<InputStream> response = streamingHttpClient.send(
                        reqBuilder.build(), HttpResponse.BodyHandlers.ofInputStream());
                int statusCode = response.statusCode();
                if (statusCode < 200 || statusCode >= 300) {
                    try (InputStream errIn = response.body()) {
                        errIn.readAllBytes();
                    }
                    cb.recordFailure(statusCode);
                    log.warn("[ChannelRouter-SSE] 外部渠道 [{}] 响应异常 (HTTP {}), Failover 切换...", channelCode, statusCode);
                    continue;
                }

                int parsedUsageTotal = -1;
                int emittedChars = 0;
                boolean aborted = false;

                try (InputStream bodyStream = response.body();
                     BufferedReader reader = new BufferedReader(new InputStreamReader(bodyStream, StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        if (cancelledSupplier != null && cancelledSupplier.getAsBoolean()) {
                            aborted = true;
                            break;
                        }
                        if (!line.startsWith("data:")) {
                            continue;
                        }
                        String payload = line.substring(5).trim();
                        if (payload.isEmpty()) {
                            continue;
                        }
                        if ("[DONE]".equals(payload)) {
                            chunkWriter.writeChunk("[DONE]");
                            break;
                        }

                        // 解析上游末尾 usage 与增量文本字符数
                        try {
                            JSONObject chunkJson = JSON.parseObject(payload);
                            if (chunkJson != null) {
                                JSONObject usage = chunkJson.getJSONObject("usage");
                                if (usage != null && usage.containsKey("total_tokens")) {
                                    parsedUsageTotal = usage.getIntValue("total_tokens");
                                }
                                JSONArray choices = chunkJson.getJSONArray("choices");
                                if (choices != null && !choices.isEmpty()) {
                                    JSONObject delta = choices.getJSONObject(0).getJSONObject("delta");
                                    if (delta != null && delta.getString("content") != null) {
                                        emittedChars += delta.getString("content").length();
                                    }
                                }
                            }
                        } catch (Exception ignored) {
                        }

                        try {
                            chunkWriter.writeChunk(payload);
                        } catch (IOException writeEx) {
                            aborted = true;
                            break;
                        }
                    }
                }

                cb.recordSuccess();
                int estimatedCompletionTokens = emittedChars > 0 ? Math.max(1, (int) Math.ceil(emittedChars / 2.0)) : 0;
                int finalActualTokens = parsedUsageTotal >= 0
                        ? parsedUsageTotal
                        : (estimatedCompletionTokens > 0 ? estimatedPromptTokens + estimatedCompletionTokens : 0);

                return StreamForwardResult.builder()
                        .success(true)
                        .channelCode(channelCode)
                        .statusCode(200)
                        .actualTokens(finalActualTokens)
                        .emittedTokens(estimatedCompletionTokens)
                        .abortedByClient(aborted)
                        .build();
            } catch (Exception ex) {
                cb.recordFailure(504);
                log.warn("[ChannelRouter-SSE] 外部渠道 [{}] 流式调用异常 ({}), Failover 切换...", channelCode, ex.getMessage());
            }
        }

        return StreamForwardResult.builder()
                .success(false)
                .statusCode(503)
                .errorMessage("模型 [" + modelName + "] 流式转发下所有候选渠道均不可用")
                .build();
    }

    private List<ModelChannelDTO> resolveCandidateChannels(String modelName) {
        List<ModelChannelDTO> allChannels = listChannels(modelName);
        if (allChannels.isEmpty()) {
            return Collections.emptyList();
        }
        List<ModelChannelDTO> healthyCandidates = new ArrayList<>();
        List<ModelChannelDTO> openCandidates = new ArrayList<>();
        for (ModelChannelDTO ch : allChannels) {
            if (getCircuitBreaker(ch.getChannelCode()).allowRequest()) {
                healthyCandidates.add(ch);
            } else {
                openCandidates.add(ch);
            }
        }
        return healthyCandidates.isEmpty() ? openCandidates : healthyCandidates;
    }

    private String normalizeCompletionsUrl(String baseUrl) {
        if (!StringUtils.hasText(baseUrl)) {
            return "";
        }
        return baseUrl.endsWith("/v1/chat/completions") ? baseUrl : baseUrl + "/v1/chat/completions";
    }

    public List<ModelChannelDTO> listChannels(String modelName) {
        try {
            if (quotaBillingRpcService != null) {
                List<ModelChannelDTO> list = quotaBillingRpcService.listActiveChannels(modelName);
                if (list != null && !list.isEmpty()) {
                    return list;
                }
            }
        } catch (Exception e) {
            log.warn("[ChannelRouter] RPC 获取渠道列表失败, 启用本地 Mock 兜底: {}", e.getMessage());
        }

        if ("deepseek-chat".equalsIgnoreCase(modelName)) {
            return List.of(
                    ModelChannelDTO.builder()
                            .channelCode("deepseek_ch1")
                            .modelName("deepseek-chat")
                            .baseUrl("http://127.0.0.1:8080/mock/llm/deepseek_ch1")
                            .weight(80)
                            .status(1)
                            .build(),
                    ModelChannelDTO.builder()
                            .channelCode("deepseek_ch2")
                            .modelName("deepseek-chat")
                            .baseUrl("http://127.0.0.1:8080/mock/llm/deepseek_ch2")
                            .weight(20)
                            .status(1)
                            .build()
            );
        }
        return List.of(
                ModelChannelDTO.builder()
                        .channelCode("mock_ch1")
                        .modelName(modelName)
                        .baseUrl("http://127.0.0.1:8080/mock/llm/mock_ch1")
                        .weight(100)
                        .status(1)
                        .build()
        );
    }

    public List<Map<String, Object>> getChannelHealthList() {
        List<ModelChannelDTO> channels = listChannels(null);
        List<Map<String, Object>> result = new ArrayList<>();

        for (ModelChannelDTO ch : channels) {
            String code = ch.getChannelCode();
            SlidingWindowCircuitBreaker cb = getCircuitBreaker(code);

            Map<String, Object> map = new LinkedHashMap<>();
            map.put("channelCode", code);
            map.put("modelName", ch.getModelName());
            map.put("baseUrl", ch.getBaseUrl());
            map.put("weight", ch.getWeight());
            map.put("status", ch.getStatus());
            map.put("circuitState", cb.getState().name());
            map.put("errorRate", Math.round(cb.getErrorRate() * 1000.0) / 10.0);
            map.put("totalRequests", cb.getTotalRequests());
            map.put("failedRequests", cb.getFailedRequests());

            result.add(map);
        }
        return result;
    }

    private ModelChannelDTO selectByWeight(List<ModelChannelDTO> candidates, int attemptIndex) {
        if (attemptIndex >= 0 && attemptIndex < candidates.size()) {
            return candidates.get(attemptIndex);
        }
        int totalWeight = candidates.stream().mapToInt(c -> Math.max(c.getWeight(), 1)).sum();
        int randomVal = ThreadLocalRandom.current().nextInt(totalWeight);
        int current = 0;
        for (ModelChannelDTO c : candidates) {
            current += Math.max(c.getWeight(), 1);
            if (randomVal < current) {
                return c;
            }
        }
        return candidates.get(0);
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ForwardResult {
        private boolean success;
        private String channelCode;
        private int statusCode;
        private String responseBody;
        private String errorMessage;
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class StreamForwardResult {
        private boolean success;
        private String channelCode;
        private int statusCode;
        private int actualTokens;
        private int emittedTokens;
        private boolean abortedByClient;
        private String errorMessage;
    }
}
