package com.onegate.gateway.controller;

import com.alibaba.fastjson2.JSON;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * 本地低延迟大模型仿真桩与混沌故障注入端点：
 * 1. 支持动态配置上游推理延迟（默认 10ms，可调至 300ms 用于 Java 21 虚拟线程 vs 平台线程池对照压测）
 * 2. 支持非流式与 OpenAI 标准 SSE 流式分片仿真输出（含末尾 usage chunk 与客户端断连中止检测）
 * 3. 支持渠道 429 限流或 503 故障注入，触发网关熔断与自动 Failover 备用切换
 */
@RestController
@RequestMapping("/mock/llm")
@CrossOrigin(origins = "*")
@Slf4j
@RequiredArgsConstructor
public class MockLlmController {

    /**
     * 故障注入状态记录：channelCode -> 注入的 HTTP 状态码 (例如 429 或 503，0 表示健康)
     */
    private final Map<String, Integer> faultConfig = new ConcurrentHashMap<>();

    /**
     * 可动态调节的模拟上游推理延迟（毫秒），默认 10ms，压测虚拟线程时可设为 300ms
     */
    private final AtomicInteger simulatedDelayMs = new AtomicInteger(10);

    @FunctionalInterface
    public interface SseChunkWriter {
        void writeChunk(String sseDataPayload) throws IOException;
    }

    public record MockStreamResult(
            boolean success,
            int statusCode,
            int totalTokens,
            int emittedTokens,
            boolean abortedByClient,
            String errorMessage
    ) {}

    public Integer getFaultStatus(String channelCode) {
        return faultConfig.get(channelCode);
    }

    public int getSimulatedDelayMs() {
        return simulatedDelayMs.get();
    }

    /**
     * 动态调整模拟上游推理延迟：POST /mock/llm/config/delay?delayMs=300
     */
    @PostMapping("/config/delay")
    public ResponseEntity<?> setSimulatedDelay(@RequestParam("delayMs") int delayMs) {
        int clamped = Math.clamp(delayMs, 0, 5000);
        simulatedDelayMs.set(clamped);
        log.info("[MockLLM] 模拟上游推理延迟已调整为 {} ms", clamped);
        return ResponseEntity.ok(Map.of("success", true, "delayMs", clamped));
    }

    /**
     * 大模型非流式对话仿真端点：/mock/llm/{channelCode}/v1/chat/completions
     */
    @PostMapping("/{channelCode}/v1/chat/completions")
    public ResponseEntity<?> mockChatCompletion(
            @PathVariable("channelCode") String channelCode,
            @RequestBody(required = false) Map<String, Object> requestBody) {

        Integer faultStatus = faultConfig.get(channelCode);
        if (faultStatus != null && faultStatus > 0) {
            log.warn("[MockLLM] 渠道 [{}] 命中故障注入 (HTTP {}), 模拟拒绝服务", channelCode, faultStatus);
            Map<String, Object> errResp = Map.of(
                    "error", Map.of(
                            "message", "Upstream model rate limit / fault injected (HTTP " + faultStatus + ")",
                            "type", "upstream_error",
                            "code", faultStatus
                    )
            );
            return ResponseEntity.status(faultStatus).body(errResp);
        }

        int delay = simulatedDelayMs.get();
        if (delay > 0) {
            try {
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        int actualTokens = ThreadLocalRandom.current().nextInt(120, 321);
        int promptTokens = 50;
        int completionTokens = actualTokens - promptTokens;

        String modelName = requestBody != null && requestBody.get("model") != null
                ? requestBody.get("model").toString()
                : "deepseek-chat";

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("id", "chatcmpl-mock-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16));
        response.put("object", "chat.completion");
        response.put("created", System.currentTimeMillis() / 1000);
        response.put("model", modelName);
        response.put("channel", channelCode);

        Map<String, Object> message = new LinkedHashMap<>();
        message.put("role", "assistant");
        message.put("content", "【OneGate Mock 响应 - 命中渠道: " + channelCode + "】这是一条由 OneGate 高并发网关加权路由并成功返回的推理结果。");

        response.put("choices", List.of(Map.of(
                "index", 0,
                "message", message,
                "finish_reason", "stop"
        )));

        response.put("usage", Map.of(
                "prompt_tokens", promptTokens,
                "completion_tokens", completionTokens,
                "total_tokens", actualTokens
        ));

        return ResponseEntity.ok(response);
    }

    /**
     * 进程内 SSE 流式推理仿真（兼容 OpenAI stream=true + include_usage 末包协议，支持客户端断连实时中止）。
     */
    public MockStreamResult streamMockChatCompletion(
            String channelCode,
            Map<String, Object> requestBody,
            SseChunkWriter chunkWriter,
            BooleanSupplier cancelledSupplier) {

        Integer faultStatus = faultConfig.get(channelCode);
        if (faultStatus != null && faultStatus > 0) {
            return new MockStreamResult(false, faultStatus, 0, 0, false,
                    "Upstream fault injected (HTTP " + faultStatus + ")");
        }

        String modelName = requestBody != null && requestBody.get("model") != null
                ? requestBody.get("model").toString()
                : "deepseek-chat";
        String completionId = "chatcmpl-stream-" + UUID.randomUUID().toString().replace("-", "").substring(0, 14);
        long created = System.currentTimeMillis() / 1000;

        List<String> deltas = List.of(
                "【OneGate 流式响应 - ",
                "渠道: " + channelCode + "】",
                "已通过多级短路、",
                "Redis Lua 预冻结与",
                "滑动窗口路由安全输出。"
        );

        int promptTokens = 50;
        int tokensPerChunk = 25;
        int emittedCompletionTokens = 0;
        int perChunkDelay = Math.max(2, simulatedDelayMs.get() / Math.max(1, deltas.size()));

        for (int i = 0; i < deltas.size(); i++) {
            if (cancelledSupplier != null && cancelledSupplier.getAsBoolean()) {
                int partialTotal = emittedCompletionTokens > 0 ? promptTokens + emittedCompletionTokens : 0;
                return new MockStreamResult(true, 200, partialTotal, emittedCompletionTokens, true, "client_disconnected");
            }
            if (perChunkDelay > 0) {
                try {
                    Thread.sleep(perChunkDelay);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    int partialTotal = emittedCompletionTokens > 0 ? promptTokens + emittedCompletionTokens : 0;
                    return new MockStreamResult(true, 200, partialTotal, emittedCompletionTokens, true, "interrupted");
                }
            }

            Map<String, Object> chunk = new LinkedHashMap<>();
            chunk.put("id", completionId);
            chunk.put("object", "chat.completion.chunk");
            chunk.put("created", created);
            chunk.put("model", modelName);
            chunk.put("choices", List.of(Map.of(
                    "index", 0,
                    "delta", Map.of("content", deltas.get(i)),
                    "finish_reason", i == deltas.size() - 1 ? "stop" : ""
            )));

            try {
                chunkWriter.writeChunk(JSON.toJSONString(chunk));
                emittedCompletionTokens += tokensPerChunk;
            } catch (IOException ioEx) {
                int partialTotal = emittedCompletionTokens > 0 ? promptTokens + emittedCompletionTokens : 0;
                return new MockStreamResult(true, 200, partialTotal, emittedCompletionTokens, true, ioEx.getMessage());
            }
        }

        int totalTokens = promptTokens + emittedCompletionTokens;
        Map<String, Object> usageChunk = new LinkedHashMap<>();
        usageChunk.put("id", completionId);
        usageChunk.put("object", "chat.completion.chunk");
        usageChunk.put("created", created);
        usageChunk.put("model", modelName);
        usageChunk.put("choices", List.of());
        usageChunk.put("usage", Map.of(
                "prompt_tokens", promptTokens,
                "completion_tokens", emittedCompletionTokens,
                "total_tokens", totalTokens
        ));
        try {
            chunkWriter.writeChunk(JSON.toJSONString(usageChunk));
            chunkWriter.writeChunk("[DONE]");
        } catch (IOException ioEx) {
            return new MockStreamResult(true, 200, totalTokens, emittedCompletionTokens, true, ioEx.getMessage());
        }

        return new MockStreamResult(true, 200, totalTokens, emittedCompletionTokens, false, null);
    }

    /**
     * 故障注入开关：POST /mock/llm/{channelCode}/fault
     */
    @PostMapping("/{channelCode}/fault")
    public ResponseEntity<?> setFault(
            @PathVariable("channelCode") String channelCode,
            @RequestParam(value = "enabled", defaultValue = "true") Boolean enabled,
            @RequestParam(value = "statusCode", defaultValue = "429") Integer statusCode,
            @RequestBody(required = false) Map<String, Object> body) {

        if (body != null) {
            if (body.get("enabled") != null) {
                enabled = Boolean.parseBoolean(body.get("enabled").toString());
            }
            if (body.get("statusCode") != null) {
                statusCode = Integer.parseInt(body.get("statusCode").toString());
            }
        }

        if (Boolean.TRUE.equals(enabled)) {
            faultConfig.put(channelCode, statusCode);
            log.warn("[MockLLM] 已对渠道 [{}] 启用故障注入: HTTP {}", channelCode, statusCode);
        } else {
            faultConfig.remove(channelCode);
            log.info("[MockLLM] 已解除渠道 [{}] 的故障注入，恢复健康", channelCode);
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("success", true);
        result.put("channelCode", channelCode);
        result.put("faultEnabled", enabled);
        result.put("statusCode", enabled ? statusCode : 200);
        result.put("message", enabled ? "故障注入已生效 (HTTP " + statusCode + ")" : "故障已清除");
        return ResponseEntity.ok(result);
    }

    @GetMapping("/fault/list")
    public ResponseEntity<?> listFaults() {
        return ResponseEntity.ok(faultConfig);
    }
}
