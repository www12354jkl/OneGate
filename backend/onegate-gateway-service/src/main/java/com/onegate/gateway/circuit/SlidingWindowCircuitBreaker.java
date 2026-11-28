package com.onegate.gateway.circuit;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 纯自研轻量级高性能秒级滑动窗口熔断器 (基于时间片滑动窗口)
 * 状态机流转：
 * CLOSED  --(错误率 >= 50% 且请求数 >= 5)--> OPEN
 * OPEN    --(冷却 5 秒到期)----------------> HALF_OPEN
 * HALF_OPEN --(试探请求成功)--------------> CLOSED
 * HALF_OPEN --(试探请求失败)--------------> OPEN
 */
@Slf4j
public class SlidingWindowCircuitBreaker {

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    @Getter
    private final String channelCode;

    /**
     * 滑动窗口大小 (秒)
     */
    private final int windowSeconds;

    /**
     * 最小评估请求数 (样本不足不触发熔断)
     */
    private final int minRequests;

    /**
     * 熔断错误率阈值 (例如 0.50 代表 50%)
     */
    private final double errorRateThreshold;

    /**
     * 熔断后冷却重试等待时间 (毫秒)，默认 5000ms
     */
    private final long recoveryTimeoutMs;

    private final AtomicReference<State> state = new AtomicReference<>(State.CLOSED);
    private final AtomicLong lastStateChangeTime = new AtomicLong(System.currentTimeMillis());

    /**
     * 秒级桶统计环形数组
     */
    private final Bucket[] buckets;

    public SlidingWindowCircuitBreaker(String channelCode) {
        this(channelCode, 10, 5, 0.50, 5000);
    }

    public SlidingWindowCircuitBreaker(String channelCode, int windowSeconds, int minRequests, double errorRateThreshold, long recoveryTimeoutMs) {
        this.channelCode = channelCode;
        this.windowSeconds = windowSeconds;
        this.minRequests = minRequests;
        this.errorRateThreshold = errorRateThreshold;
        this.recoveryTimeoutMs = recoveryTimeoutMs;

        this.buckets = new Bucket[windowSeconds];
        for (int i = 0; i < windowSeconds; i++) {
            this.buckets[i] = new Bucket();
        }
    }

    /**
     * 检查当前渠道是否允许放行流量
     */
    public boolean allowRequest() {
        State current = state.get();
        if (current == State.CLOSED) {
            return true;
        }

        long now = System.currentTimeMillis();
        if (current == State.OPEN) {
            if (now - lastStateChangeTime.get() >= recoveryTimeoutMs) {
                // 冷却期已过，原子流转为 HALF_OPEN 放行试探请求
                if (state.compareAndSet(State.OPEN, State.HALF_OPEN)) {
                    lastStateChangeTime.set(now);
                    log.info("[CircuitBreaker] 渠道 {} 冷却到期，状态流转: OPEN -> HALF_OPEN (开始试探)", channelCode);
                    return true;
                }
            }
            return false;
        }

        // HALF_OPEN 状态允许试探流量
        return true;
    }

    /**
     * 记录一次调用成功
     */
    public void recordSuccess() {
        getCurrentBucket().successCount.incrementAndGet();

        State current = state.get();
        if (current == State.HALF_OPEN) {
            if (state.compareAndSet(State.HALF_OPEN, State.CLOSED)) {
                lastStateChangeTime.set(System.currentTimeMillis());
                resetBuckets();
                log.info("[CircuitBreaker] 渠道 {} 试探成功，状态流转: HALF_OPEN -> CLOSED (熔断恢复)", channelCode);
            }
        }
    }

    /**
     * 记录一次调用失败 (如 429 限流、5xx 服务不可用或网络异常)
     */
    public void recordFailure(int httpStatus) {
        getCurrentBucket().failureCount.incrementAndGet();

        State current = state.get();
        if (current == State.HALF_OPEN) {
            if (state.compareAndSet(State.HALF_OPEN, State.OPEN)) {
                lastStateChangeTime.set(System.currentTimeMillis());
                log.warn("[CircuitBreaker] 渠道 {} 试探失败 (HTTP {}), 状态流转: HALF_OPEN -> OPEN (重新熔断)", channelCode, httpStatus);
            }
            return;
        }

        if (current == State.CLOSED) {
            Metrics metrics = calculateMetrics();
            if (metrics.total >= minRequests && metrics.errorRate >= errorRateThreshold) {
                if (state.compareAndSet(State.CLOSED, State.OPEN)) {
                    lastStateChangeTime.set(System.currentTimeMillis());
                    log.error("[CircuitBreaker] 渠道 {} 错误率触发熔断! 当前错误率: {:.1f}% (失败/总计: {}/{}), 状态流转: CLOSED -> OPEN",
                            channelCode, metrics.errorRate * 100, metrics.failed, metrics.total);
                }
            }
        }
    }

    public State getState() {
        // 如果处于 OPEN 但已超过冷却时间，读取时进行预判
        State current = state.get();
        if (current == State.OPEN && System.currentTimeMillis() - lastStateChangeTime.get() >= recoveryTimeoutMs) {
            return State.HALF_OPEN;
        }
        return current;
    }

    public double getErrorRate() {
        return calculateMetrics().errorRate;
    }

    public long getTotalRequests() {
        return calculateMetrics().total;
    }

    public long getFailedRequests() {
        return calculateMetrics().failed;
    }

    public void forceOpen() {
        state.set(State.OPEN);
        lastStateChangeTime.set(System.currentTimeMillis());
        log.warn("[CircuitBreaker] 渠道 {} 强制设为 OPEN", channelCode);
    }

    public void forceClose() {
        state.set(State.CLOSED);
        lastStateChangeTime.set(System.currentTimeMillis());
        resetBuckets();
        log.info("[CircuitBreaker] 渠道 {} 强制设为 CLOSED", channelCode);
    }

    public void reset() {
        forceClose();
    }

    private Bucket getCurrentBucket() {
        long currentSec = System.currentTimeMillis() / 1000;
        int idx = (int) (currentSec % windowSeconds);
        Bucket bucket = buckets[idx];
        bucket.refresh(currentSec);
        return bucket;
    }

    private void resetBuckets() {
        long currentSec = System.currentTimeMillis() / 1000;
        for (Bucket b : buckets) {
            b.clear(currentSec);
        }
    }

    private Metrics calculateMetrics() {
        long currentSec = System.currentTimeMillis() / 1000;
        long totalSuccess = 0;
        long totalFailure = 0;

        for (Bucket b : buckets) {
            if (currentSec - b.timestamp.get() < windowSeconds) {
                totalSuccess += b.successCount.get();
                totalFailure += b.failureCount.get();
            }
        }

        long total = totalSuccess + totalFailure;
        double errorRate = total > 0 ? (double) totalFailure / total : 0.0;
        return new Metrics(total, totalFailure, errorRate);
    }

    private static class Bucket {
        final AtomicLong timestamp = new AtomicLong(0);
        final AtomicInteger successCount = new AtomicInteger(0);
        final AtomicInteger failureCount = new AtomicInteger(0);

        void refresh(long currentSec) {
            long prev = timestamp.get();
            if (prev != currentSec) {
                if (timestamp.compareAndSet(prev, currentSec)) {
                    successCount.set(0);
                    failureCount.set(0);
                }
            }
        }

        void clear(long currentSec) {
            timestamp.set(currentSec);
            successCount.set(0);
            failureCount.set(0);
        }
    }

    private static class Metrics {
        final long total;
        final long failed;
        final double errorRate;

        Metrics(long total, long failed, double errorRate) {
            this.total = total;
            this.failed = failed;
            this.errorRate = errorRate;
        }
    }
}
