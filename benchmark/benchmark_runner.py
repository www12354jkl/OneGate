#!/usr/bin/env python3
"""
OneGate Concurrency Benchmark & Golden Reconcile Runner
-------------------------------------------------------
Executes:
1. Scenario A: 50 concurrent requests competing for the last 500 tokens (100% Zero-Overdraft & Short-Circuit validation).
2. Scenario B: 1000 concurrent requests end-to-end multi-refund billing & async MQ settlement stress test.
3. Post-Test: Golden Reconcile Equation validation (init_quota == redis_avail + redis_frozen + sum(settled_actual_tokens)).
"""

import time
import json
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor, as_completed
import statistics

GATEWAY_URL = "http://127.0.0.1:8080"
BILLING_URL = "http://127.0.0.1:8081"
API_KEY = "sk-onegate-001"
TENANT_ID = "tenant_001"

def http_post(url, data=None, headers=None):
    if headers is None:
        headers = {}
    if data is not None and isinstance(data, dict):
        payload = json.dumps(data).encode("utf-8")
        headers["Content-Type"] = "application/json"
    elif data is not None and isinstance(data, bytes):
        payload = data
    else:
        payload = None

    req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            return response.getcode(), json.loads(response.read().decode("utf-8")), response.headers
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8")
        try:
            parsed = json.loads(body)
        except Exception:
            parsed = {"raw": body}
        return e.code, parsed, e.headers
    except Exception as e:
        return 599, {"error": str(e)}, {}

def http_get(url, headers=None):
    if headers is None:
        headers = {}
    req = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            return response.getcode(), json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8")
        try:
            parsed = json.loads(body)
        except Exception:
            parsed = {"raw": body}
        return e.code, parsed
    except Exception as e:
        return 599, {"error": str(e)}

def reset_tenant(quota=10000, rpm_limit=100000):
    url = f"{BILLING_URL}/admin/tenant/reset-quota?tenantId={TENANT_ID}&quota={quota}&rpmLimit={rpm_limit}"
    code, res, _ = http_post(url)
    # Clear gateway short circuit cache
    http_post(f"{GATEWAY_URL}/v1/gateway/short-circuit/clear")
    return code == 200

def get_reconciliation():
    code, res = http_get(f"{BILLING_URL}/admin/reconcile/{TENANT_ID}")
    return res

def send_chat_completion(idx=0, max_tokens=500):
    payload = {
        "model": "deepseek-chat",
        "messages": [{"role": "user", "content": f"benchmark request #{idx}"}],
        "max_tokens": max_tokens
    }
    headers = {
        "Authorization": f"Bearer {API_KEY}",
        "Content-Type": "application/json"
    }
    t0 = time.perf_counter()
    code, resp, _ = http_post(f"{GATEWAY_URL}/v1/chat/completions", data=payload, headers=headers)
    duration_ms = (time.perf_counter() - t0) * 1000
    return code, resp, duration_ms

def run_scenario_a():
    print("\n" + "=" * 70)
    print("▶ 运行测试场景 A: 50 并发抢最后 500 Token 临界额度 (100% 零超卖与本地短路)")
    print("=" * 70)

    # 1. 重置额度为 500 Tokens
    print("[1/3] 重置租户配额为 500 Tokens, 清空本地短路缓存...")
    assert reset_tenant(quota=500, rpm_limit=1000), "重置配额失败"
    time.sleep(0.5)

    # 2. 50 并发线程瞬间发起请求 (每个请求 max_tokens=500)
    concurrency = 50
    print(f"[2/3] 瞬间并发发射 {concurrency} 个请求 (每个申请 max_tokens=500)...")
    results = []
    t_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(send_chat_completion, i, 500) for i in range(concurrency)]
        for f in as_completed(futures):
            results.append(f.result())
    t_total = time.perf_counter() - t_start

    status_counts = {}
    latencies_200 = []
    latencies_402 = []
    for code, resp, d in results:
        status_counts[code] = status_counts.get(code, 0) + 1
        if code == 200:
            latencies_200.append(d)
        elif code == 402:
            latencies_402.append(d)

    print(f"     => 发射耗时: {t_total:.3f}s")
    print(f"     => HTTP 响应状态码分布: {status_counts}")
    success_count = status_counts.get(200, 0)
    rejected_count = status_counts.get(402, 0)
    print(f"     => 成功获配额请求数: {success_count} (预期严格 == 1)")
    print(f"     => 拦截拒绝请求数: {rejected_count} (预期严格 == 49)")

    # 3. 验证本地 Caffeine 欠费短路拦截耗时
    if latencies_402:
        print(f"     => 402 拒绝请求耗时统计: 最小={min(latencies_402):.2f}ms, P50={statistics.median(latencies_402):.2f}ms (验证 <0.1ms 级极速短路)")

    # 4. 验证账户状态绝不透支
    recon = get_reconciliation()
    print("[3/3] 验证账户实时状态:")
    print(f"     => initQuota={recon.get('initQuota')}, redisAvail={recon.get('redisAvail')}, redisFrozen={recon.get('redisFrozen')}, sumSettled={recon.get('settledActualTokens')}")
    print(f"     => diffTokens={recon.get('diffTokens')} (是否透支: {'❌ 产生透支' if recon.get('redisAvail', 0) < 0 else '✅ 无透支, 严格 >= 0'})")

    assert success_count == 1, f"预期恰好 1 笔成功，实际: {success_count}"
    assert rejected_count == 49, f"预期 49 笔拒绝，实际: {rejected_count}"
    assert recon.get("redisAvail", 0) >= 0, "可用额度发生透支（产生负数）！"
    print("✅ 场景 A 验收通过: 50 并发抢最后 500 Token 做到 100% 零超卖与本地欠费短路！")

def run_scenario_b():
    print("\n" + "=" * 70)
    print("▶ 运行测试场景 B: 1000 并发全链路多退少补压测 (50并发 x 20轮)")
    print("=" * 70)

    total_requests = 1000
    concurrency = 50
    init_quota = 1000000

    print(f"[1/4] 初始化租户配额为 {init_quota:,} Tokens, RPM 限制为 100,000...")
    assert reset_tenant(quota=init_quota, rpm_limit=100000), "重置配额失败"
    time.sleep(0.5)

    print(f"[2/4] 启动 {concurrency} 线程池执行 {total_requests} 笔真实请求 (每次预冻结 500 Token)...")
    latencies = []
    status_counts = {}
    actual_tokens_list = []

    t_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(send_chat_completion, i, 500) for i in range(total_requests)]
        for f in as_completed(futures):
            code, resp, duration = f.result()
            latencies.append(duration)
            status_counts[code] = status_counts.get(code, 0) + 1
            if code == 200 and "usage" in resp:
                actual_tokens_list.append(resp["usage"].get("total_tokens", 0))

    total_time = time.perf_counter() - t_start
    qps = total_requests / total_time

    latencies.sort()
    avg_lat = statistics.mean(latencies)
    p50_lat = statistics.median(latencies)
    p90_lat = latencies[int(len(latencies) * 0.90)]
    p99_lat = latencies[int(len(latencies) * 0.99)]

    print(f"[3/4] 压测性能指标统计:")
    print(f"     => 总请求数: {total_requests}")
    print(f"     => 总耗时: {total_time:.2f} s")
    print(f"     => 吞吐量 (QPS): {qps:.1f} req/s")
    print(f"     => HTTP 响应分布: {status_counts}")
    print(f"     => 平均响应耗时: {avg_lat:.2f} ms")
    print(f"     => P50 延迟: {p50_lat:.2f} ms")
    print(f"     => P90 延迟: {p90_lat:.2f} ms")
    print(f"     => P99 延迟: {p99_lat:.2f} ms")

    # 3. 等待 RabbitMQ 异步结算消息完全消费完毕
    print("[4/4] 等待 RabbitMQ 异步结算队列完全排空落库 (3秒)...")
    time.sleep(3.0)

    # 4. 黄金对账核验
    recon = get_reconciliation()
    print("\n" + "-" * 70)
    print("📊 黄金对账核验结果 (Golden Reconcile Equation Verification):")
    print(f"   * 初始总配额 (initQuota)        : {recon.get('initQuota'):>10} Tokens")
    print(f"   * Redis 当前可用额度 (redisAvail): {recon.get('redisAvail'):>10} Tokens")
    print(f"   * Redis 当前冻结额度 (redisFrozen: {recon.get('redisFrozen'):>10} Tokens (应归零)")
    print(f"   * MySQL 累计实耗 (sumSettled)   : {recon.get('settledActualTokens'):>10} Tokens")
    print(f"   * 计算总和 (Avail+Frozen+Used)  : {recon.get('totalCalculated'):>10} Tokens")
    print(f"   * 差额 (diffTokens)             : {recon.get('diffTokens'):>10} Tokens")
    print(f"   * 流水总笔数 (ledgerCount)      : {recon.get('ledgerCount'):>10} 笔")
    print(f"   * 恒等式校验结果 (balanced)     : {'🟢 TRUE (账实完全守恒)' if recon.get('balanced') else '🔴 FALSE (存在记账偏差)'}")
    print("-" * 70)

    assert recon.get("balanced") is True, f"黄金对账不平衡! diffTokens={recon.get('diffTokens')}"
    assert recon.get("diffTokens") == 0, f"差额不为 0: {recon.get('diffTokens')}"
    assert recon.get("redisFrozen") == 0, f"冻结额度未完全归零: {recon.get('redisFrozen')}"
    assert recon.get("ledgerCount") == total_requests, f"流水总数不一致: 预期 {total_requests}, 实际 {recon.get('ledgerCount')}"

    print("🎉 场景 B 验收通过: 1000 并发全链路多退少补完成，黄金对账 0 偏差完全守恒！\n")

if __name__ == "__main__":
    print("======================================================================")
    print("🚀 OneGate 高并发 AI 网关与实时计费限流中台 - Stage 5 压测验收")
    print("======================================================================")
    try:
        run_scenario_a()
        run_scenario_b()
        print("🏆 所有压测与黄金对账验收场景 100% 通过！")
    except Exception as e:
        print(f"\n❌ 验收失败: {e}")
        raise
