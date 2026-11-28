"""
OneGate Java 21 虚拟线程 vs 传统平台线程池 并发压测对比脚本
用法：
  1. 启动 OneGate 网关（先关闭虚拟线程：ONEGATE_VIRTUAL_THREADS=false，再开启：ONEGATE_VIRTUAL_THREADS=true）
  2. 运行: python benchmark/virtual_thread_benchmark.py --delay-ms 300 --concurrency 500 --total 1000 --stream
"""

import argparse
import asyncio
import statistics
import time

import httpx


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((p / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


async def run_benchmark(base_url: str, api_key: str, delay_ms: int, concurrency: int, total: int, stream: bool) -> None:
    async with httpx.AsyncClient(timeout=30.0) as client:
        # 1. 设置上游模拟推理延迟（真实还原大模型 I/O 阻塞场景）
        await client.post(f"{base_url}/mock/llm/config/delay", params={"delayMs": delay_ms})
        print(f"已配置 Mock 上游推理延迟: {delay_ms} ms | 并发数: {concurrency} | 总请求: {total} | SSE流式: {stream}")

        sem = asyncio.Semaphore(concurrency)
        latencies_ms: list[float] = []
        status_counts: dict[int, int] = {}

        async def _one_req() -> None:
            async with sem:
                t0 = time.perf_counter()
                payload = {
                    "model": "deepseek-chat",
                    "max_tokens": 200,
                    "stream": stream,
                    "messages": [{"role": "user", "content": "OneGate 虚拟线程吞吐压测"}],
                }
                headers = {"Authorization": f"Bearer {api_key}"}
                if stream:
                    async with client.stream("POST", f"{base_url}/v1/chat/completions", json=payload, headers=headers) as resp:
                        async for _ in resp.aiter_lines():
                            pass
                        code = resp.status_code
                else:
                    resp = await client.post(f"{base_url}/v1/chat/completions", json=payload, headers=headers)
                    code = resp.status_code
                latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                status_counts[code] = status_counts.get(code, 0) + 1

        start_wall = time.perf_counter()
        await asyncio.gather(*(_one_req() for _ in range(total)))
        wall_sec = time.perf_counter() - start_wall

        tps = total / max(wall_sec, 1e-6)
        print("=" * 68)
        print(f"总耗时: {wall_sec:.2f}s | 吞吐 TPS: {tps:.1f} req/s | 状态码分布: {status_counts}")
        print(
            f"延迟统计: Avg={statistics.mean(latencies_ms):.1f}ms | "
            f"P50={percentile(latencies_ms, 50):.1f}ms | "
            f"P95={percentile(latencies_ms, 95):.1f}ms | "
            f"P99={percentile(latencies_ms, 99):.1f}ms"
        )
        print("=" * 68)


def main() -> None:
    parser = argparse.ArgumentParser(description="OneGate Java 21 虚拟线程吞吐对照压测")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--api-key", default="sk-onegate-001")
    parser.add_argument("--delay-ms", type=int, default=300)
    parser.add_argument("--concurrency", type=int, default=500)
    parser.add_argument("--total", type=int, default=1000)
    parser.add_argument("--stream", action="store_true")
    args = parser.parse_args()
    asyncio.run(run_benchmark(args.base_url, args.api_key, args.delay_ms, args.concurrency, args.total, args.stream))


if __name__ == "__main__":
    main()
