# OneGate：高并发 AI 流量网关与实时 Token 计费限流中台

面向多租户、多上游模型渠道的统一 OpenAI 兼容 AI 流量网关与实时配额计费平台。基于 **Java 21（虚拟线程）+ Spring Boot 3.3 + Spring Cloud Alibaba（Nacos）+ Apache Dubbo 3.3（Triple）+ Redis Lua + RabbitMQ + MySQL 8 + Caffeine** 实现，重点解决大模型高并发调用场景下的三个核心工程问题：

1. **余额防超卖（零透支）**：本地 Caffeine 欠费短路 + Redis Lua 单线程原子执行 RPM 限流与配额预冻结。
2. **上游限流防雪崩**：多渠道加权路由 + 滑动窗口错误率统计 + 429/5xx 自动熔断与 Failover 切流。
3. **账实守恒与防额度死锁**：非流式 JSON 与 SSE 流式透传按实耗 Token 异步「多退少补」，叠加 RabbitMQ TTL 死信队列对异常中断请求自动超时回滚。

---

## 核心工程特性

- **双层准入与 `FAIL_CLOSE` 防资损**：
  - 网关对 `Authorization: Bearer sk-xxx` 做租户鉴权，并通过本地 **Caffeine 5 秒欠费短路缓存**在 `< 0.1ms` 内拦截余额耗尽的重复请求，保护底层 Redis。
  - 采用 **Prompt + `max_tokens` 联合预冻结估算**，通过 Apache Dubbo（Triple 协议）调用计费服务执行 `pre_freeze.lua` 原子校验 RPM 与预扣配额；生产默认 **`FAIL_CLOSE`** 策略，计费 RPC 不可达时拒绝放行以防资损。
- **单向终态三段式 Redis Lua 账本**：
  - `pre_freeze.lua`（`FROZEN`）→ `settle_quota.lua`（`SETTLED`，多退少补）或 `rollback_quota.lua`（`ROLLED_BACK`，全额释放）。
  - 配合 MySQL `ai_token_ledger.uk_req_id` 请求级唯一索引，保证重复结算、重复回滚与死信延迟消息均严格幂等。
- **SSE 流式透传与 Java 21 虚拟线程**：
  - 同时支持非流式响应与 SSE 流式转发；客户端提前断开连接时及时中止上游请求，并按已输出 Token 结算或回滚。
  - 网关与计费服务启用 Java 21 虚拟线程（`ONEGATE_VIRTUAL_THREADS=true`），应对上游大模型长 I/O 等待场景，并内置虚拟线程 vs 平台线程池对比压测脚本。
- **多渠道熔断切换与单页混沌实验控制台**：
  - 内置 `SlidingWindowCircuitBreaker`（`CLOSED` / `OPEN` / `HALF_OPEN`）与 Mock 上游延迟/故障注入桩。
  - 网关静态资源内置单页监控与混沌实验控制台（`http://127.0.0.1:8080/`），可直接演练一键重置额度、并发抢临界额度、模拟 429 故障切流与悬挂死账回滚。

---

## 系统架构

```mermaid
flowchart LR
    Client["Client / Console / JMeter"] -->|"POST /v1/chat/completions"| GW["onegate-gateway-service (:8080)\nAPI Key 鉴权 · Caffeine 短路 · 熔断路由"]
    GW -->|"Dubbo Triple RPC"| Bill["onegate-billing-service (:8081)\n配额预冻 · 异步结算 · 黄金对账"]
    GW -->|"权重路由 / Failover"| LLM["上游模型渠道池 / Mock LLM 桩"]
    GW -->|"结算消息"| MQ[["RabbitMQ (:5673)\n结算队列 + TTL/DLX 死信队列"]]
    Bill -->|"pre_freeze / settle / rollback Lua"| Redis[("Redis 7 (:6382)")]
    Bill -->|"5min TTL 延迟检查"| MQ
    MQ -->|"QuotaSettle / TimeoutRollback"| Bill
    Bill -->|"uk_req_id 幂等流水 + 账户账本"| MySQL[("MySQL 8 (:3309)")]
    GW -.-> Nacos["Nacos (:8858)"]
    Bill -.-> Nacos
```

详细时序图、计费状态机与表结构见 [docs/onegate_architecture_design.md](docs/onegate_architecture_design.md)。

---

## 目录结构

```text
backend/
├── onegate-common/            # Dubbo RPC 契约、DTO、Redis Key / MQ 常量与账本状态枚举
├── onegate-billing-service/   # 计费与对账服务 (:8081)、3 段 Redis Lua 脚本、MQ 结算与死信回滚消费者
└── onegate-gateway-service/   # OpenAI 兼容网关 (:8080)、Caffeine 短路、滑动窗口熔断器、Mock 桩与实验控制台 UI
benchmark/
├── benchmark_runner.py        # 临界防超卖 + 1000 并发多退少补 + 黄金对账一键验收脚本
├── virtual_thread_benchmark.py# Java 21 虚拟线程 vs 传统平台线程池吞吐对照脚本
└── onegate-benchmark.jmx      # JMeter 标准压测工程
docs/
├── onegate_architecture_design.md  # 架构设计、状态机、ER 图与全量接口契约
├── onegate_benchmark_report.md     # 高并发压测与黄金对账实测报告
└── onegate_prd.md                  # 产品需求规格说明
docker-compose.yml             # MySQL 8 / Redis 7 / RabbitMQ 3.13 / Nacos 2.3 一键编排
init.sql                       # 租户账户、Token 流水与模型渠道初始化表结构
```

---

## 快速启动

环境要求：JDK 21、Maven 3.9+、Docker Desktop。

```bash
# 1. 启动基础设施（MySQL:3309 / Redis:6382 / RabbitMQ:5673,15673 / Nacos:8858）
docker compose up -d

# 2. 编译安装公共模块与服务
mvn clean install -DskipTests

# 3. 分别启动计费服务 (:8081) 与网关服务 (:8080)
mvn -pl backend/onegate-billing-service spring-boot:run
mvn -pl backend/onegate-gateway-service spring-boot:run
```

启动后访问 `http://127.0.0.1:8080/` 即可打开单页监控与混沌实验控制台；也可以直接向 `/v1/chat/completions` 发起 OpenAI 格式请求（测试 Key：`sk-onegate-001`）。

---

## 压测与黄金对账验收

核心守恒校验公式（`GET /admin/reconcile/{tenantId}`）：

```text
initQuota == redisAvail + redisFrozen + SUM(settledActualTokens)  =>  diffTokens == 0
```

实测结果摘录（完整报告见 [docs/onegate_benchmark_report.md](docs/onegate_benchmark_report.md)）：

| 压测场景 | 压测配置 | 实测结果 |
| :--- | :--- | :--- |
| **临界防超卖与本地短路** | 余额 `500 Token`，50 并发同时请求预冻 `500 Token` | 状态码 `{200: 1, 402: 49}`，**0 超卖**；Caffeine 短路耗时最小 `0.08ms` / P50 `0.12ms` |
| **全链路多退少补与对账** | 初始 `1,000,000 Token`，50 并发完成 `1,000` 笔异步结算 | 流水落库 `1,000` 笔，`redisAvail(775,494) + redisFrozen(0) + sumActual(224,506) == 1,000,000`，**`diffTokens = 0`** |

```bash
# 运行防超卖与黄金对账脚本
python benchmark/benchmark_runner.py

# 运行 Java 21 虚拟线程吞吐对照压测（可切换 ONEGATE_VIRTUAL_THREADS=false/true 对比）
python benchmark/virtual_thread_benchmark.py --delay-ms 300 --concurrency 500 --total 1000 --stream

# 运行 Maven 自动化单测与集成对账测试
mvn test
```
