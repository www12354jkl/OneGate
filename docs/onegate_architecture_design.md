# OneGate：高并发 AI 流量网关与 Token 计费限流中台架构设计文档

> [!IMPORTANT]
> **项目核心定位**：面向多租户、多模型渠道的高并发 AI 接入网关与实时 Token 配额计费中台。通过 **「本地 Caffeine 短路 + Redis Lua 双维原子预冻结 + 多渠道滑动窗口秒级熔断 + RabbitMQ 异步多退少补结算与死信超时回滚」**，解决大模型高并发调用场景下的**账户余额透支（超卖）、上游 429 级联雪崩、流式异常中断导致额度死锁**三大核心工程难题。

---

## 零、工程技术栈与版本基线（BOM Baseline）

父工程 `pom.xml` 固定采用经过验证的高兼容性黄金组合，并开启 Java 21 虚拟线程（`spring.threads.virtual.enabled=true`）：

| 组件名称 | 固定版本 | 说明 |
| :--- | :--- | :--- |
| **JDK** | `Java 21 LTS` | 启用虚拟线程应对上游大模型高 I/O 等待 |
| **Spring Boot** | `3.3.5` | 稳定支持虚拟线程与主流第三方 Starter |
| **Spring Cloud** | `2023.0.3` | 微服务基础设施配套版本 |
| **Spring Cloud Alibaba** | `2023.0.3.2` | Nacos 服务注册发现与动态配置中心 |
| **Apache Dubbo** | `3.3.6` | `dubbo-spring-boot-starter`，网关与计费服务高性能 RPC |
| **MyBatis-Plus** | `3.5.9` | `mybatis-plus-spring-boot3-starter`，账本与流水持久化 |
| **Redis / RabbitMQ / MySQL** | `Redis 7` / `RabbitMQ 3.13` / `MySQL 8.0` | 通过 `docker-compose.yml` 一键编排启动 |

---

## 一、整体系统架构图（Architecture Topology）

系统按职责拆分为 **接入路由层（`onegate-gateway-service`）**、**配额计费层（`onegate-billing-service`）** 与 **公共契约层（`onegate-common`）** 3 个核心模块，通过 Nacos + Apache Dubbo 进行高性能 RPC 通信，通过 Redis（Lua）保障热路径原子性，通过 RabbitMQ 解耦账单落库与超时回滚。

```mermaid
flowchart TB
    Client["客户端 / 单页实验控制台 / JMeter"]
    
    subgraph GatewayLayer["onegate-gateway-service (接入与模型路由层)"]
        AuthFilter["1. API Key 鉴权过滤器 (sk-xxx)"]
        CaffeineShort["2. Caffeine 本地短路缓存\n(欠费黑名单 + 租户配置缓存)"]
        RouterEngine["3. 多渠道负载均衡与熔断器\n(权重路由 + 滑动窗口 Failover)"]
    end

    subgraph BillingLayer["onegate-billing-service (配额与计费服务)"]
        DubboQuota["Dubbo RPC: QuotaBillingRpcService\n(预冻结接口 / 租户与渠道查询)"]
        SettleWorker["MQ 消费者: 多退少补异步结算\n(QuotaSettleConsumer)"]
        RollbackWorker["MQ 死信消费者: 悬挂冻结单自动回滚\n(QuotaTimeoutRollbackConsumer)"]
        AdminApi["Admin 管控与黄金对账控制器\n(重置额度 / 自动对账 / 死账注入)"]
    end

    subgraph InfraLayer["高并发与持久化基础设施"]
        Redis[("Redis 7\n(Lua 原子脚本: RPM限流/预冻/结算/回滚)")]
        MQ[["RabbitMQ\n(结算队列 + 5min TTL 延迟死信队列)"]]
        MySQL[("MySQL 8\n(租户账户表 + Token 唯一流水表)")]
        Nacos["Nacos 注册与配置中心"]
    end

    subgraph UpstreamModels["上游大模型渠道池 (支持真实 API 与压测 Mock)"]
        ChannelA["渠道 A: DeepSeek 主力渠道"]
        ChannelB["渠道 B: DeepSeek / Qwen 备用渠道"]
        ChannelMock["渠道 C: 本地低延迟压测与故障注入桩"]
    end

    Client -->|"POST /v1/chat/completions"| AuthFilter
    AuthFilter --> CaffeineShort
    CaffeineShort -->|"未短路: Dubbo RPC 预扣"| DubboQuota
    DubboQuota -->|"执行 pre_freeze.lua"| Redis
    DubboQuota -->|"发送 5min TTL 延迟检查消息"| MQ
    CaffeineShort -->|"预冻成功"| RouterEngine
    RouterEngine -->|"按权重与健康度路由"| ChannelA
    RouterEngine -->|"Failover 备用切换"| ChannelB
    RouterEngine -->|"JMeter 压测与故障演练"| ChannelMock
    RouterEngine -->|"响应完成: 投递实际消耗 Token"| MQ
    MQ -->|"正常结算消息"| SettleWorker
    MQ -->|"5min 到期转入 DLX 死信"| RollbackWorker
    SettleWorker -->|"1. 执行 settle_quota.lua"| Redis
    SettleWorker -->|"2. 唯一索引幂等落库"| MySQL
    RollbackWorker -->|"1. 检查状态并执行 rollback_quota.lua"| Redis
    RollbackWorker -->|"2. 更新流水为 ROLLED_BACK"| MySQL
    GatewayLayer -.->|"服务注册发现"| Nacos
    BillingLayer -.->|"服务注册发现"| Nacos
```

---

## 二、核心链路时序设计（Request Lifecycle Sequence）

一条大模型调用请求从进入网关到最终账实闭合，严格遵循 **「先预冻、后调用、异步多退少补、超时死信兜底」** 的四阶段准则：

```mermaid
sequenceDiagram
    autonumber
    actor User as 客户端 / JMeter
    participant GW as onegate-gateway-service
    participant Bill as onegate-billing-service
    participant Redis as Redis (Lua)
    participant LLM as 上游模型池 / Mock
    participant MQ as RabbitMQ (含 DLX)
    participant DB as MySQL

    User->>GW: POST /v1/chat/completions (sk-xxx, max_tokens=500)
    GW->>GW: 查 Caffeine 本地缓存 (是否欠费封禁)
    alt 命中欠费黑名单
        GW-->>User: 402 Payment Required (0.1ms 本地快速短路)
    end

    GW->>Bill: Dubbo RPC: preFreezeQuota(reqId, tenantId, freezeTokens=500)
    Bill->>Redis: 执行 pre_freeze.lua (校验 RPM + 扣减 avail 500 + 增加 frozen 500 + 写 reqId 凭证)
    alt RPM 超限或可用余额不足
        Redis-->>Bill: 返回错误码 (-1 限流 / -2 余额不足)
        Bill-->>GW: 返回预冻失败
        GW->>GW: 若余额不足，写入本地 Caffeine 短路缓存 (TTL 5s)
        GW-->>User: 429 Too Many Requests / 402 Quota Exceeded
    end

    Bill->>MQ: 投递 5 分钟 TTL 延迟检查消息 (reqId, tenantId, freezeTokens=500)
    Bill-->>GW: 预冻结成功 (reqId)

    GW->>LLM: 路由调用健康模型渠道 (若 429/5xx 则滑动窗口计数并 Failover 重试)
    alt 上游全部失败或网络中断
        GW->>MQ: 立即发送异常回滚消息 (或由 5min TTL 死信自动兜底)
        GW-->>User: 503 Service Unavailable
    else 模型正常返回 (例如实际消耗 actualTokens = 180)
        LLM-->>GW: 返回推理内容 + usage(total_tokens=180)
        GW->>MQ: 异步发送结算消息 (reqId, tenantId, frozen=500, actual=180)
        GW-->>User: 200 OK 返回模型响应结果
    end

    par 异步多退少补结算
        MQ->>Bill: QuotaSettleConsumer 消费结算消息
        Bill->>DB: INSERT ai_token_ledger (uk_req_id 唯一索引防重, status=SETTLED)
        Bill->>DB: UPDATE ai_tenant_account (used += 180, avail -= 180)
        Bill->>Redis: 执行 settle_quota.lua (frozen -= 500, avail += 320, 标记 reqId=SETTLED)
    and 5 分钟后 TTL 死信兜底检查
        MQ->>Bill: QuotaTimeoutRollbackConsumer 消费到期死信消息
        Bill->>Redis: 执行 rollback_quota.lua (仅当 reqId 仍为 FROZEN 时: frozen -= 500, avail += 500)
        Bill->>DB: 若已回滚，写入/更新流水 status = ROLLED_BACK
    end
```

---

## 三、计费凭证状态机（Quota Ledger State Machine）

每个 `req_id` 在 Redis 与 MySQL 中共享严格的单向终态状态机，确保**绝不发生“既结算又回滚”或“重复回滚导致余额变多”**的并发事故：

```mermaid
stateDiagram-v2
    [*] --> FROZEN: 请求前 pre_freeze.lua 预扣成功\n(avail -= F, frozen += F)
    FROZEN --> SETTLED: 正常响应后 settle_quota.lua 结算\n(frozen -= F, avail += (F - A), 实扣 A)
    FROZEN --> ROLLED_BACK: 调用异常或 5min TTL 死信触发 rollback_quota.lua\n(frozen -= F, avail += F, 实扣 0)
    SETTLED --> [*]: 终态幂等 (后续重复结算或到期死信直接忽略)
    ROLLED_BACK --> [*]: 终态幂等 (后续重复回滚直接忽略)
```

---

## 四、数据库 ER 与表结构设计（MySQL Schema）

> [!TIP]
> **对账设计精髓**：通过 `ai_tenant_account.init_quota`（初始总额度）与 `ai_token_ledger.uk_req_id`（请求级唯一索引），在 JMeter 压测结束后仅需一条 SQL 或一个对账接口即可验证高并发下是否出现哪怕 1 个 Token 的账目偏差。

```mermaid
erDiagram
    AI_TENANT_ACCOUNT ||--o{ AI_TOKEN_LEDGER : "1对多产生计费流水"
    AI_TENANT_ACCOUNT {
        bigint id PK "主键ID"
        varchar tenant_id UK "租户唯一标识 (如 tenant_001)"
        varchar api_key UK "访问密钥 (如 sk-onegate-001)"
        bigint init_quota "初始总配额 (Token数, 对账基准)"
        bigint avail_quota "当前可用配额 (Token数)"
        bigint frozen_quota "当前冻结配额 (Token数)"
        bigint used_quota "累计已结算实耗配额 (Token数)"
        int rpm_limit "每分钟最大请求数限制"
        tinyint status "状态: 1-正常, 0-欠费封禁"
        datetime updated_at "更新时间"
    }
    AI_TOKEN_LEDGER {
        bigint id PK "主键ID"
        varchar req_id UK "全局唯一请求ID (uk_req_id 幂等防重)"
        varchar tenant_id FK "所属租户ID"
        varchar model_name "请求模型名称 (如 deepseek-chat)"
        varchar channel_code "实际命中渠道编码"
        int frozen_tokens "预冻结 Token 数 (F)"
        int actual_tokens "实际消耗 Token 数 (A)"
        int refund_tokens "多退差额 Token 数 (F - A)"
        varchar status "状态: FROZEN / SETTLED / ROLLED_BACK"
        datetime created_at "创建时间"
    }
    AI_MODEL_CHANNEL {
        bigint id PK "主键ID"
        varchar channel_code UK "渠道编码 (如 deepseek_ch1)"
        varchar model_name "支持模型名称"
        varchar base_url "上游接口地址"
        varchar masked_key "上游密钥"
        int weight "负载均衡权重"
        tinyint status "状态: 1-启用, 0-隔离"
    }
```

---

## 五、Redis Key 规范与 3 段核心 Lua 脚本设计

### 1. Redis Key 命名表

| Key 格式 | 类型 | 含义与作用 | 过期策略 |
| :--- | :--- | :--- | :--- |
| `onegate:quota:avail:{tenant_id}` | `String (Int)` | 租户当前可用 Token 余额 | 持久化（与 DB 对齐） |
| `onegate:quota:frozen:{tenant_id}` | `String (Int)` | 租户当前冻结中 Token 总额 | 持久化（与 DB 对齐） |
| `onegate:req:{req_id}` | `Hash` | 单次请求状态凭证：`{status: "FROZEN"/"SETTLED"/"ROLLED_BACK", frozen: 500}` | `24 小时`（防重与死信核对） |
| `onegate:rate:rpm:{tenant_id}:{epoch_min}` | `String (Int)` | 租户分钟级请求计数器 | `120 秒` 自动过期 |

### 2. 三段 Lua 脚本的返回值契约

1. **`pre_freeze.lua`（请求前原子预扣）**
   * **入参**：`freeze_tokens`、`rpm_limit`
   * **返回值**：
     * `1`：预冻结成功
     * `0`：`req_id` 已存在（幂等重入拦截）
     * `-1`：触发 RPM 每分钟请求数限流
     * `-2`：可用 Token 余额不足（网关收到 `-2` 后将该 `tenant_id` 写入本地 Caffeine 欠费短路缓存 5 秒）
2. **`settle_quota.lua`（响应后多退少补结算）**
   * **入参**：`actual_tokens`
   * **返回值**：
     * `>= 0`：结算成功，返回实际退还给可用余额的 `refund_tokens`（即 `frozen - actual`）
     * `-1`：该 `req_id` 不存在或已处于 `SETTLED` / `ROLLED_BACK` 终态（直接幂等忽略）
3. **`rollback_quota.lua`（调用异常或 5 分钟 TTL 死信回滚）**
   * **入参**：无（直接从 `onegate:req:{req_id}` 读取当初冻结的 `frozen` 数值，**防止传错回滚金额**）
   * **返回值**：
     * `> 0`：回滚成功，返回全额退回可用余额的 `frozen_tokens`
     * `0`：该 `req_id` 已经 `SETTLED` 或已回滚过（死信队列正常空操作忽略）

---

## 六、全量接口契约清单（9 个 HTTP 接口 + 3 个 Dubbo RPC 方法）

### 1. 网关对外流量接口（`onegate-gateway-service`）—— 2 个

| 接口路径 | 方法 | 说明 |
| :--- | :---: | :--- |
| `/v1/chat/completions` | `POST` | 统一大模型对话接入接口（兼容 OpenAI 格式，Header 传 `Authorization: Bearer sk-onegate-001`），串联 Caffeine 短路、Dubbo 预冻、渠道加权路由/熔断切换、MQ 异步结算。 |
| `/v1/gateway/channels/health` | `GET` | 查询各上游模型渠道的权重、滑动窗口错误率及熔断器实时状态（`CLOSED` / `OPEN` / `HALF_OPEN`）。 |

### 2. 内部 Dubbo RPC 接口（`onegate-common` 定义，`billing-service` 实现）—— 3 个方法

* `PreFreezeResult preFreezeQuota(PreFreezeRequest request)`：执行 `pre_freeze.lua` 并发送 TTL 延迟检查消息。
* `TenantAuthDTO getTenantByApiKey(String apiKey)`：根据 `sk-xxx` 查询租户 `tenantId`、状态与 `rpmLimit`。
* `List<ModelChannelDTO> listActiveChannels(String modelName)`：获取指定模型下启用的渠道配置与权重列表。

### 3. 账本管控与压测验收接口（`onegate-billing-service`）—— 5 个

| 接口路径 | 方法 | 说明 |
| :--- | :---: | :--- |
| `/admin/tenant/reset-quota` | `POST` | 一键重置租户初始额度（同步重置 MySQL 账户表、清空测试流水、重置 Redis `avail` 与 `frozen`），用于压测前环境初始化。 |
| `/admin/reconcile/{tenantId}` | `GET` | **黄金对账接口**：自动核对 `init_quota == redis_avail + redis_frozen + SUM(settled_actual_tokens)`，返回各项数值、差额 `diffTokens` 与 `balanced: true/false`。 |
| `/admin/ledger/list` | `GET` | 查询最近计费流水明细（展示 `req_id`、`channel_code`、`frozen_tokens`、`actual_tokens`、`refund_tokens`、`status`）。 |
| `/admin/test/freeze-only` | `POST` | **死信回滚演练接口**：模拟只预冻不结算的悬挂请求，用于观察 TTL 到期后死信队列自动回滚释放冻结额度。 |
| `/admin/channel/weight` | `POST` | 动态调整渠道权重或启停状态。 |

### 4. 本地低延迟大模型仿真与故障注入桩（Mock 端点）—— 2 个

| 接口路径 | 方法 | 说明 |
| :--- | :---: | :--- |
| `/mock/llm/{channelCode}/v1/chat/completions` | `POST` | 模拟上游大模型低延迟返回（默认 `10ms`），随机生成 `actual_tokens`（如 `100~350`）以触发下游多退少补结算。 |
| `/mock/llm/{channelCode}/fault` | `POST` | 故障注入开关（如设置 `deepseek_ch1` 返回 HTTP `429` 或 `503`），用于触发网关滑动窗口熔断与备用渠道自动 Failover。 |

---

## 七、单页全息监控与混沌实验控制台（前端可视化页面设计）

不做冗余的传统登录与 CRUD 菜单，仅构建 **1 个单页『OneGate 实时监控与混沌实验控制台』**（可直接托管在静态资源目录或独立单页），包含 3 个核心交互面板：

1. **面板 1：实时配额天平与黄金对账监控区（顶部）**
   * 实时展示 4 组核心指标卡片：`初始总额度 (Init)`、`Redis 可用额度 (Available)`、`Redis 冻结中额度 (Frozen)`、`MySQL 累计实耗 (Used)`，以及 **`🟢 账实完全守恒（误差 0 Token）`** 恒等式校验横幅。
   * 提供 3 个一键实验按钮：`[🔄 一键重置 10,000 额度]`、`[⚡ 模拟并发争抢最后 500 额度]`、`[🧨 注入悬挂死账 (测死信自动回滚)]`。
2. **面板 2：多渠道熔断器与故障注入沙盘（左下半区）**
   * 展示各上游渠道卡片（权重、滑动窗口错误率进度条、`CLOSED / OPEN / HALF_OPEN` 状态徽章）。
   * 每个渠道卡片提供 `[💥 模拟 429 限流故障]` 拨动开关，开启后直观演示主渠道自动熔断标红、后续流量 100% 切往备用渠道。
3. **面板 3：OpenAI 接口调试台与多退少补流水账单（右下半区）**
   * 上方为对话请求发送器（可设 `max_tokens: 500` 发送推理请求）；下方为实时 Token 流水表，直观展示每一笔请求从 `FROZEN (500)` 到 `SETTLED (实耗 180 / 退还 +320)` 或 `ROLLED_BACK (退还 +500)` 的状态变迁。

---

## 八、5 阶段从 0 到 1 实施清单（Step-by-Step Roadmap）

| 阶段 | 目标任务 | 核心产出物 | 本关验收标准 |
| :--- | :--- | :--- | :--- |
| **Stage 1：工程与环境底座** | 搭建 Maven 父子工程（Spring Boot `3.3.5`）、Docker Compose 与数据库初始化 | `pom.xml`、`docker-compose.yml`、`init.sql`、`onegate-common` | 容器启动正常，3 张核心表与初始测试租户（`10,000 Token` 初始额度）入库成功 |
| **Stage 2：Redis Lua 与计费 RPC** | 实现 3 段 Lua 脚本与 `QuotaBillingRpcService` Dubbo 接口 | `pre_freeze.lua`、`settle_quota.lua`、`rollback_quota.lua`、`QuotaBillingRpcServiceImpl` | 编写单元测试：模拟并发预扣、多退少补结算、重复结算幂等拦截全部通过 |
| **Stage 3：MQ 异步结算与死信回滚** | 配置 RabbitMQ 结算队列与 TTL+DLX 死信队列，实现 MySQL 落库与对账接口 | `RabbitMqConfig`、`QuotaSettleConsumer`、`QuotaTimeoutRollbackConsumer`、`AdminController` | 调用 `/admin/test/freeze-only` 模拟只预冻不结算请求，等待 TTL 到期后观察 Redis 冻结额度自动归零、可用额度恢复 |
| **Stage 4：网关短路、熔断与实验控制台** | 实现 API Key 鉴权、Caffeine 短路、滑动窗口熔断、Mock 桩与单页实验控制台 | `ChatCompletionController`、`ChannelRouter`、`MockLlmController`、`index.html` | 打开浏览器控制台页面，点按开关演示 429 自动切换备用渠道、多退少补流水与死信回滚全流程 |
| **Stage 5：JMeter 压测与黄金对账** | 跑 50 并发抢最后额度 & 1000 并发多退少补压测，调用黄金对账接口验证 | `onegate-benchmark.jmx`、压测与对账结果报告 | 调用 `/admin/reconcile/tenant_001` 验证 `balanced == true` 且 `diffTokens == 0` |
