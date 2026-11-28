package com.onegate.common.constant;

/**
 * RabbitMQ 队列、交换机与路由键规范常量
 */
public final class RabbitMqConstants {

    private RabbitMqConstants() {}

    /**
     * 业务交换机
     */
    public static final String BILLING_EXCHANGE = "onegate.billing.exchange";

    /**
     * 正常结算队列与路由键
     */
    public static final String SETTLE_QUEUE = "onegate.billing.settle.queue";
    public static final String SETTLE_ROUTING_KEY = "onegate.billing.settle";

    /**
     * 5 分钟 TTL 延迟检查队列 (无消费者，消息过期后转发到 DLX)
     */
    public static final String TIMEOUT_DELAY_QUEUE = "onegate.billing.timeout.delay.queue";
    public static final String TIMEOUT_DELAY_ROUTING_KEY = "onegate.billing.timeout.delay";

    /**
     * 死信交换机 (DLX)
     */
    public static final String DLX_EXCHANGE = "onegate.billing.dlx.exchange";

    /**
     * 死信回滚处理队列与路由键
     */
    public static final String TIMEOUT_ROLLBACK_QUEUE = "onegate.billing.timeout.rollback.queue";
    public static final String TIMEOUT_ROLLBACK_ROUTING_KEY = "onegate.billing.timeout.rollback";

    /**
     * 延迟队列默认 TTL (毫秒): 5 分钟 = 300,000 ms
     */
    public static final int DELAY_QUEUE_TTL_MS = 300_000;

    /**
     * 测试/演练用短延迟队列 (2 秒 TTL，用于快速验证 DLX 死信回滚而无需等待 5 分钟)
     */
    public static final String TEST_DELAY_QUEUE = "onegate.billing.test.delay.queue";
    public static final String TEST_DELAY_ROUTING_KEY = "onegate.billing.test.delay";
    public static final int TEST_DELAY_TTL_MS = 2000;
}
