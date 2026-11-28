package com.onegate.billing.config;

import com.onegate.common.constant.RabbitMqConstants;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * RabbitMQ 拓扑结构配置：
 * 1. 业务交换机 (onegate.billing.exchange)
 * 2. 正常结算队列 (onegate.billing.settle.queue)
 * 3. 5 分钟 TTL 延迟检查队列 (onegate.billing.timeout.delay.queue) -> 绑定 DLX
 * 4. 死信交换机 (onegate.billing.dlx.exchange)
 * 5. 死信回滚队列 (onegate.billing.timeout.rollback.queue)
 */
@Configuration
public class RabbitMqConfig {

    @Bean
    public MessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    // 1. 业务交换机
    @Bean
    public DirectExchange billingExchange() {
        return new DirectExchange(RabbitMqConstants.BILLING_EXCHANGE, true, false);
    }

    // 2. 正常结算队列
    @Bean
    public Queue settleQueue() {
        return QueueBuilder.durable(RabbitMqConstants.SETTLE_QUEUE).build();
    }

    @Bean
    public Binding settleBinding() {
        return BindingBuilder.bind(settleQueue()).to(billingExchange()).with(RabbitMqConstants.SETTLE_ROUTING_KEY);
    }

    // 3. 5 分钟 TTL 延迟检查队列 (无消费者，过期自动转入 DLX 死信交换机)
    @Bean
    public Queue timeoutDelayQueue() {
        return QueueBuilder.durable(RabbitMqConstants.TIMEOUT_DELAY_QUEUE)
                .withArgument("x-message-ttl", RabbitMqConstants.DELAY_QUEUE_TTL_MS)
                .withArgument("x-dead-letter-exchange", RabbitMqConstants.DLX_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", RabbitMqConstants.TIMEOUT_ROLLBACK_ROUTING_KEY)
                .build();
    }

    @Bean
    public Binding timeoutDelayBinding() {
        return BindingBuilder.bind(timeoutDelayQueue()).to(billingExchange())
                .with(RabbitMqConstants.TIMEOUT_DELAY_ROUTING_KEY);
    }

    // 4. 死信交换机 (DLX)
    @Bean
    public DirectExchange dlxExchange() {
        return new DirectExchange(RabbitMqConstants.DLX_EXCHANGE, true, false);
    }

    // 5. 死信回滚队列
    @Bean
    public Queue timeoutRollbackQueue() {
        return QueueBuilder.durable(RabbitMqConstants.TIMEOUT_ROLLBACK_QUEUE).build();
    }

    @Bean
    public Binding timeoutRollbackBinding() {
        return BindingBuilder.bind(timeoutRollbackQueue()).to(dlxExchange())
                .with(RabbitMqConstants.TIMEOUT_ROLLBACK_ROUTING_KEY);
    }

    // 6. 支持业务交换机直接路由到回滚队列 (用于异常立即回滚场景)
    @Bean
    public Binding immediateRollbackBinding() {
        return BindingBuilder.bind(timeoutRollbackQueue()).to(billingExchange())
                .with(RabbitMqConstants.TIMEOUT_ROLLBACK_ROUTING_KEY);
    }

    // 7. 测试/演练专用短延迟队列 (2 秒 TTL，过期自动进入 DLX 死信队列，避免阻塞在 5 分钟生产队列头部)
    @Bean
    public Queue testDelayQueue() {
        return QueueBuilder.durable(RabbitMqConstants.TEST_DELAY_QUEUE)
                .withArgument("x-message-ttl", RabbitMqConstants.TEST_DELAY_TTL_MS)
                .withArgument("x-dead-letter-exchange", RabbitMqConstants.DLX_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", RabbitMqConstants.TIMEOUT_ROLLBACK_ROUTING_KEY)
                .build();
    }

    @Bean
    public Binding testDelayBinding() {
        return BindingBuilder.bind(testDelayQueue()).to(billingExchange())
                .with(RabbitMqConstants.TEST_DELAY_ROUTING_KEY);
    }
}
