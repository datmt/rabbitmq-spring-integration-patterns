package com.datmt.rabbitmqconsumer.pattern09_delayed;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class DelayedConfig {

    static final String HOLDING_QUEUE  = "delay.holding.queue";
    static final String TARGET_QUEUE   = "delay.target.queue";
    static final String DELAY_EXCHANGE = "delay.exchange";
    static final String TARGET_RK      = "delay.ready";
    static final int    DEFAULT_TTL_MS = 5_000;

    @Bean DirectExchange consumerDelayExchange() { return new DirectExchange(DELAY_EXCHANGE, true, false); }

    @Bean
    Queue consumerDelayHoldingQueue() {
        return QueueBuilder.durable(HOLDING_QUEUE)
                .ttl(DEFAULT_TTL_MS)
                .deadLetterExchange(DELAY_EXCHANGE)
                .deadLetterRoutingKey(TARGET_RK)
                .build();
    }

    @Bean Queue consumerDelayTargetQueue() { return QueueBuilder.durable(TARGET_QUEUE).build(); }

    @Bean Binding consumerDelayTargetBinding() {
        return BindingBuilder.bind(consumerDelayTargetQueue()).to(consumerDelayExchange()).with(TARGET_RK);
    }
}
