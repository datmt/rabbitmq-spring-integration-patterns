package com.datmt.rabbitmqproducer.pattern09_delayed;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 09 - Delayed Messages (TTL + DLX, no plugin required)
 *
 * Approximates scheduled delivery using a holding queue with no consumers:
 *
 *   Producer ──▶ delay.holding.queue (TTL=configurable, no consumer)
 *                       │
 *                 (message expires)
 *                       │
 *                       ▼
 *               delay.exchange ──▶ delay.target.queue ──▶ Consumer
 *
 * The delay duration = x-message-ttl on the holding queue (default 5s here).
 * For variable delays, use a separate holding queue per delay duration,
 * OR use the rabbitmq-delayed-message-exchange plugin (sets x-delay header per message).
 *
 * Limitation of TTL+DLX approach: all messages in the holding queue share the same TTL.
 * (A message with a later TTL cannot bypass an earlier-expiring one in the queue.)
 */
@Configuration
public class DelayedConfig {

    public static final String HOLDING_QUEUE  = "delay.holding.queue";
    public static final String TARGET_QUEUE   = "delay.target.queue";
    public static final String DELAY_EXCHANGE = "delay.exchange";
    public static final String TARGET_RK      = "delay.ready";
    public static final int    DEFAULT_TTL_MS = 5_000;

    @Bean
    DirectExchange delayExchange() {
        return new DirectExchange(DELAY_EXCHANGE, true, false);
    }

    /** Holding queue: no consumers, messages expire after TTL and dead-letter to delay.exchange */
    @Bean
    Queue delayHoldingQueue() {
        return QueueBuilder.durable(HOLDING_QUEUE)
                .ttl(DEFAULT_TTL_MS)
                .deadLetterExchange(DELAY_EXCHANGE)
                .deadLetterRoutingKey(TARGET_RK)
                .build();
    }

    @Bean
    Queue delayTargetQueue() {
        return QueueBuilder.durable(TARGET_QUEUE).build();
    }

    @Bean
    Binding delayTargetBinding() {
        return BindingBuilder.bind(delayTargetQueue()).to(delayExchange()).with(TARGET_RK);
    }
}
