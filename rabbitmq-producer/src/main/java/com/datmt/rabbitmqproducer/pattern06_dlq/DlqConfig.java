package com.datmt.rabbitmqproducer.pattern06_dlq;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 06 - Dead Letter Queue (DLQ)
 *
 * Messages land in the DLQ when they are:
 *   - nacked without requeue (basicNack/basicReject with requeue=false)
 *   - expired (TTL exceeded)
 *   - queue is at max-length limit
 *
 * Setup:
 *   dlq.main.queue  ──(nack/expire)──▶  dlx.exchange  ──▶  dlq.dead.queue
 *
 * The main queue has two arguments:
 *   x-dead-letter-exchange:     dlx.exchange
 *   x-dead-letter-routing-key:  dead (routes to dlq.dead.queue)
 *
 * Production use: inspect DLQ for failures, retry, or alert.
 */
@Configuration
public class DlqConfig {

    public static final String MAIN_QUEUE  = "dlq.main.queue";
    public static final String DLX         = "dlx.exchange";
    public static final String DEAD_QUEUE  = "dlq.dead.queue";
    public static final String DEAD_RK     = "dead";

    @Bean
    DirectExchange dlxExchange() {
        return new DirectExchange(DLX, true, false);
    }

    @Bean
    Queue dlqMainQueue() {
        return QueueBuilder.durable(MAIN_QUEUE)
                .deadLetterExchange(DLX)
                .deadLetterRoutingKey(DEAD_RK)
                .build();
    }

    @Bean
    Queue dlqDeadQueue() {
        return QueueBuilder.durable(DEAD_QUEUE).build();
    }

    @Bean
    Binding dlqDeadBinding() {
        return BindingBuilder.bind(dlqDeadQueue()).to(dlxExchange()).with(DEAD_RK);
    }
}
