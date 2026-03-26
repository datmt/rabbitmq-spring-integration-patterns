package com.datmt.rabbitmqproducer.pattern07_retry;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 07 - Retry with Backoff (Queue Chain)
 *
 * Distributed retry that survives consumer restarts (unlike in-process RetryTemplate).
 *
 * Flow:
 *   retry.main.queue  ──(nack, no-requeue)──▶  retry.wait.exchange
 *       ▲                                              │
 *       │                                              ▼
 *       └───────(TTL expires)────────────── retry.wait.queue (TTL=5s)
 *
 * After MAX_RETRIES (3) the consumer routes to retry.final.dlq.queue.
 *
 * Retry count is tracked via the x-death header automatically injected by RabbitMQ.
 *
 * Production tip: chain multiple wait queues for exponential backoff:
 *   wait.1s → wait.10s → wait.60s → final.dlq
 */
@Configuration
public class RetryConfig {

    public static final String MAIN_QUEUE      = "retry.main.queue";
    public static final String MAIN_EXCHANGE   = "retry.main.exchange";
    public static final String MAIN_RK         = "retry.main";

    public static final String WAIT_QUEUE      = "retry.wait.queue";
    public static final String WAIT_EXCHANGE   = "retry.wait.exchange";
    public static final String WAIT_RK         = "retry.wait";
    public static final long   WAIT_TTL_MS     = 5_000L;

    public static final String FINAL_DLQ       = "retry.final.dlq.queue";
    public static final int    MAX_RETRIES     = 3;

    // --- Main exchange & queue ---

    @Bean
    DirectExchange retryMainExchange() {
        return new DirectExchange(MAIN_EXCHANGE, true, false);
    }

    @Bean
    Queue retryMainQueue() {
        return QueueBuilder.durable(MAIN_QUEUE)
                .deadLetterExchange(WAIT_EXCHANGE)
                .deadLetterRoutingKey(WAIT_RK)
                .build();
    }

    @Bean
    Binding retryMainBinding() {
        return BindingBuilder.bind(retryMainQueue()).to(retryMainExchange()).with(MAIN_RK);
    }

    // --- Wait exchange & queue (TTL bucket) ---

    @Bean
    DirectExchange retryWaitExchange() {
        return new DirectExchange(WAIT_EXCHANGE, true, false);
    }

    @Bean
    Queue retryWaitQueue() {
        return QueueBuilder.durable(WAIT_QUEUE)
                .ttl((int) WAIT_TTL_MS)           // messages expire after 5 s
                .deadLetterExchange(MAIN_EXCHANGE) // dead-letter back to main
                .deadLetterRoutingKey(MAIN_RK)
                .build();
    }

    @Bean
    Binding retryWaitBinding() {
        return BindingBuilder.bind(retryWaitQueue()).to(retryWaitExchange()).with(WAIT_RK);
    }

    // --- Final dead-letter queue ---

    @Bean
    Queue retryFinalDlq() {
        return QueueBuilder.durable(FINAL_DLQ).build();
    }
}
