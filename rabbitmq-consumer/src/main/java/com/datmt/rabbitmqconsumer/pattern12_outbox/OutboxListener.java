package com.datmt.rabbitmqconsumer.pattern12_outbox;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 12 - Transactional Outbox Consumer
 *
 * Receives events published by the OutboxPoller.
 * Because the outbox guarantees at-least-once delivery, this consumer
 * must handle duplicate messages idempotently.
 *
 * Example idempotency strategies:
 *   - Store a unique event ID in the message, check for duplicates in DB
 *   - Use upsert semantics on the target entity
 *   - Apply operations that are naturally idempotent (SET vs INCREMENT)
 */
@Slf4j
@Configuration
public class OutboxListener {

    public static final String QUEUE = "outbox.queue";

    @Bean
    Queue consumerOutboxQueue() {
        return QueueBuilder.durable(QUEUE).build();
    }

    @RabbitListener(queues = QUEUE)
    public void onOutboxEvent(String payload) {
        log.info("[OUTBOX] Received event (handle idempotently): {}", payload);
        // In production: process the event, guard against duplicates via deduplication key
    }
}
