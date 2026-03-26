package com.datmt.rabbitmqproducer.pattern12_outbox;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 12 - Transactional Outbox
 *
 * Solves the dual-write problem: how to atomically update your DB and publish to RabbitMQ.
 * If you publish directly after a DB commit, a crash between the two causes message loss.
 * If you publish before the DB commit, a rollback causes a phantom message.
 *
 * Solution: write the event to an outbox table in the SAME transaction as business data.
 * A separate poller reads unpublished outbox events and publishes them to RabbitMQ.
 *
 * With PostgreSQL's SKIP LOCKED, multiple poller instances won't pick up the same event:
 *   SELECT * FROM outbox_event WHERE published = false
 *   ORDER BY created_at LIMIT 10 FOR UPDATE SKIP LOCKED
 *
 * Guarantees:
 *   - At-least-once delivery (event may be published twice on crash-between-publish-and-mark)
 *   - Consumer must be idempotent
 *   - Business DB update and event creation are atomic
 */
@Configuration
public class OutboxConfig {

    public static final String QUEUE = "outbox.queue";

    @Bean
    Queue outboxQueue() {
        return QueueBuilder.durable(QUEUE).build();
    }
}
