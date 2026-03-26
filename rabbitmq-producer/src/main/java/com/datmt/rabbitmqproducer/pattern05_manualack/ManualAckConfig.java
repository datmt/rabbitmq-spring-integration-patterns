package com.datmt.rabbitmqproducer.pattern05_manualack;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 05 - Manual Acknowledgment (At-Least-Once Delivery)
 *
 * Default Spring AMQP uses auto-ack, which acks immediately on delivery.
 * Manual ack means the consumer explicitly calls channel.basicAck() after
 * successful processing — if the consumer crashes, the message is requeued.
 *
 * Combined with durable queue + persistent delivery mode = at-least-once guarantee.
 * Consequence: consumer logic must be idempotent.
 *
 * Demo: send message containing "fail" to trigger a nack (simulated failure).
 */
@Configuration
public class ManualAckConfig {

    public static final String QUEUE = "manualack.queue";

    @Bean
    Queue manualAckQueue() {
        return QueueBuilder.durable(QUEUE).build();
    }
}
