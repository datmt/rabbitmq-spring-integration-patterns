package com.datmt.rabbitmqproducer.pattern04_workqueue;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 04 - Work Queue / Competing Consumers
 *
 * Multiple consumer instances pull from the same queue for horizontal scaling.
 * The consumer side sets concurrency=3 and prefetch=1 to demonstrate fair dispatch:
 * - prefetch=1: consumer only receives the next task after finishing the current one
 * - concurrency=3: 3 worker threads compete for messages
 *
 * No exchange needed - messages go directly to the queue via the default exchange.
 */
@Configuration
public class WorkQueueConfig {

    public static final String QUEUE = "workqueue.queue";

    @Bean
    Queue workQueue() {
        return QueueBuilder.durable(QUEUE).build();
    }
}
