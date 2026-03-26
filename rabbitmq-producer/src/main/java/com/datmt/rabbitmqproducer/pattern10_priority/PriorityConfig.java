package com.datmt.rabbitmqproducer.pattern10_priority;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 10 - Priority Queue
 *
 * Messages with higher priority are consumed first, regardless of arrival order.
 * Declare the queue with x-max-priority (1–255, typical range 1–10).
 *
 * Use case: mixed workloads where some tasks are time-sensitive (priority 10)
 * while background tasks can wait (priority 1).
 *
 * Caveats:
 *   - Priority queues use more memory
 *   - Only effective when the queue has a backlog; if the consumer is idle,
 *     messages are consumed as fast as they arrive regardless of priority
 */
@Configuration
public class PriorityConfig {

    public static final String QUEUE        = "priority.queue";
    public static final int    MAX_PRIORITY = 10;

    @Bean
    Queue priorityQueue() {
        return QueueBuilder.durable(QUEUE)
                .maxPriority(MAX_PRIORITY)
                .build();
    }
}
