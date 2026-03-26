package com.datmt.rabbitmqconsumer.pattern10_priority;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class PriorityConfig {

    public static final String QUEUE        = "priority.queue";
    public static final int    MAX_PRIORITY = 10;

    @Bean
    Queue consumerPriorityQueue() {
        return QueueBuilder.durable(QUEUE)
                .maxPriority(MAX_PRIORITY)
                .build();
    }
}
