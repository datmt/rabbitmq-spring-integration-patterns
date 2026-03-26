package com.datmt.rabbitmqconsumer.pattern04_workqueue;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 04 - Work Queue Config (Consumer Side)
 *
 * Key settings for competing consumers:
 *   concurrentConsumers=3: 3 worker threads competing for messages
 *   maxConcurrentConsumers=3: cap at 3 (prevents unbounded thread growth)
 *   prefetchCount=1: each worker fetches 1 message at a time (fair dispatch)
 *
 * With prefetch=1, busy workers don't hoard messages while idle workers wait.
 * Without it (or with high prefetch), one fast worker could consume all messages.
 */
@Configuration
public class WorkQueueConfig {

    public static final String QUEUE = "workqueue.queue";

    @Bean
    Queue consumerWorkQueue() {
        return QueueBuilder.durable(QUEUE).build();
    }

    @Bean("workQueueContainerFactory")
    SimpleRabbitListenerContainerFactory workQueueContainerFactory(ConnectionFactory connectionFactory) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setConcurrentConsumers(3);
        factory.setMaxConcurrentConsumers(3);
        factory.setPrefetchCount(1); // fair dispatch
        return factory;
    }
}
