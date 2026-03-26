package com.datmt.rabbitmqproducer.pattern03_fanout;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 03 - Fanout Exchange (Pub/Sub)
 *
 * Broadcasts every message to ALL bound queues, ignoring routing keys.
 * Classic publish-subscribe: every subscriber gets a copy.
 *
 * Three subscribers (A, B, C) all receive every published message.
 */
@Configuration
public class FanoutExchangeConfig {

    public static final String EXCHANGE   = "fanout.exchange";
    public static final String QUEUE_A    = "fanout.a.queue";
    public static final String QUEUE_B    = "fanout.b.queue";
    public static final String QUEUE_C    = "fanout.c.queue";

    @Bean
    FanoutExchange fanoutExchange() {
        return new FanoutExchange(EXCHANGE, true, false);
    }

    @Bean Queue fanoutQueueA() { return QueueBuilder.durable(QUEUE_A).build(); }
    @Bean Queue fanoutQueueB() { return QueueBuilder.durable(QUEUE_B).build(); }
    @Bean Queue fanoutQueueC() { return QueueBuilder.durable(QUEUE_C).build(); }

    @Bean Binding fanoutBindingA() { return BindingBuilder.bind(fanoutQueueA()).to(fanoutExchange()); }
    @Bean Binding fanoutBindingB() { return BindingBuilder.bind(fanoutQueueB()).to(fanoutExchange()); }
    @Bean Binding fanoutBindingC() { return BindingBuilder.bind(fanoutQueueC()).to(fanoutExchange()); }
}
