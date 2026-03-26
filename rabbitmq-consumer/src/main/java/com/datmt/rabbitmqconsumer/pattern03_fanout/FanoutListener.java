package com.datmt.rabbitmqconsumer.pattern03_fanout;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 03 - Fanout Exchange Consumer (Pub/Sub)
 *
 * Three independent subscribers, each receiving every broadcast message.
 * They could represent: email service, analytics service, audit log.
 */
@Slf4j
@Configuration
public class FanoutListener {

    static final String EXCHANGE = "fanout.exchange";
    static final String QUEUE_A  = "fanout.a.queue";
    static final String QUEUE_B  = "fanout.b.queue";
    static final String QUEUE_C  = "fanout.c.queue";

    @Bean FanoutExchange consumerFanoutExchange() { return new FanoutExchange(EXCHANGE, true, false); }
    @Bean Queue consumerFanoutQueueA()            { return QueueBuilder.durable(QUEUE_A).build(); }
    @Bean Queue consumerFanoutQueueB()            { return QueueBuilder.durable(QUEUE_B).build(); }
    @Bean Queue consumerFanoutQueueC()            { return QueueBuilder.durable(QUEUE_C).build(); }
    @Bean Binding consumerFanoutBindingA()        { return BindingBuilder.bind(consumerFanoutQueueA()).to(consumerFanoutExchange()); }
    @Bean Binding consumerFanoutBindingB()        { return BindingBuilder.bind(consumerFanoutQueueB()).to(consumerFanoutExchange()); }
    @Bean Binding consumerFanoutBindingC()        { return BindingBuilder.bind(consumerFanoutQueueC()).to(consumerFanoutExchange()); }

    @RabbitListener(queues = QUEUE_A)
    public void onMessageA(String message) {
        log.info("[FANOUT][subscriber-A] Received: {}", message);
    }

    @RabbitListener(queues = QUEUE_B)
    public void onMessageB(String message) {
        log.info("[FANOUT][subscriber-B] Received: {}", message);
    }

    @RabbitListener(queues = QUEUE_C)
    public void onMessageC(String message) {
        log.info("[FANOUT][subscriber-C] Received: {}", message);
    }
}
