package com.datmt.rabbitmqconsumer.pattern02_topic;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 02 - Topic Exchange Consumer
 *
 * "order.*"  queue receives: order.created, order.shipped, order.error, ...
 * "#.error"  queue receives: order.error, payment.error, any.nested.error, ...
 *
 * Note: routing key "order.error" matches BOTH patterns — both queues receive it.
 */
@Slf4j
@Configuration
public class TopicListener {

    static final String EXCHANGE       = "topic.exchange";
    static final String ORDERS_QUEUE   = "topic.orders.queue";
    static final String ERRORS_QUEUE   = "topic.errors.queue";
    static final String PATTERN_ORDERS = "order.*";
    static final String PATTERN_ERRORS = "#.error";

    @Bean TopicExchange consumerTopicExchange()    { return new TopicExchange(EXCHANGE, true, false); }
    @Bean Queue consumerTopicOrdersQueue()         { return QueueBuilder.durable(ORDERS_QUEUE).build(); }
    @Bean Queue consumerTopicErrorsQueue()         { return QueueBuilder.durable(ERRORS_QUEUE).build(); }
    @Bean Binding consumerTopicOrdersBinding()     { return BindingBuilder.bind(consumerTopicOrdersQueue()).to(consumerTopicExchange()).with(PATTERN_ORDERS); }
    @Bean Binding consumerTopicErrorsBinding()     { return BindingBuilder.bind(consumerTopicErrorsQueue()).to(consumerTopicExchange()).with(PATTERN_ERRORS); }

    @RabbitListener(queues = ORDERS_QUEUE)
    public void onOrder(String message) {
        log.info("[TOPIC][orders] Received (matched 'order.*'): {}", message);
    }

    @RabbitListener(queues = ERRORS_QUEUE)
    public void onError(String message) {
        log.warn("[TOPIC][errors] Received (matched '#.error'): {}", message);
    }
}
