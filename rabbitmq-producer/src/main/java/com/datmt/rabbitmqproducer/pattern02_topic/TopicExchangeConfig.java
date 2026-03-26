package com.datmt.rabbitmqproducer.pattern02_topic;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 02 - Topic Exchange
 *
 * Routes by routing key patterns using wildcards:
 *   * (star)  = exactly one word
 *   # (hash)  = zero or more words
 *
 * Bindings:
 *   "order.*"  → topic.orders.queue   (matches order.created, order.shipped, ...)
 *   "#.error"  → topic.errors.queue   (matches order.error, payment.error, any.thing.error, ...)
 *
 * Try routing keys: order.created / order.error / payment.error / user.registered
 */
@Configuration
public class TopicExchangeConfig {

    public static final String EXCHANGE      = "topic.exchange";
    public static final String ORDERS_QUEUE  = "topic.orders.queue";
    public static final String ERRORS_QUEUE  = "topic.errors.queue";
    public static final String PATTERN_ORDERS = "order.*";
    public static final String PATTERN_ERRORS = "#.error";

    @Bean
    TopicExchange topicExchange() {
        return new TopicExchange(EXCHANGE, true, false);
    }

    @Bean
    Queue topicOrdersQueue() {
        return QueueBuilder.durable(ORDERS_QUEUE).build();
    }

    @Bean
    Queue topicErrorsQueue() {
        return QueueBuilder.durable(ERRORS_QUEUE).build();
    }

    @Bean
    Binding topicOrdersBinding() {
        return BindingBuilder.bind(topicOrdersQueue()).to(topicExchange()).with(PATTERN_ORDERS);
    }

    @Bean
    Binding topicErrorsBinding() {
        return BindingBuilder.bind(topicErrorsQueue()).to(topicExchange()).with(PATTERN_ERRORS);
    }
}
