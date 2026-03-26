package com.datmt.rabbitmqproducer.pattern01_direct;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 01 - Direct Exchange
 *
 * Routes messages by exact routing key match.
 * - "order.info"  → direct.info.queue
 * - "order.error" → direct.error.queue
 *
 * Use case: send a message to a specific queue by name/key.
 */
@Configuration
public class DirectExchangeConfig {

    public static final String EXCHANGE   = "direct.exchange";
    public static final String INFO_QUEUE  = "direct.info.queue";
    public static final String ERROR_QUEUE = "direct.error.queue";
    public static final String KEY_INFO    = "order.info";
    public static final String KEY_ERROR   = "order.error";

    @Bean
    DirectExchange directExchange() {
        return new DirectExchange(EXCHANGE, true, false);
    }

    @Bean
    Queue directInfoQueue() {
        return QueueBuilder.durable(INFO_QUEUE).build();
    }

    @Bean
    Queue directErrorQueue() {
        return QueueBuilder.durable(ERROR_QUEUE).build();
    }

    @Bean
    Binding directInfoBinding() {
        return BindingBuilder.bind(directInfoQueue()).to(directExchange()).with(KEY_INFO);
    }

    @Bean
    Binding directErrorBinding() {
        return BindingBuilder.bind(directErrorQueue()).to(directExchange()).with(KEY_ERROR);
    }
}
