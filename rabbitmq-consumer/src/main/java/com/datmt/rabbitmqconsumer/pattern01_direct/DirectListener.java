package com.datmt.rabbitmqconsumer.pattern01_direct;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 01 - Direct Exchange Consumer
 *
 * Two listeners bound to different routing keys on the same direct exchange.
 * Each listener only receives messages matching its exact routing key.
 */
@Slf4j
@Configuration
public class DirectListener {

    // --- Infrastructure declarations (idempotent - safe to declare on both sides) ---

    static final String EXCHANGE    = "direct.exchange";
    static final String INFO_QUEUE  = "direct.info.queue";
    static final String ERROR_QUEUE = "direct.error.queue";
    static final String KEY_INFO    = "order.info";
    static final String KEY_ERROR   = "order.error";

    @Bean DirectExchange consumerDirectExchange()   { return new DirectExchange(EXCHANGE, true, false); }
    @Bean Queue consumerDirectInfoQueue()           { return QueueBuilder.durable(INFO_QUEUE).build(); }
    @Bean Queue consumerDirectErrorQueue()          { return QueueBuilder.durable(ERROR_QUEUE).build(); }
    @Bean Binding consumerDirectInfoBinding()       { return BindingBuilder.bind(consumerDirectInfoQueue()).to(consumerDirectExchange()).with(KEY_INFO); }
    @Bean Binding consumerDirectErrorBinding()      { return BindingBuilder.bind(consumerDirectErrorQueue()).to(consumerDirectExchange()).with(KEY_ERROR); }

    // --- Listeners ---

    @RabbitListener(queues = INFO_QUEUE)
    public void onInfo(String message) {
        log.info("[DIRECT][info ] Received: {}", message);
    }

    @RabbitListener(queues = ERROR_QUEUE)
    public void onError(String message) {
        log.warn("[DIRECT][error] Received: {}", message);
    }
}
