package com.datmt.rabbitmqconsumer.pattern11_pubconfirm;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 11 - Publisher Confirms Consumer
 *
 * Receives successfully-routed messages. Unroutable messages are returned
 * to the producer (ReturnsCallback) and never reach any queue.
 */
@Slf4j
@Configuration
public class PubConfirmListener {

    static final String EXCHANGE    = "pubconfirm.exchange";
    static final String QUEUE       = "pubconfirm.queue";
    static final String ROUTING_KEY = "pubconfirm.ok";

    @Bean DirectExchange consumerPubConfirmExchange()  { return new DirectExchange(EXCHANGE, true, false); }
    @Bean Queue consumerPubConfirmQueue()              { return QueueBuilder.durable(QUEUE).build(); }
    @Bean Binding consumerPubConfirmBinding()          {
        return BindingBuilder.bind(consumerPubConfirmQueue())
                .to(consumerPubConfirmExchange()).with(ROUTING_KEY);
    }

    @RabbitListener(queues = QUEUE)
    public void onConfirmedMessage(String message) {
        log.info("[PUBCONFIRM] Received confirmed message: {}", message);
    }
}
