package com.datmt.rabbitmqproducer.pattern11_pubconfirm;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

/**
 * Pattern 11 - Publisher Confirms + Returns
 *
 * Closes the reliability loop on the sending side:
 *
 *   Publisher Confirms: broker acks back once the message is persisted to disk.
 *     → guarantees the message was received by the broker (not just TCP-acked).
 *
 *   Publisher Returns: producer is notified when a message is unroutable
 *     (no queue matches the routing key).
 *     → lets you detect and handle misconfigured routing keys.
 *
 * Required application.yaml:
 *   spring.rabbitmq.publisher-confirm-type: correlated
 *   spring.rabbitmq.publisher-returns: true
 *
 * Demo:
 *   POST /patterns/pubconfirm/send?routingKey=pubconfirm.ok   → confirm ack
 *   POST /patterns/pubconfirm/send?routingKey=no.such.queue   → confirm ack + return callback
 */
@Slf4j
@Configuration
public class PubConfirmConfig {

    public static final String EXCHANGE   = "pubconfirm.exchange";
    public static final String QUEUE      = "pubconfirm.queue";
    public static final String ROUTING_KEY = "pubconfirm.ok";

    @Bean
    DirectExchange pubConfirmExchange() {
        return new DirectExchange(EXCHANGE, true, false);
    }

    @Bean
    Queue pubConfirmQueue() {
        return QueueBuilder.durable(QUEUE).build();
    }

    @Bean
    Binding pubConfirmBinding() {
        return BindingBuilder.bind(pubConfirmQueue()).to(pubConfirmExchange()).with(ROUTING_KEY);
    }

    /**
     * Default RabbitTemplate used by all other patterns (no confirm/returns callbacks).
     *
     * WHY this is needed: defining any RabbitTemplate @Bean suppresses Spring Boot's
     * auto-configured one (@ConditionalOnMissingBean). Without this, confirmedRabbitTemplate
     * would be injected everywhere and its callbacks would fire for ALL patterns' messages.
     */
    @Bean
    @Primary
    RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory) {
        return new RabbitTemplate(connectionFactory);
    }

    /**
     * Pattern 11 only: RabbitTemplate with confirm and returns callbacks.
     * Injected exclusively into PubConfirmController via @Qualifier.
     */
    @Bean("confirmedRabbitTemplate")
    RabbitTemplate confirmedRabbitTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMandatory(true); // required for returns callback to fire

        // Confirm callback: called when broker acks or nacks the message
        template.setConfirmCallback((correlationData, ack, cause) -> {
            String id = correlationData != null ? correlationData.getId() : "unknown";
            if (ack) {
                log.info("[PUBCONFIRM] ✓ Broker confirmed message id={}", id);
            } else {
                log.warn("[PUBCONFIRM] ✗ Broker nacked message id={}, cause={}", id, cause);
            }
        });

        // Returns callback: called when message is unroutable (no matching queue)
        template.setReturnsCallback(returned -> log.warn(
                "[PUBCONFIRM] ✗ Message RETURNED (unroutable): exchange={}, routingKey={}, replyText={}, body={}",
                returned.getExchange(),
                returned.getRoutingKey(),
                returned.getReplyText(),
                new String(returned.getMessage().getBody())
        ));

        return template;
    }
}
