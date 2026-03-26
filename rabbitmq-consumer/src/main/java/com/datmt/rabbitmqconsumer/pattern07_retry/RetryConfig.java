package com.datmt.rabbitmqconsumer.pattern07_retry;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RetryConfig {

    public static final String MAIN_QUEUE    = "retry.main.queue";
    public static final String MAIN_EXCHANGE = "retry.main.exchange";
    public static final String MAIN_RK       = "retry.main";
    public static final String WAIT_QUEUE    = "retry.wait.queue";
    public static final String WAIT_EXCHANGE = "retry.wait.exchange";
    public static final String WAIT_RK       = "retry.wait";
    public static final String FINAL_DLQ     = "retry.final.dlq.queue";
    public static final int    WAIT_TTL_MS   = 5_000;
    public static final int    MAX_RETRIES   = 3;

    @Bean DirectExchange consumerRetryMainExchange() { return new DirectExchange(MAIN_EXCHANGE, true, false); }
    @Bean DirectExchange consumerRetryWaitExchange() { return new DirectExchange(WAIT_EXCHANGE, true, false); }

    @Bean
    Queue consumerRetryMainQueue() {
        return QueueBuilder.durable(MAIN_QUEUE)
                .deadLetterExchange(WAIT_EXCHANGE)
                .deadLetterRoutingKey(WAIT_RK)
                .build();
    }

    @Bean
    Queue consumerRetryWaitQueue() {
        return QueueBuilder.durable(WAIT_QUEUE)
                .ttl(WAIT_TTL_MS)
                .deadLetterExchange(MAIN_EXCHANGE)
                .deadLetterRoutingKey(MAIN_RK)
                .build();
    }

    @Bean Queue consumerRetryFinalDlq() { return QueueBuilder.durable(FINAL_DLQ).build(); }

    @Bean Binding consumerRetryMainBinding() { return BindingBuilder.bind(consumerRetryMainQueue()).to(consumerRetryMainExchange()).with(MAIN_RK); }
    @Bean Binding consumerRetryWaitBinding() { return BindingBuilder.bind(consumerRetryWaitQueue()).to(consumerRetryWaitExchange()).with(WAIT_RK); }

    @Bean("retryManualAckFactory")
    SimpleRabbitListenerContainerFactory retryManualAckFactory(ConnectionFactory connectionFactory) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        return factory;
    }
}
