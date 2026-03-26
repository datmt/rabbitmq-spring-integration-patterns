package com.datmt.rabbitmqconsumer.pattern06_dlq;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class DlqConfig {

    public static final String MAIN_QUEUE  = "dlq.main.queue";
    public static final String DLX         = "dlx.exchange";
    public static final String DEAD_QUEUE  = "dlq.dead.queue";
    public static final String DEAD_RK     = "dead";

    @Bean DirectExchange consumerDlxExchange() { return new DirectExchange(DLX, true, false); }

    @Bean
    Queue consumerDlqMainQueue() {
        return QueueBuilder.durable(MAIN_QUEUE)
                .deadLetterExchange(DLX)
                .deadLetterRoutingKey(DEAD_RK)
                .build();
    }

    @Bean Queue consumerDlqDeadQueue() { return QueueBuilder.durable(DEAD_QUEUE).build(); }

    @Bean Binding consumerDlqDeadBinding() {
        return BindingBuilder.bind(consumerDlqDeadQueue()).to(consumerDlxExchange()).with(DEAD_RK);
    }

    @Bean("dlqManualAckFactory")
    SimpleRabbitListenerContainerFactory dlqManualAckFactory(ConnectionFactory connectionFactory) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        return factory;
    }
}
