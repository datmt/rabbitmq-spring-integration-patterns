package com.datmt.rabbitmqconsumer.pattern05_manualack;

import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 05 - Manual Acknowledgment Config
 *
 * AcknowledgeMode.MANUAL: consumer calls channel.basicAck() or channel.basicNack() explicitly.
 * If the consumer crashes without acking, the message returns to the queue.
 *
 * Compare with AcknowledgeMode.AUTO (default): acks immediately on message delivery,
 * even if the consumer hasn't finished processing — message is lost on crash.
 */
@Configuration
public class ManualAckConfig {

    public static final String QUEUE = "manualack.queue";

    @Bean
    Queue consumerManualAckQueue() {
        return QueueBuilder.durable(QUEUE).build();
    }

    @Bean("manualAckContainerFactory")
    SimpleRabbitListenerContainerFactory manualAckContainerFactory(ConnectionFactory connectionFactory) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        return factory;
    }
}
