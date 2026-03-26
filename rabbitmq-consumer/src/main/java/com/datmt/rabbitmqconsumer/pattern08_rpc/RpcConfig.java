package com.datmt.rabbitmqconsumer.pattern08_rpc;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RpcConfig {

    public static final String RPC_QUEUE = "rpc.queue";

    @Bean
    Queue consumerRpcQueue() {
        return QueueBuilder.durable(RPC_QUEUE).build();
    }
}
