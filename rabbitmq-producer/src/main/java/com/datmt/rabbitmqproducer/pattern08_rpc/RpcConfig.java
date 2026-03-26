package com.datmt.rabbitmqproducer.pattern08_rpc;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Pattern 08 - Request-Reply (RPC over RabbitMQ)
 *
 * Provides synchronous-style semantics over an async transport.
 *
 * Flow:
 *   Producer                              Consumer
 *     │── send(rpc.queue, replyTo, corrId)──▶│
 *     │                                       │ process
 *     │◀── reply(replyTo queue, corrId) ──────│
 *
 * Spring's RabbitTemplate.convertSendAndReceive() handles:
 *   - generating a correlationId
 *   - creating a temporary reply queue
 *   - blocking until the correlated reply arrives (or timeout)
 *
 * Use sparingly: it couples producer and consumer and reintroduces latency.
 * Good for: distributed validation, lookup, calculation where you need the result.
 */
@Configuration
public class RpcConfig {

    public static final String RPC_QUEUE = "rpc.queue";

    @Bean
    Queue rpcQueue() {
        return QueueBuilder.durable(RPC_QUEUE).build();
    }
}
