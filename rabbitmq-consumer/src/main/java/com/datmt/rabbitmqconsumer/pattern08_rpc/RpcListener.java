package com.datmt.rabbitmqconsumer.pattern08_rpc;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * Pattern 08 - RPC Listener
 *
 * Returns a value from the @RabbitListener method.
 * Spring AMQP automatically reads the replyTo header from the request
 * and sends the return value to that queue with the matching correlationId.
 *
 * The producer's RabbitTemplate.convertSendAndReceive() blocks until it
 * receives a message on the auto-created reply queue with the matching correlationId.
 */
@Slf4j
@Component
public class RpcListener {

    @RabbitListener(queues = RpcConfig.RPC_QUEUE)
    public String handleRpcRequest(String request) {
        log.info("[RPC] Received request: {}", request);
        String response = "Processed: " + request.toUpperCase();
        log.info("[RPC] Sending reply: {}", response);
        return response; // Spring AMQP routes this to the replyTo queue
    }
}
