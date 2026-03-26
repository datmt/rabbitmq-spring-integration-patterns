package com.datmt.rabbitmqproducer.pattern08_rpc;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.*;

/**
 * Pattern 08 - RPC over RabbitMQ
 *
 * GET /patterns/rpc/call?message=hello
 * Blocks until the consumer replies (or 5s timeout). Returns the reply.
 */
@Tag(name = "08 - RPC")
@Slf4j
@RestController
@RequestMapping("/patterns/rpc")
@RequiredArgsConstructor
public class RpcController {

    private final RabbitTemplate rabbitTemplate;

    @GetMapping("/call")
    public String call(@RequestParam String message) {
        log.info("[RPC] Sending request: {}", message);
        Object reply = rabbitTemplate.convertSendAndReceive(RpcConfig.RPC_QUEUE, message);
        if (reply == null) {
            return "No reply received (timeout or consumer unavailable)";
        }
        log.info("[RPC] Received reply: {}", reply);
        return "Reply: " + reply;
    }
}
