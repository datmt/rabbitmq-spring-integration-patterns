package com.datmt.rabbitmqproducer.pattern01_direct;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.*;

/**
 * Pattern 01 - Direct Exchange
 *
 * POST /patterns/direct/send?routingKey=order.info&message=hello
 * POST /patterns/direct/send?routingKey=order.error&message=something+broke
 */
@Tag(name = "01 - Direct Exchange")
@RestController
@RequestMapping("/patterns/direct")
@RequiredArgsConstructor
@Slf4j
public class DirectController {

    private final RabbitTemplate rabbitTemplate;

    @PostMapping("/send")
    public String send(@RequestParam String routingKey, @RequestParam String message) {
        log.info("Sending to direct.exchange with routingKey='{}': {}", routingKey, message);
        rabbitTemplate.convertAndSend(DirectExchangeConfig.EXCHANGE, routingKey, message);
        return "Sent to direct.exchange with routingKey=%s: %s".formatted(routingKey, message);
    }
}
