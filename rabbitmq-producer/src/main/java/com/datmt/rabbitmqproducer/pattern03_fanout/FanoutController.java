package com.datmt.rabbitmqproducer.pattern03_fanout;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.*;

/**
 * Pattern 03 - Fanout Exchange
 *
 * POST /patterns/fanout/send?message=broadcast+this
 * All 3 subscriber queues (A, B, C) will receive a copy.
 */
@Tag(name = "03 - Fanout Exchange")
@RestController
@RequestMapping("/patterns/fanout")
@RequiredArgsConstructor
public class FanoutController {

    private final RabbitTemplate rabbitTemplate;

    @PostMapping("/send")
    public String send(@RequestParam String message) {
        // routing key is ignored by fanout exchange
        rabbitTemplate.convertAndSend(FanoutExchangeConfig.EXCHANGE, "", message);
        return "Broadcast to all fanout subscribers: " + message;
    }
}
