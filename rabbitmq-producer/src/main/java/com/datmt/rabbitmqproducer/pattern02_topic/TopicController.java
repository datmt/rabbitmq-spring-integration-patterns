package com.datmt.rabbitmqproducer.pattern02_topic;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.*;

/**
 * Pattern 02 - Topic Exchange
 *
 * POST /patterns/topic/send?routingKey=order.created&message=hello
 * POST /patterns/topic/send?routingKey=payment.error&message=card+declined
 * POST /patterns/topic/send?routingKey=order.error&message=goes+to+both+queues
 * POST /patterns/topic/send?routingKey=user.registered&message=goes+to+no+queue
 */
@Tag(name = "02 - Topic Exchange")
@RestController
@RequestMapping("/patterns/topic")
@RequiredArgsConstructor
public class TopicController {

    private final RabbitTemplate rabbitTemplate;

    @PostMapping("/send")
    public String send(@RequestParam String routingKey, @RequestParam String message) {
        rabbitTemplate.convertAndSend(TopicExchangeConfig.EXCHANGE, routingKey, message);
        return "Sent to topic.exchange with routingKey=%s: %s".formatted(routingKey, message);
    }
}
