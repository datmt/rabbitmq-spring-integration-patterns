package com.datmt.rabbitmqproducer.pattern06_dlq;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.*;

/**
 * Pattern 06 - Dead Letter Queue
 *
 * POST /patterns/dlq/send?message=process+this   → consumer acks, processed normally
 * POST /patterns/dlq/send?message=poison+pill    → consumer nacks, routed to DLQ
 *
 * Watch consumer logs: "poison" messages appear in dlq.dead.queue.
 */
@Tag(name = "06 - Dead Letter Queue")
@RestController
@RequestMapping("/patterns/dlq")
@RequiredArgsConstructor
public class DlqController {

    private final RabbitTemplate rabbitTemplate;

    @PostMapping("/send")
    public String send(@RequestParam String message) {
        rabbitTemplate.convertAndSend(DlqConfig.MAIN_QUEUE, message);
        return "Sent to dlq.main.queue: " + message;
    }
}
