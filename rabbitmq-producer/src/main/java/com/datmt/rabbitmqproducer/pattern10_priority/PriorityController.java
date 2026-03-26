package com.datmt.rabbitmqproducer.pattern10_priority;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessagePropertiesBuilder;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.*;

/**
 * Pattern 10 - Priority Queue
 *
 * POST /patterns/priority/batch
 * Sends 9 messages with priorities 1, 5, 10 (3 each) in order.
 * Consumer should receive them in descending priority order (10s first, then 5s, then 1s)
 * IF there is a backlog. Stop the consumer, send the batch, then restart to see ordering.
 *
 * POST /patterns/priority/send?message=urgent&priority=10
 */
@Tag(name = "10 - Priority Queue")
@Slf4j
@RestController
@RequestMapping("/patterns/priority")
@RequiredArgsConstructor
public class PriorityController {

    private final RabbitTemplate rabbitTemplate;

    @PostMapping("/send")
    public String send(@RequestParam String message,
                       @RequestParam(defaultValue = "5") int priority) {
        sendWithPriority(message, priority);
        return "Sent with priority=%d: %s".formatted(priority, message);
    }

    @PostMapping("/batch")
    public String sendBatch() {
        // Send in low-to-high order; consumer should receive in high-to-low order
        int[] priorities = {1, 5, 10};
        for (int p : priorities) {
            for (int i = 1; i <= 3; i++) {
                sendWithPriority("Priority-%d message #%d".formatted(p, i), p);
            }
        }
        return "Sent 9 messages (3x priority=1, 3x priority=5, 3x priority=10). Consumer receives 10s first.";
    }

    private void sendWithPriority(String text, int priority) {
        Message msg = MessageBuilder
                .withBody(text.getBytes())
                .andProperties(
                        MessagePropertiesBuilder.newInstance()
                                .setPriority(priority)
                                .build()
                )
                .build();
        rabbitTemplate.send(PriorityConfig.QUEUE, msg);
        log.info("[PRIORITY] Sent priority={}: {}", priority, text);
    }
}
