package com.datmt.rabbitmqproducer.pattern04_workqueue;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.*;

/**
 * Pattern 04 - Work Queue
 *
 * POST /patterns/workqueue/send?count=10
 * Sends N tasks to a queue consumed by 3 competing workers.
 * Watch the logs to see tasks distributed across workers.
 */
@Tag(name = "04 - Work Queue")
@RestController
@RequestMapping("/patterns/workqueue")
@RequiredArgsConstructor
public class WorkQueueController {

    private final RabbitTemplate rabbitTemplate;

    @PostMapping("/send")
    public String send(@RequestParam(defaultValue = "9") int count) {
        for (int i = 1; i <= count; i++) {
            String task = "Task #%d".formatted(i);
            rabbitTemplate.convertAndSend(WorkQueueConfig.QUEUE, task);
        }
        return "Sent %d tasks to workqueue.queue".formatted(count);
    }
}
