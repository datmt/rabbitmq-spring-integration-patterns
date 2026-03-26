package com.datmt.rabbitmqproducer.pattern07_retry;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.*;

/**
 * Pattern 07 - Retry with Backoff
 *
 * POST /patterns/retry/send?message=hello         → succeeds on first try
 * POST /patterns/retry/send?message=fail+always   → retried 3 times (5s each), then DLQ
 *
 * Watch consumer logs for x-death retry count incrementing.
 */
@Tag(name = "07 - Retry with Backoff")
@RestController
@RequestMapping("/patterns/retry")
@RequiredArgsConstructor
public class RetryController {

    private final RabbitTemplate rabbitTemplate;

    @PostMapping("/send")
    public String send(@RequestParam String message) {
        rabbitTemplate.convertAndSend(RetryConfig.MAIN_EXCHANGE, RetryConfig.MAIN_RK, message);
        return "Sent to retry.main.queue: " + message;
    }
}
