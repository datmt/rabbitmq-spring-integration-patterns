package com.datmt.rabbitmqproducer.pattern09_delayed;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;

/**
 * Pattern 09 - Delayed Messages
 *
 * POST /patterns/delayed/send?message=hello
 * Message is held for 5 seconds (DEFAULT_TTL_MS) before reaching the consumer.
 * Watch the logs: consumer receives it ~5s after this endpoint returns.
 */
@Tag(name = "09 - Delayed Messages")
@Slf4j
@RestController
@RequestMapping("/patterns/delayed")
@RequiredArgsConstructor
public class DelayedController {

    private final RabbitTemplate rabbitTemplate;

    @PostMapping("/send")
    public String send(@RequestParam String message) {
        String payload = "[sent at %s] %s".formatted(Instant.now(), message);
        rabbitTemplate.convertAndSend(DelayedConfig.HOLDING_QUEUE, payload);
        log.info("[DELAYED] Queued message, will be delivered in ~{}ms: {}", DelayedConfig.DEFAULT_TTL_MS, message);
        return "Message queued with %dms delay: %s".formatted(DelayedConfig.DEFAULT_TTL_MS, message);
    }
}
