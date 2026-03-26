package com.datmt.rabbitmqconsumer.pattern09_delayed;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * Pattern 09 - Delayed Messages Listener
 *
 * Receives messages from the target queue after the TTL expires on the holding queue.
 * The message body includes the original send time so you can verify the delay.
 */
@Slf4j
@Component
public class DelayedListener {

    @RabbitListener(queues = DelayedConfig.TARGET_QUEUE)
    public void onDelayedMessage(String message) {
        log.info("[DELAYED] Received at {}: {}", Instant.now(), message);
        // Message body contains "[sent at <time>] <original message>"
        // Compare timestamps to verify the ~5s delay
    }
}
