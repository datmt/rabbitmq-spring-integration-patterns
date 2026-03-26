package com.datmt.rabbitmqconsumer.pattern07_retry;

import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * Pattern 07 - Retry with Backoff Listener
 *
 * RabbitMQ injects an x-death header on each dead-letter cycle.
 * Each entry tracks: queue, exchange, routing-key, reason, count.
 *
 * Retry flow:
 *   1. Message arrives at retry.main.queue
 *   2. If it contains "fail": nack(requeue=false) → DLX → retry.wait.queue
 *   3. Wait 5s (TTL) → dead-letters back to retry.main.queue
 *   4. Repeat up to MAX_RETRIES=3 times
 *   5. After 3 failures: publish to retry.final.dlq.queue and ack
 */
@Slf4j
@Component
public class RetryListener {

    private final RabbitTemplate rabbitTemplate;

    public RetryListener(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    @RabbitListener(queues = RetryConfig.MAIN_QUEUE, containerFactory = "retryManualAckFactory")
    public void handle(Message message,
                       Channel channel,
                       @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        String body = new String(message.getBody());
        long retryCount = getRetryCount(message);

        log.info("[RETRY] Attempt #{} processing: {}", retryCount + 1, body);

        if (body.toLowerCase().contains("fail")) {
            if (retryCount >= RetryConfig.MAX_RETRIES) {
                log.error("[RETRY] Max retries ({}) exhausted. Sending to final DLQ: {}", RetryConfig.MAX_RETRIES, body);
                rabbitTemplate.convertAndSend(RetryConfig.FINAL_DLQ, body);
                channel.basicAck(deliveryTag, false);
            } else {
                log.warn("[RETRY] Failed (attempt #{}). Will retry in {}ms: {}", retryCount + 1, RetryConfig.WAIT_TTL_MS, body);
                channel.basicNack(deliveryTag, false, false); // triggers DLX → wait queue
            }
        } else {
            log.info("[RETRY] Success on attempt #{}: {}", retryCount + 1, body);
            channel.basicAck(deliveryTag, false);
        }
    }

    @RabbitListener(queues = RetryConfig.FINAL_DLQ)
    public void onFinalDlq(String message) {
        log.error("[RETRY][final-dlq] ☠ Exhausted all retries: {}", message);
    }

    /**
     * Reads the x-death header to count how many times this message
     * has been dead-lettered through the wait queue.
     */
    @SuppressWarnings("unchecked")
    private long getRetryCount(Message message) {
        List<Map<String, Object>> xDeath =
                (List<Map<String, Object>>) message.getMessageProperties().getHeaders().get("x-death");

        if (xDeath == null || xDeath.isEmpty()) {
            return 0L;
        }
        return xDeath.stream()
                .filter(entry -> RetryConfig.WAIT_QUEUE.equals(entry.get("queue")))
                .mapToLong(entry -> ((Number) entry.getOrDefault("count", 0L)).longValue())
                .sum();
    }
}
