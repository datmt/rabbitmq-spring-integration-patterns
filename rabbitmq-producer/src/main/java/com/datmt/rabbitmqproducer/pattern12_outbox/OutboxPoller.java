package com.datmt.rabbitmqproducer.pattern12_outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * Polls the outbox table every 2 seconds, publishes unpublished events to RabbitMQ,
 * then marks them as published — all within a single transaction.
 *
 * At-least-once guarantee: if the app crashes after publishing but before
 * marking as published, the event is re-published on the next poll cycle.
 * The consumer must handle duplicate delivery idempotently.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxPoller {

    private final OutboxEventRepository outboxEventRepository;
    private final RabbitTemplate rabbitTemplate;

    @Scheduled(fixedDelay = 2000)
    @Transactional
    public void pollAndPublish() {
        List<OutboxEvent> events = outboxEventRepository.findUnpublishedForUpdate();

        if (events.isEmpty()) {
            return;
        }

        log.info("[OUTBOX] Polling: found {} unpublished event(s)", events.size());

        for (OutboxEvent event : events) {
            try {
                rabbitTemplate.convertAndSend(OutboxConfig.QUEUE, event.getPayload());
                event.setPublished(true);
                log.info("[OUTBOX] Published event id={}: {}", event.getId(), event.getPayload());
            } catch (Exception e) {
                log.error("[OUTBOX] Failed to publish event id={}, will retry: {}", event.getId(), e.getMessage());
                // Do not mark as published — will be retried next poll cycle
            }
        }

        outboxEventRepository.saveAll(events);
    }
}
