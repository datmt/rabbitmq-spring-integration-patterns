package com.datmt.rabbitmqproducer.pattern12_outbox;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

/**
 * Pattern 12 - Transactional Outbox
 *
 * POST /patterns/outbox/create?payload=order+created
 * Writes the event to the outbox table atomically (same DB transaction as business logic).
 * The poller picks it up within 2 seconds and publishes to RabbitMQ.
 *
 * To demonstrate the dual-write problem: imagine a crash between DB commit and RabbitMQ publish.
 * With the outbox pattern, the event is never lost — the poller retries on restart.
 */
@Tag(name = "12 - Transactional Outbox")
@Slf4j
@RestController
@RequestMapping("/patterns/outbox")
@RequiredArgsConstructor
public class OutboxController {

    private final OutboxEventRepository outboxEventRepository;

    @PostMapping("/create")
    @Transactional
    public String create(@RequestParam String payload) {
        // In real code this would also include the actual business entity save
        // in the same transaction, e.g.: orderRepository.save(order)
        OutboxEvent event = outboxEventRepository.save(new OutboxEvent(payload));
        log.info("[OUTBOX] Saved outbox event id={}: {}", event.getId(), payload);
        return "Outbox event id=%d saved. Poller will publish within 2s.".formatted(event.getId());
    }

    @GetMapping("/pending")
    public long pendingCount() {
        return outboxEventRepository.findAll().stream()
                .filter(e -> !e.isPublished())
                .count();
    }
}
