package com.datmt.rabbitmqproducer.pattern11_pubconfirm;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

/**
 * Pattern 11 - Publisher Confirms + Returns
 *
 * POST /patterns/pubconfirm/send?routingKey=pubconfirm.ok&message=hello
 *   → Confirm callback fires with ack=true
 *
 * POST /patterns/pubconfirm/send?routingKey=nonexistent.key&message=hello
 *   → Returns callback fires (unroutable), then confirm callback fires with ack=true
 *     (broker accepted the message, but it was returned because no queue matched)
 */
@Tag(name = "11 - Publisher Confirms")
@Slf4j
@RestController
@RequestMapping("/patterns/pubconfirm")
public class PubConfirmController {

    private final RabbitTemplate confirmedRabbitTemplate;

    public PubConfirmController(@Qualifier("confirmedRabbitTemplate") RabbitTemplate confirmedRabbitTemplate) {
        this.confirmedRabbitTemplate = confirmedRabbitTemplate;
    }

    @PostMapping("/send")
    public String send(@RequestParam String routingKey, @RequestParam String message) {
        String msgId = UUID.randomUUID().toString().substring(0, 8);
        CorrelationData correlationData = new CorrelationData(msgId);

        log.info("[PUBCONFIRM] Sending id={}, routingKey={}: {}", msgId, routingKey, message);
        confirmedRabbitTemplate.convertAndSend(
                PubConfirmConfig.EXCHANGE,
                routingKey,
                message,
                correlationData
        );
        return "Sent id=%s to exchange=%s routingKey=%s — watch logs for confirm/return callbacks"
                .formatted(msgId, PubConfirmConfig.EXCHANGE, routingKey);
    }
}
