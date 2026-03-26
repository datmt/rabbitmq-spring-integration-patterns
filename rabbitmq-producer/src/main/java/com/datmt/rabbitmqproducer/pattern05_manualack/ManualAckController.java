package com.datmt.rabbitmqproducer.pattern05_manualack;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessagePropertiesBuilder;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.web.bind.annotation.*;

/**
 * Pattern 05 - Manual Acknowledgment
 *
 * POST /patterns/manualack/send?message=process+this        → consumer acks after processing
 * POST /patterns/manualack/send?message=fail+this+message   → consumer nacks, message requeued
 *
 * Sends with PERSISTENT delivery mode so messages survive broker restart.
 */
@Tag(name = "05 - Manual Ack")
@RestController
@RequestMapping("/patterns/manualack")
@RequiredArgsConstructor
public class ManualAckController {

    private final RabbitTemplate rabbitTemplate;

    @PostMapping("/send")
    public String send(@RequestParam String message) {
        Message amqpMessage = MessageBuilder
                .withBody(message.getBytes())
                .andProperties(
                        MessagePropertiesBuilder.newInstance()
                                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                                .build()
                )
                .build();

        rabbitTemplate.send(ManualAckConfig.QUEUE, amqpMessage);
        return "Sent persistent message: " + message;
    }
}
