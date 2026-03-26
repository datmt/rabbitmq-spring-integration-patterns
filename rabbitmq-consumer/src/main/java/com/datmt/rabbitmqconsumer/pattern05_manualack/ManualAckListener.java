package com.datmt.rabbitmqconsumer.pattern05_manualack;

import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * Pattern 05 - Manual Acknowledgment Listener
 *
 * Explicitly acks or nacks based on message content:
 *   - Message contains "fail": nack with requeue=true (message returns to queue)
 *   - Otherwise: process and ack
 *
 * The Channel and delivery tag are injected via @Header.
 */
@Slf4j
@Component
public class ManualAckListener {

    @RabbitListener(queues = ManualAckConfig.QUEUE, containerFactory = "manualAckContainerFactory")
    public void handle(String message,
                       Channel channel,
                       @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        log.info("[MANUAL-ACK] Processing: {}", message);

        if (message.toLowerCase().contains("fail")) {
            log.warn("[MANUAL-ACK] Simulated failure — nacking with requeue=true: {}", message);
            // requeue=true: message goes back to the front of the queue
            // requeue=false: message is discarded (or dead-lettered if DLX configured)
            channel.basicNack(deliveryTag, false, true);
        } else {
            log.info("[MANUAL-ACK] Success — acking: {}", message);
            channel.basicAck(deliveryTag, false);
        }
    }
}
