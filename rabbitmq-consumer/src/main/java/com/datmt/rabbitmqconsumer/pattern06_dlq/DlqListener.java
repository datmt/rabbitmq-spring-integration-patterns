package com.datmt.rabbitmqconsumer.pattern06_dlq;

import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * Pattern 06 - Dead Letter Queue Listener
 *
 * Main queue listener: nacks "poison" messages → they go to dlq.dead.queue via DLX.
 * Dead queue listener: receives and inspects failed messages.
 */
@Slf4j
@Component
public class DlqListener {

    @RabbitListener(queues = DlqConfig.MAIN_QUEUE, containerFactory = "dlqManualAckFactory")
    public void onMain(String message,
                       Channel channel,
                       @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        if (message.toLowerCase().contains("poison")) {
            log.warn("[DLQ][main ] Rejecting poison message → routing to DLQ: {}", message);
            // requeue=false is required to trigger the DLX routing
            channel.basicNack(deliveryTag, false, false);
        } else {
            log.info("[DLQ][main ] Processed: {}", message);
            channel.basicAck(deliveryTag, false);
        }
    }

    @RabbitListener(queues = DlqConfig.DEAD_QUEUE)
    public void onDead(String message) {
        log.error("[DLQ][dead ] ☠ Received dead-lettered message: {}", message);
        // In production: alert, store for manual review, or schedule a retry
    }
}
