package com.datmt.rabbitmqconsumer.pattern10_priority;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * Pattern 10 - Priority Queue Listener
 *
 * Logs the priority of each received message.
 * To see priority ordering in action:
 *   1. Stop this consumer
 *   2. POST /patterns/priority/batch to enqueue 9 messages (priorities 1, 5, 10)
 *   3. Restart the consumer
 *   4. Messages arrive in order: priority 10 first, then 5, then 1
 */
@Slf4j
@Component
public class PriorityListener {

    @RabbitListener(queues = PriorityConfig.QUEUE)
    public void onMessage(Message message) {
        Integer priority = message.getMessageProperties().getPriority();
        String body = new String(message.getBody());
        log.info("[PRIORITY] priority={} message: {}", priority, body);
    }
}
