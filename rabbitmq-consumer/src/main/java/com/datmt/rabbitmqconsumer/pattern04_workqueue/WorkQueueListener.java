package com.datmt.rabbitmqconsumer.pattern04_workqueue;

import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * Pattern 04 - Work Queue Listener
 *
 * 3 competing consumer threads. Each simulates 1s of work.
 * Watch the thread names in the logs — tasks are distributed across workers.
 */
@Slf4j
@Component
public class WorkQueueListener {

    @RabbitListener(queues = WorkQueueConfig.QUEUE, containerFactory = "workQueueContainerFactory")
    public void handleTask(String task) throws InterruptedException {
        log.info("[WORKQUEUE] [{}] Starting: {}", Thread.currentThread().getName(), task);
        Thread.sleep(1000); // simulate work
        log.info("[WORKQUEUE] [{}] Finished: {}", Thread.currentThread().getName(), task);
    }
}
