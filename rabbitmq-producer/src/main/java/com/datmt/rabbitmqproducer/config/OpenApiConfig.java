package com.datmt.rabbitmqproducer.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.tags.Tag;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
public class OpenApiConfig {

    @Bean
    OpenAPI openAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("RabbitMQ Patterns Demo")
                        .description("REST endpoints to trigger each RabbitMQ messaging pattern")
                        .version("1.0.0"))
                .tags(List.of(
                        new Tag().name("01 - Direct Exchange").description("Exact routing key match"),
                        new Tag().name("02 - Topic Exchange").description("Wildcard routing (order.*, #.error)"),
                        new Tag().name("03 - Fanout Exchange").description("Pub/Sub broadcast to all subscribers"),
                        new Tag().name("04 - Work Queue").description("Competing consumers with prefetch=1"),
                        new Tag().name("05 - Manual Ack").description("At-least-once delivery with MANUAL ack mode"),
                        new Tag().name("06 - Dead Letter Queue").description("Failed messages routed to DLQ via DLX"),
                        new Tag().name("07 - Retry with Backoff").description("Queue chain: main → wait(5s) → main, then final DLQ"),
                        new Tag().name("08 - RPC").description("Request-reply over RabbitMQ (synchronous semantics)"),
                        new Tag().name("09 - Delayed Messages").description("TTL + DLX holding queue, no plugin required"),
                        new Tag().name("10 - Priority Queue").description("x-max-priority=10, higher priority consumed first"),
                        new Tag().name("11 - Publisher Confirms").description("Broker ack + unroutable message returns"),
                        new Tag().name("12 - Transactional Outbox").description("Atomic DB write + RabbitMQ publish via outbox poller")
                ));
    }
}
