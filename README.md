# RabbitMQ Patterns Demo

A Spring Boot 4 multi-module project demonstrating 12 RabbitMQ messaging patterns.

## Modules

| Module | Port | Role |
|---|---|---|
| `rabbitmq-producer` | 8080 | REST endpoints to trigger each pattern |
| `rabbitmq-consumer` | 8081 | Listeners that receive and log messages |

## Running

**Prerequisites:** RabbitMQ on `localhost:5672`, PostgreSQL on `localhost:5432` (only needed for Pattern 12).

```bash
# Terminal 1 — producer
cd rabbitmq-producer
mvn spring-boot:run

# Terminal 2 — consumer
cd rabbitmq-consumer
mvn spring-boot:run
```

Swagger UI: [http://localhost:8080/swagger-ui/index.html](http://localhost:8080/swagger-ui/index.html)

---

## Pattern 01 — Direct Exchange

**Concept:** Routes messages by exact routing key match. The exchange inspects the routing key and delivers only to the queue whose binding key matches exactly.

**Use cases:**
- Order routing by status (`order.created`, `order.cancelled`)
- Log routing by severity (`log.info`, `log.error`)
- Sending a task to a specific named worker queue

```mermaid
flowchart LR
    P([Producer]) -->|routingKey=order.info| EX{direct.exchange}
    EX -->|binding: order.info| Q1[direct.info.queue]
    EX -->|binding: order.error| Q2[direct.error.queue]
    Q1 --> C1([Info Consumer])
    Q2 --> C2([Error Consumer])

    style EX fill:#f5a623,color:#000
```

**Try it:**
```bash
curl -X POST "http://localhost:8080/patterns/direct/send?routingKey=order.info&message=hello"
curl -X POST "http://localhost:8080/patterns/direct/send?routingKey=order.error&message=something+broke"
```

---

## Pattern 02 — Topic Exchange

**Concept:** Routes by routing key patterns using wildcards. `*` matches exactly one word, `#` matches zero or more words. A message can match multiple bindings and be delivered to multiple queues.

**Use cases:**
- Event-driven architectures where services subscribe to the event granularity they need
- Multi-tenant systems routing by `tenant.event.type`
- Log aggregation where errors go to both an error queue and a general queue

```mermaid
flowchart LR
    P([Producer]) -->|routingKey=order.created| EX{topic.exchange}
    P2([Producer]) -->|routingKey=payment.error| EX
    P3([Producer]) -->|routingKey=order.error| EX

    EX -->|binding: order.*| Q1[topic.orders.queue]
    EX -->|binding: #.error| Q2[topic.errors.queue]

    Q1 --> C1([Orders Consumer])
    Q2 --> C2([Errors Consumer])

    style EX fill:#f5a623,color:#000
    style P3 fill:#e74c3c,color:#fff
```

> `order.error` matches **both** patterns — both queues receive it.

**Try it:**
```bash
curl -X POST "http://localhost:8080/patterns/topic/send?routingKey=order.created&message=new+order"
curl -X POST "http://localhost:8080/patterns/topic/send?routingKey=payment.error&message=card+declined"
curl -X POST "http://localhost:8080/patterns/topic/send?routingKey=order.error&message=goes+to+both+queues"
```

---

## Pattern 03 — Fanout Exchange (Pub/Sub)

**Concept:** Broadcasts every message to all bound queues, ignoring the routing key entirely. Classic publish-subscribe — every subscriber gets its own copy.

**Use cases:**
- Cache invalidation across multiple service instances
- Audit logging — every service action copied to an audit queue
- Sending notifications to multiple downstream services (email, SMS, push) from one event

```mermaid
flowchart LR
    P([Producer]) -->|any key| EX{fanout.exchange}
    EX --> Q1[fanout.a.queue]
    EX --> Q2[fanout.b.queue]
    EX --> Q3[fanout.c.queue]
    Q1 --> C1([Email Service])
    Q2 --> C2([Analytics Service])
    Q3 --> C3([Audit Log])

    style EX fill:#f5a623,color:#000
```

**Try it:**
```bash
curl -X POST "http://localhost:8080/patterns/fanout/send?message=user+signed+up"
# All 3 subscribers (A, B, C) receive the message
```

---

## Pattern 04 — Work Queue / Competing Consumers

**Concept:** Multiple consumers pull from the same queue, dividing work between them. With `prefetch=1`, each worker only takes a new message after finishing the current one — fair dispatch.

**Use cases:**
- Background job processing (image resizing, email sending, report generation)
- Horizontal scaling of CPU/IO-bound tasks
- Rate-limiting work by controlling `concurrentConsumers`

```mermaid
flowchart LR
    P([Producer]) -->|Task #1..9| Q[workqueue.queue]

    Q -->|prefetch=1| W1([Worker Thread-1])
    Q -->|prefetch=1| W2([Worker Thread-2])
    Q -->|prefetch=1| W3([Worker Thread-3])

    style Q fill:#27ae60,color:#fff
```

> One Spring Boot instance spawns 3 threads. With N pods you get `3 × N` competing consumers.
> In Kubernetes, prefer `concurrentConsumers=1` and scale via pod count instead.

**Try it:**
```bash
curl -X POST "http://localhost:8080/patterns/workqueue/send?count=9"
# Watch logs: tasks distributed across Thread-1, Thread-2, Thread-3 simultaneously
```

---

## Pattern 05 — Manual Acknowledgment (At-Least-Once Delivery)

**Concept:** Default Spring AMQP auto-acks on delivery. With `AcknowledgeMode.MANUAL`, the consumer explicitly acks after successful processing. If the consumer crashes mid-processing, the message is requeued and redelivered.

**Use cases:**
- Any critical processing where message loss is unacceptable
- Financial transactions, order fulfillment
- Long-running jobs where a crash mid-way should not lose the task

```mermaid
sequenceDiagram
    participant B as RabbitMQ
    participant C as Consumer

    B->>C: deliver(message, deliveryTag=42)
    Note over C: processing...
    alt success
        C->>B: basicAck(deliveryTag=42)
        Note over B: message removed
    else failure / crash
        C->>B: basicNack(deliveryTag=42, requeue=true)
        Note over B: message requeued
        B->>C: redeliver(message)
    end
```

> Consumer must be **idempotent** — the same message may be delivered more than once.

**Try it:**
```bash
curl -X POST "http://localhost:8080/patterns/manualack/send?message=process+this"
curl -X POST "http://localhost:8080/patterns/manualack/send?message=fail+this"
# "fail" triggers nack+requeue — watch it reappear in logs
```

---

## Pattern 06 — Dead Letter Queue (DLQ)

**Concept:** Messages that cannot be processed are routed to a separate dead letter queue via a dead letter exchange (DLX), instead of being silently dropped. This happens on nack-without-requeue, TTL expiry, or queue max-length overflow.

**Use cases:**
- Capturing poison messages for manual inspection
- Alerting on processing failures
- Separating bad data from the main processing flow without losing it

```mermaid
flowchart LR
    P([Producer]) --> MQ[dlq.main.queue\nx-dead-letter-exchange: dlx]

    MQ -->|normal message| C1([Consumer\nack])
    MQ -->|poison message| C1
    C1 -->|basicNack\nrequeue=false| DLX{dlx.exchange}
    DLX --> DLQ[dlq.dead.queue]
    DLQ --> D([DLQ Inspector\nalert / retry / discard])

    style DLX fill:#e74c3c,color:#fff
    style DLQ fill:#e74c3c,color:#fff
```

**Try it:**
```bash
curl -X POST "http://localhost:8080/patterns/dlq/send?message=normal+message"
curl -X POST "http://localhost:8080/patterns/dlq/send?message=poison+pill"
# "poison" → nacked → routed to dlq.dead.queue
```

---

## Pattern 07 — Retry with Backoff

**Concept:** Distributed retry using a chain of delay queues. Failed messages are dead-lettered to a wait queue with a TTL. After the TTL expires, they return to the main queue for another attempt. After N retries they go to a final DLQ.

Unlike in-process `RetryTemplate`, this survives consumer restarts — the message waits in the queue, not in memory.

**Use cases:**
- Transient failure recovery (downstream API temporarily down)
- Rate-limited external APIs (retry after backoff)
- Unreliable third-party integrations

```mermaid
flowchart LR
    P([Producer]) --> MQ[retry.main.queue]
    MQ --> C([Consumer])

    C -->|success| ACK([ack ✓])
    C -->|fail, retries < 3\nnack requeue=false| WE{retry.wait.exchange}
    WE --> WQ[retry.wait.queue\nTTL = 5s]
    WQ -->|TTL expires\ndead-letter| ME{retry.main.exchange}
    ME --> MQ

    C -->|fail, retries >= 3| FDLQ[retry.final.dlq.queue]

    style WE fill:#e67e22,color:#fff
    style ME fill:#e67e22,color:#fff
    style FDLQ fill:#e74c3c,color:#fff
```

> Retry count is read from the `x-death` header RabbitMQ injects automatically on each dead-letter cycle.

**Try it:**
```bash
curl -X POST "http://localhost:8080/patterns/retry/send?message=fail+always"
# Watch logs: 3 attempts × 5s wait, then lands in retry.final.dlq.queue
```

---

## Pattern 08 — Request-Reply (RPC over RabbitMQ)

**Concept:** Synchronous-style semantics over an async transport. The producer sends a message with a `replyTo` queue and a `correlationId`, then blocks until the consumer replies on that queue. Spring's `convertSendAndReceive()` handles all correlation automatically.

**Use cases:**
- Distributed validation (check inventory before confirming order)
- Remote calculation or lookup where you need the result before proceeding
- Service-to-service calls where you want messaging reliability but need a response

```mermaid
sequenceDiagram
    participant P as Producer
    participant Q as rpc.queue
    participant C as Consumer
    participant R as reply.queue (temp)

    P->>Q: send(message, replyTo=reply.queue, correlationId=abc123)
    Note over P: blocking wait...
    Q->>C: deliver(message)
    Note over C: process...
    C->>R: reply(result, correlationId=abc123)
    R->>P: deliver(result)
    Note over P: unblocks, returns result
```

> Use sparingly — it couples producer and consumer and reintroduces latency. Not suitable for fire-and-forget flows.

**Try it:**
```bash
curl "http://localhost:8080/patterns/rpc/call?message=hello"
# Returns: "Reply: PROCESSED: HELLO" — response from the consumer
```

---

## Pattern 09 — Delayed Messages (TTL + DLX)

**Concept:** Approximates scheduled message delivery without the delayed-message-exchange plugin. A holding queue with no consumers has a TTL — when messages expire, they are dead-lettered to the real processing exchange.

**Use cases:**
- Sending a reminder email 24h after sign-up
- Scheduling a follow-up task after a timeout
- Retry after a fixed delay without an external scheduler

```mermaid
flowchart LR
    P([Producer]) -->|send now| HQ[delay.holding.queue\nno consumers\nTTL = 5s]
    HQ -->|TTL expires\ndead-letter| DE{delay.exchange}
    DE --> TQ[delay.target.queue]
    TQ --> C([Consumer\nreceives ~5s later])

    style HQ fill:#8e44ad,color:#fff
    style DE fill:#f5a623,color:#000
```

> **Limitation:** all messages in the holding queue share the same TTL. A message with a shorter desired delay cannot bypass one ahead of it. For per-message delays, use the `rabbitmq-delayed-message-exchange` plugin.

**Try it:**
```bash
curl -X POST "http://localhost:8080/patterns/delayed/send?message=scheduled+hello"
# Consumer receives it ~5 seconds after the endpoint returns
```

---

## Pattern 10 — Priority Queue

**Concept:** Messages with higher priority are consumed before lower-priority ones when there is a backlog. Declare the queue with `x-max-priority` (1–10 typical). Priority only has effect when the queue has queued messages — if the consumer is idle, messages are consumed as they arrive.

**Use cases:**
- Mixed workloads: urgent alerts (priority 10) vs. background reports (priority 1)
- SLA-tiered processing: premium customers get higher priority
- Emergency overrides in job queues

```mermaid
flowchart LR
    P([Producer]) -->|priority=1| Q[priority.queue\nx-max-priority=10]
    P -->|priority=5| Q
    P -->|priority=10| Q

    Q -->|priority 10 first| C([Consumer])
    Q -->|then priority 5| C
    Q -->|then priority 1| C

    style Q fill:#27ae60,color:#fff
```

> **Demo tip:** stop the consumer, send the batch, then restart. With a live consumer and no backlog, priority has no visible effect.

**Try it:**
```bash
# Stop consumer first, then:
curl -X POST "http://localhost:8080/patterns/priority/batch"
# Restart consumer — messages arrive in order: 10, 10, 10, 5, 5, 5, 1, 1, 1
```

---

## Pattern 11 — Publisher Confirms + Returns

**Concept:** Closes the reliability loop on the **sending** side.
- **Confirms:** the broker acks back once the message is durably persisted. Guarantees the broker received it (beyond TCP acknowledgment).
- **Returns:** the producer is notified when a message is unroutable (no queue matched the routing key).

**Use cases:**
- Systems where message loss is unacceptable (payments, order events)
- Detecting misconfigured routing keys in production
- Implementing outbox-less at-least-once from the producer side

```mermaid
sequenceDiagram
    participant P as Producer
    participant B as RabbitMQ Broker
    participant Q as Queue

    P->>B: publish(message, correlationId=xyz)

    alt message routable
        B->>Q: enqueue
        B->>P: confirm(ack, correlationId=xyz)
    else no matching queue
        B->>P: return(message, replyText="NO_ROUTE")
        B->>P: confirm(ack, correlationId=xyz)
        Note over P: both callbacks fire
    end
```

> The broker always acks even for returned messages — it accepted the message, it just had nowhere to route it.

**Try it:**
```bash
curl -X POST "http://localhost:8080/patterns/pubconfirm/send?routingKey=pubconfirm.ok&message=hello"
# Logs: ✓ Broker confirmed

curl -X POST "http://localhost:8080/patterns/pubconfirm/send?routingKey=nonexistent&message=hello"
# Logs: ✗ Message RETURNED (unroutable) + ✓ Broker confirmed
```

---

## Pattern 12 — Transactional Outbox

**Concept:** Solves the dual-write problem — how to atomically update your database and publish to RabbitMQ. Writing to both in a single operation is impossible across two systems, so a crash between them causes either a lost message or a phantom message.

**Solution:** write the event to an `outbox_event` table in the **same DB transaction** as the business data. A separate poller reads unpublished rows and publishes them. `SKIP LOCKED` ensures multiple poller instances don't double-publish.

**Use cases:**
- Any service that needs guaranteed event publishing after a DB write
- Order confirmation → payment service notification
- User registration → email/notification service

```mermaid
sequenceDiagram
    participant API as REST Controller
    participant DB as PostgreSQL
    participant P as OutboxPoller (@Scheduled/2s)
    participant MQ as RabbitMQ

    API->>DB: BEGIN TRANSACTION
    API->>DB: INSERT INTO orders ...
    API->>DB: INSERT INTO outbox_event (payload, published=false)
    API->>DB: COMMIT
    Note over API,DB: atomic — both succeed or both fail

    loop every 2 seconds
        P->>DB: SELECT ... WHERE published=false FOR UPDATE SKIP LOCKED
        P->>MQ: publish(payload)
        P->>DB: UPDATE outbox_event SET published=true
    end

    MQ->>MQ: consumer receives event
```

> **At-least-once:** if the app crashes after publishing but before marking as published, the event is re-published on the next poll. Consumer must handle duplicates idempotently.

**Setup:** create the table before running (requires PostgreSQL):
```sql
CREATE TABLE IF NOT EXISTS outbox_event (
    id         BIGSERIAL PRIMARY KEY,
    payload    TEXT      NOT NULL,
    published  BOOLEAN   NOT NULL DEFAULT FALSE,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);
```

**Try it:**
```bash
curl -X POST "http://localhost:8080/patterns/outbox/create?payload=order+confirmed"
# Poller picks it up within 2s and publishes to outbox.queue
# Consumer logs: [OUTBOX] Received event: order confirmed
```

---

## Pattern Comparison

| Pattern | Delivery | Coupling | Use when |
|---|---|---|---|
| Direct Exchange | one queue | loose | exact routing by key |
| Topic Exchange | one or more queues | loose | wildcard event routing |
| Fanout | all queues | loose | broadcast to all subscribers |
| Work Queue | one consumer | loose | distribute load across workers |
| Manual Ack | one consumer | loose | critical processing, no message loss |
| DLQ | failure path | loose | handling poison messages safely |
| Retry with Backoff | retry loop | loose | transient failures, external APIs |
| RPC | one consumer | **tight** | need a response before continuing |
| Delayed Messages | one queue (delayed) | loose | scheduled / deferred processing |
| Priority Queue | one consumer (ordered) | loose | mixed SLA workloads |
| Publisher Confirms | producer-broker | n/a | producer-side reliability guarantee |
| Transactional Outbox | DB + queue | loose | atomic DB write + event publish |
