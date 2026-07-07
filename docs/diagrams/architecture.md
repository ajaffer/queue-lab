# queue-lab architecture diagrams

**Status shown:** Phases 0–2 are coded — the domain records, the `MessageBus` contract with its
in-memory, Redis, and Kafka adapters, `SubscriberRegistry`/`IdempotencyKey`, and the full
ingestion → fan-out → delivery pipeline with retry/DLQ and a durable idempotency store. The
remaining backends (SQS, Kinesis, RabbitMQ, Pub/Sub) are next.

---

## 1. The messaging contract as coded (Phase 1)

One `MessageBus` port models publish/ack/retry/DLQ so every backend runs the same workload. Today
the in-memory, Redis, and Kafka adapters are implemented.

```mermaid
classDiagram
  direction LR

  class MessageBus {
    <<interface>>
    +publish(topic, MessageEnvelope, PublishOptions) PublishReceipt
    +subscribe(topic, SubscriberId, MessageHandler, SubscriptionOptions) Subscription
    +stats(topic, SubscriberId) BusStats
    +capabilities() BusCapabilities
    +backendName() String
  }
  class MessageHandler {
    <<interface>>
    +handle(DeliveryAttempt) HandlerResult
  }
  class HandlerResult {
    <<enumeration>>
    ACK
    RETRY
    DLQ
  }
  class Subscription {
    <<interface>>
    +topic() String
    +subscriberId() SubscriberId
    +active() boolean
    +unsubscribe() void
  }
  class InMemoryMessageBus {
    synchronous dispatch
  }
  class RedisPubSubMessageBus {
    async push
    best-effort lossy
  }  
  class KafkaMessageBus {
    async poll loop
    durable backlog
  }

  class MessageEnvelope {
    <<record>>
    messageId, partitionKey, orderingKey
    payload, createdAt, attributes
  }
  class DeliveryAttempt {
    <<record>>
    envelope, attemptNumber
    receivedAt, ackDeadline
  }
  class BusCapabilities {
    <<record>>
    durable, replayable, ordering
    delay, dlq, dedup, transactions
  }
  class BusStats {
    <<record>>
    published, consumed, acknowledged
    retried, deadLettered, retriesExhausted
    backendReportedDropped, backlog, p99
  }
  class PublishReceipt {
    <<record>>
    messageId, topic, accepted
  }
  class PublishOptions {
    <<record>>
    delay
  }
  class SubscriptionOptions {
    <<record>>
    maxDeliveryAttempts, ackDeadline
  }
  class SubscriberId {
    <<record>>
    value
  }

  class SubscriberRegistry {
    <<interface>>
    +subscribersFor(userId, fanOut) List~String~
    +addSubscribers(userId, ids) void
  }
  class InMemorySubscriberRegistry

  class Event {
    <<record>>
    eventId, userId, eventType
    payload, fanOut, createdAt
  }
  class Delivery {
    <<record>>
    deliveryId, eventId, subscriberId
    idempotencyKey, createdAt
  }
  class IdempotencyKey {
    <<record>>
    value
    +of(eventId, subscriberId) IdempotencyKey$
  }

  MessageBus <|.. InMemoryMessageBus
  MessageBus <|.. RedisPubSubMessageBus
  MessageBus <|.. KafkaMessageBus
  SubscriberRegistry <|.. InMemorySubscriberRegistry

  MessageBus ..> Subscription : subscribe() returns

  MessageBus ..> PublishReceipt
  MessageBus ..> BusStats
  MessageBus ..> BusCapabilities
  MessageBus ..> MessageEnvelope
  MessageBus ..> PublishOptions
  MessageBus ..> SubscriptionOptions
  MessageBus ..> MessageHandler
  MessageHandler ..> DeliveryAttempt
  MessageHandler ..> HandlerResult
  DeliveryAttempt --> MessageEnvelope
  Subscription --> SubscriberId
  Delivery ..> IdempotencyKey : key = of(eventId, subscriberId)
```

---

## 2. Target fan-out pipeline (architecture §1)

The same application path runs for every backend; only the `MessageBus` implementation changes. Two
intentional bus crossings (the `events` and `deliveries` topics) decouple ingestion → fan-out →
delivery so celebrity fan-out (one event → thousands of deliveries) never blocks ingestion.

```mermaid
flowchart TB
  LG[Load Generator]:::planned
  HTTP["HTTP POST /events"]:::done
  ING[Ingestion API]:::done
  BUS1{{"MessageBus — events topic"}}:::done
  FAN[Fan-out Service]:::done
  REG[SubscriberRegistry]:::done
  BUS2{{"MessageBus — deliveries topic"}}:::done
  WORK[Delivery Workers]:::done
  LED[(Result Ledger)]:::done
  MET[["Metrics: Micrometer → Prometheus → Grafana"]]:::planned

  LG --> HTTP --> ING -->|publish Event| BUS1 -->|consume| FAN
  FAN -->|subscribersFor userId, fanOut| REG
  FAN -->|publish Delivery × fanOut| BUS2 -->|consume| WORK
  WORK --> LED
  WORK --> MET

  classDef done fill:#c8e6c9,stroke:#2e7d32,color:#000
  classDef planned fill:#eeeeee,stroke:#9e9e9e,color:#555,stroke-dasharray: 4 3
```

**Legend** — <span>🟩 coded</span> (Phases 0–2): the `MessageBus` contract with its in-memory, Redis,
and Kafka adapters, the `SubscriberRegistry`, and the ingestion → fan-out → delivery pipeline (with
retry/DLQ and a durable idempotency store). <span>⬜ planned</span>: a standalone load generator,
Grafana dashboards, and the remaining SQS/Kinesis/RabbitMQ/Pub-Sub adapters behind the same
`MessageBus` swap point.
