# queue-lab

A queue benchmark harness: the *same* notification fan-out workload run through multiple queue
backends behind *one* explicit messaging contract, compared on latency, throughput, loss, backlog,
retry, ordering, and failure behavior from real runs.

The authoritative design lives under `planning/v2/` (`01_PROJECT.md`, `02_ARCHITECTURE.md`,
`03_PHASED_PLAN.md`). See [`docs/diagrams/architecture.md`](docs/diagrams/architecture.md) for
diagrams of the contract as coded and the target fan-out pipeline.

## Status

**Phase 1 — messaging contract.** The `MessageBus` port (envelopes, handler results, capabilities,
per-subscriber stats) with an in-memory implementation, a `SubscriberRegistry`, the deterministic
`IdempotencyKey`, and contract tests covering ACK/RETRY/DLQ, duplicate message ids, and stats — all
passing without any real backend.

Phase 0 (repository setup) provides the runnable Spring Boot skeleton with Actuator + Prometheus,
the `Event`/`Delivery` domain records, and a single-node Kafka (KRaft) Docker Compose service.

## Prerequisites

- Java 17
- Docker (for the Kafka backend)

## Common commands

Run the test suite (includes the context-load smoke test):

```bash
./mvnw test
```

Run the application (exposes Actuator health and the Prometheus scrape endpoint):

```bash
./mvnw spring-boot:run
# http://localhost:8080/actuator/health
# http://localhost:8080/actuator/prometheus
```

Start the local Kafka broker (reachable on `localhost:9092`):

```bash
docker compose up -d
```
