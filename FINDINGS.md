# Findings

Measured behavior of the same notification fan-out workload run through different queue backends
behind one `MessageBus` contract. Loss is measured **from the edge** — expected delivery ids minus
observed successful and dead-lettered ids in the result ledger — not from any backend's own counters.

Reproduce with `./mvnw verify` (unit tests run Docker-free via `./mvnw test`; the measured runs below
are the Testcontainers integration tests under `verify`).

## Apples-to-apples: identical load, fixed window

The fairest comparison runs the **identical** slow-consumer load on both backends and measures at the
**same fixed wall-clock instant** (rather than waiting for each to settle — which a durable backend
never does quickly, because it never drops). Same load (fan-out 4000, 100ms worker), same 30s window:

| Backend | Delivered | Permanent loss | Recoverable backlog | p50 latency | p99 latency |
|---|---:|---:|---:|---:|---:|
| Redis Pub/Sub | 290 | **3710** | 0 | 14.9 s | 29.6 s |
| Kafka | 278 | **0** | **3722** | 14.9 s | 29.6 s |

Both delivered ~280 in the window (same slow worker), so the *delivered* messages saw the same
queueing latency. The difference is entirely in the **shortfall of ~3710**: on Redis it is
**permanent loss** — the broker dropped it, there is nothing to recover; on Kafka it is **recoverable
backlog** — every one is still in the durable log and will be delivered once the consumer catches up
(at even higher latency). Same number, opposite meaning.

(`permanent loss = shortfall − backlog`, `recoverable backlog = min(shortfall, backlog)`, computed
from the edge-measured shortfall and the observed consumer-group lag.)

## Settle-to-completion results

These run each scenario until it settles (drained, or dropped and quiescent), so the numbers are
per-backend rather than identical-load.

| Backend | Scenario | Fan-out | Delivered | Dead-lettered | Lost | Peak backlog |
|---|---|---:|---:|---:|---:|---:|
| in-memory | baseline | 500 | 500 | 0 | 0 | 0 |
| Redis Pub/Sub | baseline | 500 | 500 | 0 | 0 | 0 |
| Redis Pub/Sub | slow consumer | 4000 | 290 | 0 | **3710** | 0 |
| Kafka | baseline | 500 | 500 | 0 | 0 | 463 |
| Kafka | slow consumer | 500 | 500 | 0 | **0** | 498 |

- **Baseline** = a fast consumer that keeps up. Every backend delivers everything: the pipeline works.
- **Slow consumer** = a worker deliberately slower than the fan-out burst. This is where the backends
  diverge.

## Headline: durable log vs best-effort push

Under a consumer that can't keep up, the two backends do **opposite** things:

- **Redis Pub/Sub loses messages.** It is fire-and-forget with no durable backlog. Once the slow
  subscriber's server-side output buffer overflows, Redis **disconnects the subscriber**, and every
  message published after that is gone. Here ~93% (3710/4000) never arrived — measured as real loss,
  because those delivery ids were expected but never observed.
- **Kafka loses nothing; it accumulates backlog.** The durable log retains every delivery, so a slow
  consumer builds **consumer-group lag** (peak ~498 — nearly the whole burst waiting) and drains it
  once it catches up. Zero loss.

That is the core trade-off the harness exists to make concrete: **Redis trades durability for
simplicity and pays in loss under stress; Kafka trades simplicity for a durable log and pays in
latency/backlog instead of loss.**

## What retry does — and does not — fix

Retry is the **correctness** story, orthogonal to the loss-vs-backlog story above. Measured on the
in-memory bus (which redelivers on `RETRY`), a downstream that fails each delivery once then succeeds:

| Config | Fan-out | Delivered | Lost |
|---|---:|---:|---:|
| With retries (max 3 attempts) | 50 | 50 | 0 |
| Without retries (max 1 attempt) | 50 | 0 | 50 |

Retry recovers **transient handler/downstream failures** — a delivered message whose processing failed
is redelivered until it succeeds. It does **not** help Redis's slow-consumer loss: those messages were
dropped by the broker and never reached a handler, so there is nothing to retry (and no backlog to
redeliver from). Retry only helps on backends that can redeliver, and only for failures that occur
*after* delivery.

### Retry, DLQ, and idempotency on Kafka

Kafka implements the full path with the **retry-topic pattern**: a `RETRY` re-produces the record to
the same topic with an incremented attempt count in a Kafka header; when the attempt budget is
exhausted the record goes to a `<topic>.DLQ`; an explicit `DLQ` result goes straight there. The
re-produce is durable *before* the offset commit, so a crash re-delivers rather than losing the retry.
Measured against real Kafka:

| Case | Outcome |
|---|---|
| Transient failure, then success | re-attempted via the header, delivered **exactly once**, duplicates = 0 |
| Always retryable, max 3 attempts | attempt climbs 1 → 2 → 3, then dead-lettered (retries exhausted) |
| Explicit DLQ | dead-lettered immediately |

The idempotency rule that makes this correct: **a *failed* attempt marks nothing (mark-on-success), so
its redelivery re-runs; a *succeeded* delivery is marked, so any later redelivery is suppressed.** That
single rule is the whole distinction between "retry me" and "you already did this."

Two things it makes concrete about "exactly-once":

- **The idempotency store must be as durable as the guarantee.** An in-memory delivered-id store forgets
  on a worker crash, so a post-crash redelivery re-runs the side effect; a Redis-backed store survives
  (shown by the store's durability tests). This is why a real backend gets the durable store.
- **Exactly-once *effect* only exists when the effect is a keyed write you control.** The
  `INSERT ... ON CONFLICT DO NOTHING` model folds the effect and the dedup into one atomic write — a
  16-thread race applies it exactly once. For an **external** effect (email, webhook, push) there is no
  such atomic write: you get **at-least-once + idempotency**, with a residual crash window between the
  effect and the mark that only an idempotent downstream can close. "Exactly-once delivery" of an
  external side effect is not achievable — the engineering is at-least-once plus idempotent effects.

## Measurement notes and honest caveats

- **Loss is edge-measured**, via set difference `expected − successful − deadLettered`. A success or
  dead-letter recorded for an id that was never expected cannot mask a genuinely lost delivery.
- **The settle-to-completion table uses different fan-out per backend (4000 for Redis, 500 for Kafka).**
  Redis only drops once its buffer decisively overflows (needs a large burst); a durable backend never
  settles quickly because it never drops — draining 4000 at 100ms would take ~400 s. The
  identical-load, fixed-window table above is the fair comparison precisely because it sidesteps this:
  measuring at a fixed instant lets both run the same load without waiting for Kafka to fully drain.
- **Redis's loss is nondeterministic.** The exact number varies run to run (it has been anywhere from
  ~1150 to ~3900 in different runs) because whether the buffer exceeds its limit at a given instant
  depends on scheduling. Unpredictable loss under overload *is* the property of best-effort pub/sub.
- **Kafka's peak backlog is inflated by commit-per-message.** Even the baseline shows ~463: the adapter
  `commitSync`es after each ACK (a per-message round trip), so the log holds a few hundred uncommitted
  records at peak regardless of the worker delay. The backlog is real (the durable log is holding
  them), but the number reflects commit latency as much as consumer slowness. Batched commits would
  lower it.
- **In-memory has no slow-consumer row** because it dispatches synchronously — there is no backlog and
  no loss to measure; it serves as the "the pipeline is correct" control.

## Backend guidance (from these runs, plus declared semantics)

- **Choose Kafka (or any durable log)** when losing a message is unacceptable and you can tolerate
  latency/backlog under load — the log absorbs slow consumers and bursts, and lag is an actionable
  autoscaling signal.
- **Choose Redis Pub/Sub** only when best-effort is genuinely acceptable (live dashboards, presence,
  cache invalidation) — it is simple and low-latency, but a slow or disconnected consumer silently
  loses messages and there is no replay.
- **Idempotency is not optional** on either. The delivery model is at-least-once with idempotent
  delivery; a deterministic idempotency key lets workers suppress duplicate side effects without hiding
  loss. No backend here provides end-to-end exactly-once — Kafka's guarantees are internal to Kafka;
  external side effects still need application idempotency.
