package com.queuelab.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.bus.MessageEnvelope;
import com.queuelab.bus.PublishOptions;
import com.queuelab.bus.SubscriberId;
import com.queuelab.bus.SubscriptionOptions;
import com.queuelab.bus.memory.InMemoryMessageBus;
import com.queuelab.codec.JsonCodec;
import com.queuelab.delivery.DeliveryOutcome;
import com.queuelab.delivery.InMemoryDeliveredIdStore;
import com.queuelab.delivery.DeliveryWorker;
import com.queuelab.delivery.Downstream;
import com.queuelab.domain.Event;
import com.queuelab.fanout.FanOutService;
import com.queuelab.ledger.LedgerSnapshot;
import com.queuelab.ledger.ResultLedger;
import com.queuelab.pipeline.Topics;
import com.queuelab.subscriber.InMemorySubscriberRegistry;
import java.time.Clock;
import java.time.Instant;
import org.junit.jupiter.api.Test;

/**
 * Shows what retry actually buys — and what it does not. Retry addresses <em>handler/downstream</em>
 * failures, not transport loss: a delivery that fails transiently is redelivered until it succeeds, so
 * on a redelivering backend the measured loss drops to zero, whereas without retries the same
 * transient failures become permanent loss.
 *
 * <p>Runs on the synchronous in-memory bus (which redelivers on RETRY), so it is deterministic and
 * Docker-free. The same recovery would hold on Kafka once its retry path lands; it can never hold on
 * Redis, which has no durable backlog to redeliver from.
 */
class RetryRecoveryScenarioTest {

  private static final int FAN_OUT = 50;
  private static final SubscriberId WORKERS = SubscriberId.of("delivery-workers");

  @Test
  void retriesRecoverTransientFailures_zeroLoss() {
    LedgerSnapshot snapshot = runWithMaxAttempts(3, failsFirstAttempt());

    assertThat(snapshot.expected()).isEqualTo(FAN_OUT);
    assertThat(snapshot.uniqueSuccessful()).isEqualTo(FAN_OUT);
    assertThat(snapshot.lost()).isZero();
  }

  @Test
  void withoutRetries_sameTransientFailuresBecomeLoss() {
    LedgerSnapshot snapshot = runWithMaxAttempts(1, failsFirstAttempt());

    assertThat(snapshot.expected()).isEqualTo(FAN_OUT);
    assertThat(snapshot.uniqueSuccessful()).isZero();
    assertThat(snapshot.lost()).isEqualTo(FAN_OUT);
  }

  /** A downstream that fails the first delivery attempt transiently, then succeeds on redelivery. */
  private static Downstream failsFirstAttempt() {
    return (delivery, attemptNumber) ->
        attemptNumber < 2 ? DeliveryOutcome.RETRYABLE_FAILURE : DeliveryOutcome.DELIVERED;
  }

  private static LedgerSnapshot runWithMaxAttempts(int maxAttempts, Downstream downstream) {
    InMemoryMessageBus bus = new InMemoryMessageBus();
    ResultLedger ledger = new ResultLedger();
    DeliveryWorker worker = new DeliveryWorker(new InMemoryDeliveredIdStore(), ledger, downstream);
    FanOutService fanOut =
        new FanOutService(bus, new InMemorySubscriberRegistry(), ledger, Clock.systemUTC());

    bus.subscribe(Topics.DELIVERIES, WORKERS, worker, SubscriptionOptions.withMaxAttempts(maxAttempts));
    bus.subscribe(Topics.EVENTS, SubscriberId.of("fan-out"), fanOut, SubscriptionOptions.defaults());

    JsonCodec<Event> codec = new JsonCodec<>(Event.class);
    Event event = new Event("evt-1", "user-1", "post", "{}", FAN_OUT, Instant.now());
    bus.publish(Topics.EVENTS,
        MessageEnvelope.of(event.eventId(), codec.encode(event), event.createdAt()),
        PublishOptions.defaults());

    return ledger.snapshot();
  }
}
