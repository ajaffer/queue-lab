package com.queuelab.bus.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.TestImages;
import com.queuelab.bus.MessageEnvelope;
import com.queuelab.bus.PublishOptions;
import com.queuelab.bus.SubscriberId;
import com.queuelab.bus.SubscriptionOptions;
import com.queuelab.codec.JsonCodec;
import com.queuelab.delivery.DeliveredIdStore;
import com.queuelab.delivery.DeliveryOutcome;
import com.queuelab.delivery.DeliveryWorker;
import com.queuelab.delivery.Downstream;
import com.queuelab.delivery.InMemoryDeliveredIdStore;
import com.queuelab.domain.Delivery;
import com.queuelab.domain.IdempotencyKey;
import com.queuelab.ledger.LedgerSnapshot;
import com.queuelab.ledger.ResultLedger;
import java.time.Duration;
import java.time.Instant;
import java.util.function.BooleanSupplier;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Idempotency under Kafka retry: a delivery whose downstream fails transiently on the first attempt is
 * <em>re-attempted</em> (via the adapter's retry mechanism, with an incremented attempt number) and
 * ultimately delivered <b>exactly once</b>. The retried failure must not be mistaken for a duplicate —
 * mark-on-success means the failed attempt marked nothing, so the redelivery re-runs rather than being
 * suppressed.
 *
 * <p>Red until {@code KafkaMessageBus} implements retry (re-produce with an attempt-count header): with
 * no redelivery, the first RETRY strands the delivery and it never succeeds.
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaRetryIdempotencyIT {

  private static final String TOPIC = "retry-deliveries";

  @Container
  private static final KafkaContainer KAFKA =
      new KafkaContainer(TestImages.KAFKA).withStartupTimeout(Duration.ofSeconds(180));

  @Test
  void transientFailure_isRetriedThenDeliveredExactlyOnce() {
    try (KafkaMessageBus bus = new KafkaMessageBus(KAFKA.getBootstrapServers())) {
      ResultLedger ledger = new ResultLedger();
      DeliveredIdStore deliveredIds = new InMemoryDeliveredIdStore();
      AtomicInteger downstreamCalls = new AtomicInteger();
      Downstream failsFirstAttempt = (delivery, attemptNumber) -> {
        downstreamCalls.incrementAndGet();
        return attemptNumber < 2 ? DeliveryOutcome.RETRYABLE_FAILURE : DeliveryOutcome.DELIVERED;
      };
      DeliveryWorker worker = new DeliveryWorker(deliveredIds, ledger, failsFirstAttempt);
      bus.subscribe(TOPIC, SubscriberId.of("workers"), worker, SubscriptionOptions.withMaxAttempts(3));

      Delivery delivery = new Delivery("d1", "evt-1", "sub-1",
          IdempotencyKey.of("evt-1", "sub-1").value(), Instant.now());
      ledger.recordExpected(delivery.deliveryId());
      JsonCodec<Delivery> codec = new JsonCodec<>(Delivery.class);
      bus.publish(TOPIC,
          MessageEnvelope.of(delivery.deliveryId(), codec.encode(delivery), delivery.createdAt()),
          PublishOptions.defaults());

      awaitUpTo(Duration.ofSeconds(30), () -> ledger.snapshot().uniqueSuccessful() == 1);
      sleep(Duration.ofSeconds(1)); // let any erroneous extra delivery surface

      LedgerSnapshot snapshot = ledger.snapshot();
      assertThat(snapshot.uniqueSuccessful()).isEqualTo(1);
      assertThat(snapshot.duplicates()).isZero();
      assertThat(snapshot.deadLettered()).isZero();
      assertThat(downstreamCalls.get()).isGreaterThanOrEqualTo(2); // failed once, then succeeded
    }
  }

  private static void awaitUpTo(Duration timeout, BooleanSupplier condition) {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      sleep(Duration.ofMillis(100));
    }
    if (!condition.getAsBoolean()) {
      throw new AssertionError("condition not met within " + timeout);
    }
  }

  private static void sleep(Duration duration) {
    try {
      Thread.sleep(duration.toMillis());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
