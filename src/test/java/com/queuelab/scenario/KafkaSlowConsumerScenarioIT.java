package com.queuelab.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.TestImages;
import com.queuelab.bus.MessageEnvelope;
import com.queuelab.bus.PublishOptions;
import com.queuelab.bus.SubscriberId;
import com.queuelab.bus.SubscriptionOptions;
import com.queuelab.bus.kafka.KafkaMessageBus;
import com.queuelab.codec.JsonCodec;
import com.queuelab.delivery.DeliveredIdStore;
import com.queuelab.delivery.DeliveryOutcome;
import com.queuelab.delivery.DeliveryWorker;
import com.queuelab.delivery.Downstream;
import com.queuelab.domain.Event;
import com.queuelab.fanout.FanOutService;
import com.queuelab.ledger.LedgerSnapshot;
import com.queuelab.ledger.ResultLedger;
import com.queuelab.pipeline.Topics;
import com.queuelab.subscriber.InMemorySubscriberRegistry;
import com.queuelab.subscriber.SubscriberRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Slow-consumer scenario on real Kafka — the durable-log counterpart to the Redis scenario. The same
 * shape of workload (one event fanning out into a burst of deliveries, drained by a deliberately slow
 * worker) produces the opposite outcome: because Kafka retains messages in a durable log, the slow
 * consumer accumulates <em>backlog</em> (consumer-group lag) instead of losing anything, and once it
 * catches up the measured loss is zero.
 *
 * <p>Contrast with {@code RedisSlowConsumerScenarioIT}, where the same burst permanently loses the
 * bulk of the deliveries.
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaSlowConsumerScenarioIT {

  private static final int FAN_OUT = 200;
  private static final Duration WORKER_DELAY = Duration.ofMillis(25);
  private static final SubscriberId WORKERS = SubscriberId.of("delivery-workers");

  @Container
  private static final KafkaContainer KAFKA =
      new KafkaContainer(TestImages.KAFKA).withStartupTimeout(Duration.ofSeconds(180));

  @Test
  void slowConsumerOnKafka_accumulatesBacklogButLosesNothing() {
    try (KafkaMessageBus bus = new KafkaMessageBus(KAFKA.getBootstrapServers())) {
      ResultLedger ledger = new ResultLedger();
      SubscriberRegistry registry = new InMemorySubscriberRegistry();
      DeliveredIdStore deliveredIds = new DeliveredIdStore();
      Downstream slowConsumer = slowConsumer();

      DeliveryWorker worker = new DeliveryWorker(deliveredIds, ledger, slowConsumer);
      FanOutService fanOut = new FanOutService(bus, registry, ledger, Clock.systemUTC());
      bus.subscribe(Topics.DELIVERIES, WORKERS, worker, SubscriptionOptions.defaults());
      bus.subscribe(Topics.EVENTS, SubscriberId.of("fan-out"), fanOut, SubscriptionOptions.defaults());

      publishEvent(bus, new Event("evt-burst", "celebrity", "post", "{}", FAN_OUT, Instant.now()));

      awaitUpTo(Duration.ofSeconds(60), () -> ledger.snapshot().expected() == FAN_OUT);
      long peakBacklog = observePeakBacklogWhileDraining(bus, ledger);
      awaitUpTo(Duration.ofSeconds(60), () -> ledger.snapshot().uniqueSuccessful() == FAN_OUT);

      LedgerSnapshot snapshot = ledger.snapshot();
      System.out.printf(
          "[kafka slow-consumer] expected=%d successful=%d deadLettered=%d lost=%d peakBacklog=%d%n",
          snapshot.expected(), snapshot.uniqueSuccessful(), snapshot.deadLettered(), snapshot.lost(),
          peakBacklog);

      assertThat(snapshot.expected()).isEqualTo(FAN_OUT);
      assertThat(peakBacklog).isGreaterThan(0);            // backlog accumulated (consumer-group lag)
      assertThat(snapshot.uniqueSuccessful()).isEqualTo(FAN_OUT);
      assertThat(snapshot.lost()).isZero();                // durable log: nothing lost
    }
  }

  /** Samples the delivery consumer's backlog while it drains, returning the highest value seen. */
  private static long observePeakBacklogWhileDraining(KafkaMessageBus bus, ResultLedger ledger) {
    long peak = 0;
    for (int i = 0; i < 40 && ledger.snapshot().uniqueSuccessful() < FAN_OUT; i++) {
      peak = Math.max(peak, bus.stats(Topics.DELIVERIES, WORKERS).normalizedBacklog());
      quietPeriod(Duration.ofMillis(100));
    }
    return peak;
  }

  private static Downstream slowConsumer() {
    return (delivery, attemptNumber) -> {
      quietPeriod(WORKER_DELAY);
      return DeliveryOutcome.DELIVERED;
    };
  }

  private static void publishEvent(KafkaMessageBus bus, Event event) {
    JsonCodec<Event> codec = new JsonCodec<>(Event.class);
    bus.publish(Topics.EVENTS,
        MessageEnvelope.of(event.eventId(), codec.encode(event), event.createdAt()),
        PublishOptions.defaults());
  }

  private static void awaitUpTo(Duration timeout, BooleanSupplier condition) {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      quietPeriod(Duration.ofMillis(100));
    }
    if (!condition.getAsBoolean()) {
      throw new AssertionError("condition not met within " + timeout);
    }
  }

  private static void quietPeriod(Duration duration) {
    try {
      Thread.sleep(duration.toMillis());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
