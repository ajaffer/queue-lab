package com.queuelab.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.TestImages;
import com.queuelab.bus.MessageEnvelope;
import com.queuelab.bus.PublishOptions;
import com.queuelab.bus.SubscriberId;
import com.queuelab.bus.SubscriptionOptions;
import com.queuelab.bus.redis.RedisPubSubMessageBus;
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
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Slow-consumer scenario on real Redis: a single event fans out into a burst of deliveries faster than
 * a deliberately slow worker can drain them. Redis Pub/Sub has no durable backlog, so once the slow
 * subscriber's server-side output buffer overflows Redis drops the rest — and the result ledger, which
 * measures loss from expected-versus-observed delivery ids, records it as real, quantified loss.
 *
 * <p>The container is started with a tight {@code client-output-buffer-limit pubsub} so the overflow
 * happens in a small, fast burst rather than needing megabytes of traffic. This is the concrete
 * counterpart to the in-memory pipeline, which never loses a delivery (see the end-to-end tests).
 */
@Testcontainers(disabledWithoutDocker = true)
class RedisSlowConsumerScenarioIT {

  private static final int FAN_OUT = 2000;
  private static final Duration WORKER_DELAY = Duration.ofMillis(100);

  @Container
  private static final GenericContainer<?> REDIS =
      new GenericContainer<>(TestImages.REDIS)
          .withExposedPorts(6379)
          .withCommand("redis-server", "--client-output-buffer-limit", "pubsub 16kb 0 0");

  @Test
  void slowConsumerOnRedis_dropsMessages_andTheLedgerMeasuresLoss() {
    try (RedisPubSubMessageBus bus =
        new RedisPubSubMessageBus(REDIS.getHost(), REDIS.getFirstMappedPort())) {
      ResultLedger ledger = new ResultLedger();
      SubscriberRegistry registry = new InMemorySubscriberRegistry();
      DeliveredIdStore deliveredIds = new DeliveredIdStore();
      Downstream slowConsumer = slowConsumer();

      DeliveryWorker worker = new DeliveryWorker(deliveredIds, ledger, slowConsumer);
      FanOutService fanOut = new FanOutService(bus, registry, ledger, Clock.systemUTC());
      bus.subscribe(Topics.DELIVERIES, SubscriberId.of("delivery-workers"), worker,
          SubscriptionOptions.defaults());
      bus.subscribe(Topics.EVENTS, SubscriberId.of("fan-out"), fanOut, SubscriptionOptions.defaults());

      publishEvent(bus, new Event("evt-burst", "celebrity", "post", "{}", FAN_OUT, Instant.now()));

      // Wait for fan-out to publish (and record as expected) the whole burst, then let the slow worker
      // and Redis's buffer-overflow drop settle before reading the ledger.
      awaitUpTo(Duration.ofSeconds(30), () -> ledger.snapshot().expected() == FAN_OUT);
      quietPeriod(Duration.ofSeconds(3));

      LedgerSnapshot snapshot = ledger.snapshot();
      System.out.printf(
          "[redis slow-consumer] expected=%d successful=%d deadLettered=%d lost=%d%n",
          snapshot.expected(), snapshot.uniqueSuccessful(), snapshot.deadLettered(), snapshot.lost());

      assertThat(snapshot.expected()).isEqualTo(FAN_OUT);
      assertThat(snapshot.uniqueSuccessful()).isLessThan(FAN_OUT);
      assertThat(snapshot.lost()).isGreaterThan(0);
    }
  }

  private static Downstream slowConsumer() {
    return (delivery, attemptNumber) -> {
      quietPeriod(WORKER_DELAY);
      return DeliveryOutcome.DELIVERED;
    };
  }

  private static void publishEvent(RedisPubSubMessageBus bus, Event event) {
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
      quietPeriod(Duration.ofMillis(50));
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
