package com.queuelab.load;

import com.queuelab.bus.MessageBus;
import com.queuelab.bus.MessageEnvelope;
import com.queuelab.bus.PublishOptions;
import com.queuelab.bus.SubscriberId;
import com.queuelab.bus.SubscriptionOptions;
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
import java.time.Duration;

/**
 * Drives a {@link Scenario} through the fan-out pipeline on a given {@link MessageBus} and measures the
 * outcome from the result ledger. Two measurement modes:
 *
 * <ul>
 *   <li>{@link #run} — run until the ledger <em>settles</em> (fully drained, or no progress for a quiet
 *       period). Good for a definitive "how much is permanently lost" figure.
 *   <li>{@link #runFor} — run for a fixed wall-clock window and measure at that instant. This is what
 *       makes an <em>identical-load</em> comparison fair: at the same moment, a best-effort backend's
 *       shortfall shows as permanent loss while a durable backend's shows as recoverable backlog.
 * </ul>
 */
public final class ScenarioRunner {

  private static final SubscriberId WORKERS = SubscriberId.of("delivery-workers");
  private static final SubscriberId FAN_OUT = SubscriberId.of("fan-out");
  private static final JsonCodec<Event> EVENT_CODEC = new JsonCodec<>(Event.class);

  private final Clock clock;
  private final Duration settleTimeout;
  private final Duration quietPeriod;

  public ScenarioRunner() {
    this(Clock.systemUTC(), Duration.ofSeconds(90), Duration.ofSeconds(3));
  }

  public ScenarioRunner(Clock clock, Duration settleTimeout, Duration quietPeriod) {
    this.clock = clock;
    this.settleTimeout = settleTimeout;
    this.quietPeriod = quietPeriod;
  }

  /** Runs the scenario until the ledger settles, then returns the measured result. */
  public ScenarioResult run(MessageBus bus, Scenario scenario) {
    ResultLedger ledger = startRun(bus, scenario);
    long peakBacklog = awaitSettled(bus, ledger, scenario.fanOut());
    return toResult(bus, scenario, ledger, peakBacklog);
  }

  /** Runs the scenario for a fixed window and measures the result at that instant. */
  public ScenarioResult runFor(MessageBus bus, Scenario scenario, Duration window) {
    ResultLedger ledger = startRun(bus, scenario);
    long standingBacklog = sampleUntil(bus, window);
    return toResult(bus, scenario, ledger, standingBacklog);
  }

  private ResultLedger startRun(MessageBus bus, Scenario scenario) {
    ResultLedger ledger = new ResultLedger();
    DeliveryWorker worker =
        new DeliveryWorker(new InMemoryDeliveredIdStore(), ledger, slowConsumer(scenario.workerDelay()));
    FanOutService fanOut =
        new FanOutService(bus, new InMemorySubscriberRegistry(), ledger, clock);
    bus.subscribe(Topics.DELIVERIES, WORKERS, worker, SubscriptionOptions.defaults());
    bus.subscribe(Topics.EVENTS, FAN_OUT, fanOut, SubscriptionOptions.defaults());
    publishEvent(bus, scenario.fanOut());
    return ledger;
  }

  private ScenarioResult toResult(MessageBus bus, Scenario scenario, ResultLedger ledger, long backlog) {
    LedgerSnapshot snapshot = ledger.snapshot();
    return new ScenarioResult(bus.backendName(), scenario.name(), snapshot.expected(),
        snapshot.uniqueSuccessful(), snapshot.deadLettered(), snapshot.lost(), backlog,
        snapshot.p50LatencyMillis(), snapshot.p99LatencyMillis());
  }

  private long awaitSettled(MessageBus bus, ResultLedger ledger, int fanOut) {
    long peakBacklog = 0;
    long lastHandled = -1;
    long lastProgressNanos = System.nanoTime();
    long deadline = System.nanoTime() + settleTimeout.toNanos();
    while (System.nanoTime() < deadline) {
      peakBacklog = Math.max(peakBacklog, bus.stats(Topics.DELIVERIES, WORKERS).normalizedBacklog());
      LedgerSnapshot snapshot = ledger.snapshot();
      long handled = snapshot.uniqueSuccessful() + snapshot.deadLettered();
      if (handled >= fanOut) {
        return peakBacklog;
      }
      if (handled != lastHandled) {
        lastHandled = handled;
        lastProgressNanos = System.nanoTime();
      } else if (snapshot.expected() == fanOut
          && System.nanoTime() - lastProgressNanos > quietPeriod.toNanos()) {
        return peakBacklog;
      }
      sleep(Duration.ofMillis(100));
    }
    return peakBacklog;
  }

  private long sampleUntil(MessageBus bus, Duration window) {
    long standingBacklog = 0;
    long deadline = System.nanoTime() + window.toNanos();
    while (System.nanoTime() < deadline) {
      standingBacklog = bus.stats(Topics.DELIVERIES, WORKERS).normalizedBacklog();
      sleep(Duration.ofMillis(200));
    }
    return standingBacklog;
  }

  private void publishEvent(MessageBus bus, int fanOut) {
    Event event = new Event("evt-" + fanOut, "celebrity", "post", "{}", fanOut, clock.instant());
    bus.publish(Topics.EVENTS,
        MessageEnvelope.of(event.eventId(), EVENT_CODEC.encode(event), event.createdAt()),
        PublishOptions.defaults());
  }

  private static Downstream slowConsumer(Duration workerDelay) {
    return (delivery, attemptNumber) -> {
      sleep(workerDelay);
      return DeliveryOutcome.DELIVERED;
    };
  }

  private static void sleep(Duration duration) {
    if (duration.isZero() || duration.isNegative()) {
      return;
    }
    try {
      Thread.sleep(duration.toMillis());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
