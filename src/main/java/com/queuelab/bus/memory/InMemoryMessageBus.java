package com.queuelab.bus.memory;

import com.queuelab.bus.BusCapabilities;
import com.queuelab.bus.BusStats;
import com.queuelab.bus.DeliveryAttempt;
import com.queuelab.bus.HandlerResult;
import com.queuelab.bus.MessageBus;
import com.queuelab.bus.MessageEnvelope;
import com.queuelab.bus.MessageHandler;
import com.queuelab.bus.PublishOptions;
import com.queuelab.bus.PublishReceipt;
import com.queuelab.bus.SubscriberId;
import com.queuelab.bus.Subscription;
import com.queuelab.bus.SubscriptionOptions;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-process {@link MessageBus} used to validate the messaging contract before any real backend.
 *
 * <p>DESIGN INTENT: this bus dispatches published messages synchronously on the publishing thread
 * so contract tests observe deterministic ACK/RETRY/DLQ outcomes with no timing or threading.
 * Retry is modeled as immediate in-loop redelivery up to the subscription's max attempts; exhausting
 * them dead-letters the message. Because dispatch is synchronous there is never a backlog, so
 * {@code normalizedBacklog} and {@code p99LatencyMs} are reported as zero. Real backends (Kafka,
 * Redis, ...) replace this with asynchronous, durable dispatch behind the same contract.
 */
public final class InMemoryMessageBus implements MessageBus {

  private final String backendName;
  private final BusCapabilities capabilities;
  private final Clock clock;
  private final Map<String, List<Registration>> registrationsByTopic = new ConcurrentHashMap<>();
  private final Map<String, Set<String>> seenMessageIdsByTopic = new ConcurrentHashMap<>();

  public InMemoryMessageBus() {
    this("in-memory", defaultCapabilities(), Clock.systemUTC());
  }

  public InMemoryMessageBus(String backendName, BusCapabilities capabilities) {
    this(backendName, capabilities, Clock.systemUTC());
  }

  public InMemoryMessageBus(String backendName, BusCapabilities capabilities, Clock clock) {
    this.backendName = backendName;
    this.capabilities = capabilities;
    this.clock = clock;
  }

  @Override
  public PublishReceipt publish(String topic, MessageEnvelope envelope, PublishOptions options) {
    if (capabilities.supportsNativeDeduplication() && !markFirstSeen(topic, envelope.messageId())) {
      recordDuplicateSuppressed(topic);
      return new PublishReceipt(envelope.messageId(), topic, false);
    }
    for (Registration registration : registrationsFor(topic)) {
      if (!registration.active) {
        continue;
      }
      registration.stats.recordPublished();
      deliver(registration, envelope);
    }
    return new PublishReceipt(envelope.messageId(), topic, true);
  }

  @Override
  public Subscription subscribe(String topic, SubscriberId subscriberId, MessageHandler handler,
      SubscriptionOptions options) {
    Registration registration = new Registration(topic, subscriberId, handler, options);
    registrationsByTopic.computeIfAbsent(topic, t -> new CopyOnWriteArrayList<>()).add(registration);
    return registration;
  }

  @Override
  public BusStats stats(String topic, SubscriberId subscriberId) {
    return registrationsFor(topic).stream()
        .filter(registration -> registration.subscriberId.equals(subscriberId))
        .findFirst()
        .map(registration -> registration.stats.snapshot())
        .orElse(BusStats.empty());
  }

  @Override
  public BusCapabilities capabilities() {
    return capabilities;
  }

  @Override
  public String backendName() {
    return backendName;
  }

  @Override
  //No resources to release; the in-memory bus holds only heap state
  public void close() {
  }

  private void deliver(Registration registration, MessageEnvelope envelope) {
    int maxAttempts = registration.options.maxDeliveryAttempts();
    Duration ackDeadline = registration.options.ackDeadline();
    for (int attempt = 1; ; attempt++) {
      Instant receivedAt = clock.instant();
      HandlerResult result = registration.handler
          .handle(new DeliveryAttempt(envelope, attempt, receivedAt, ackDeadline));
      if (result == HandlerResult.ACK) {
        registration.stats.recordAcknowledged();
        return;
      }
      if (result == HandlerResult.DLQ) {
        registration.stats.recordDeadLettered();
        return;
      }
      registration.stats.recordRetried();
      if (attempt >= maxAttempts) {
        registration.stats.recordRetriesExhausted();
        return;
      }
    }
  }

  private void recordDuplicateSuppressed(String topic) {
    for (Registration registration : registrationsFor(topic)) {
      registration.stats.recordDuplicateSuppressed();
    }
  }

  private boolean markFirstSeen(String topic, String messageId) {
    return seenMessageIdsByTopic.computeIfAbsent(topic, t -> ConcurrentHashMap.newKeySet())
        .add(messageId);
  }

  private List<Registration> registrationsFor(String topic) {
    return registrationsByTopic.getOrDefault(topic, List.of());
  }

  private static BusCapabilities defaultCapabilities() {
    return BusCapabilities.builder()
        .supportsOrderingKey(true)
        .supportsDeadLetterQueue(true)
        .build();
  }

  private static final class Registration implements Subscription {
    private final String topic;
    private final SubscriberId subscriberId;
    private final MessageHandler handler;
    private final SubscriptionOptions options;
    private final MutableStats stats = new MutableStats();
    private volatile boolean active = true;

    private Registration(String topic, SubscriberId subscriberId, MessageHandler handler,
        SubscriptionOptions options) {
      this.topic = topic;
      this.subscriberId = subscriberId;
      this.handler = handler;
      this.options = options;
    }

    @Override
    public String topic() {
      return topic;
    }

    @Override
    public SubscriberId subscriberId() {
      return subscriberId;
    }

    @Override
    public boolean active() {
      return active;
    }

    @Override
    public void unsubscribe() {
      active = false;
    }
  }

  private static final class MutableStats {
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong consumed = new AtomicLong();
    private final AtomicLong acknowledged = new AtomicLong();
    private final AtomicLong retried = new AtomicLong();
    private final AtomicLong deadLettered = new AtomicLong();
    private final AtomicLong retriesExhausted = new AtomicLong();
    private final AtomicLong duplicateSuppressed = new AtomicLong();

    private void recordPublished() {
      published.incrementAndGet();
    }

    private void recordAcknowledged() {
      acknowledged.incrementAndGet();
      consumed.incrementAndGet();
    }

    private void recordDeadLettered() {
      deadLettered.incrementAndGet();
      consumed.incrementAndGet();
    }

    private void recordRetried() {
      retried.incrementAndGet();
    }

    private void recordRetriesExhausted() {
      retriesExhausted.incrementAndGet();
      consumed.incrementAndGet();
    }

    private void recordDuplicateSuppressed() {
      duplicateSuppressed.incrementAndGet();
    }

    private BusStats snapshot() {
      return new BusStats(published.get(), consumed.get(), acknowledged.get(), retried.get(),
          deadLettered.get(), retriesExhausted.get(), duplicateSuppressed.get(), 0L, 0.0);
    }
  }
}