package com.queuelab.bus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.Test;

/**
 * The portable contract every {@link MessageBus} implementation must satisfy, driven by
 * {@link #newBus()}. A subclass supplies a fresh backend and inherits these tests.
 *
 * <p>Written to hold for both synchronous and asynchronous backends by <em>awaiting</em> outcomes
 * rather than asserting immediately. Behaviors that depend on a durable backlog (redelivery,
 * dead-lettering) or native deduplication are gated on the bus's {@link BusCapabilities} and skipped
 * where the backend does not claim them — this is where semantic differences between backends stay
 * visible instead of being pretended away.
 *
 * <p>Contract expectation for implementers: {@code subscribe(...)} must not return until the
 * subscription is active, so a message published immediately afterward is delivered.
 */
public abstract class AbstractMessageBusContractTest {

  protected static final String TOPIC = "contract-topic";
  private static final SubscriberId SUB = SubscriberId.of("contract-sub");

  /** Returns a fresh bus under test. */
  protected abstract MessageBus newBus();


  @Test
  void publishedMessage_isDeliveredToSubscriber() throws Exception {
    try (MessageBus bus = newBus()) {
      CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();
      bus.subscribe(TOPIC, SUB, attempt -> {
        received.add(attempt.envelope().messageId());
        return HandlerResult.ACK;
      }, SubscriptionOptions.defaults());

      bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

      await(() -> received.contains("m1"));
    }
  }

  @Test
  void ackedMessage_isReflectedInStats() throws Exception {
    try (MessageBus bus = newBus()) {
      bus.subscribe(TOPIC, SUB, attempt -> HandlerResult.ACK, SubscriptionOptions.defaults());

      bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

      await(() -> bus.stats(TOPIC, SUB).acknowledged() >= 1);
    }
  }

  @Test
  void multipleSubscribers_eachReceiveTheMessage() throws Exception {
    try (MessageBus bus = newBus()) {
      CopyOnWriteArrayList<String> a = new CopyOnWriteArrayList<>();
      CopyOnWriteArrayList<String> b = new CopyOnWriteArrayList<>();
      bus.subscribe(TOPIC, SubscriberId.of("a"), attempt -> {
        a.add(attempt.envelope().messageId());
        return HandlerResult.ACK;
      }, SubscriptionOptions.defaults());
      bus.subscribe(TOPIC, SubscriberId.of("b"), attempt -> {
        b.add(attempt.envelope().messageId());
        return HandlerResult.ACK;
      }, SubscriptionOptions.defaults());

      bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

      await(() -> a.contains("m1") && b.contains("m1"));
    }
  }

  @Test
  void backendNameAndCapabilities_areExposed() throws Exception {
    try (MessageBus bus = newBus()) {
      assertThat(bus.backendName()).isNotBlank();
      assertThat(bus.capabilities()).isNotNull();
    }
  }

  @Test
  void retryThenAck_redelivers() throws Exception {
    try (MessageBus bus = newBus()) {

      assumeTrue(bus.capabilities().supportsDeadLetterQueue(), "backend cannot redeliver");
      AtomicInteger attempts = new AtomicInteger();
      bus.subscribe(TOPIC, SUB,
              attempt -> attempts.incrementAndGet() < 2 ? HandlerResult.RETRY : HandlerResult.ACK,
              SubscriptionOptions.withMaxAttempts(5));

      bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

      await(() -> bus.stats(TOPIC, SUB).acknowledged() >= 1);
      assertThat(attempts.get()).isGreaterThanOrEqualTo(2);
    }
  }

  @Test
  void alwaysRetrying_exhaustsAttempts() throws Exception {
    try (MessageBus bus = newBus()) {
      assumeTrue(bus.capabilities().supportsDeadLetterQueue(), "backend cannot dead-letter");
      bus.subscribe(TOPIC, SUB, attempt -> HandlerResult.RETRY, SubscriptionOptions.withMaxAttempts(3));

      bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

      await(() -> bus.stats(TOPIC, SUB).retriesExhausted() >= 1);
    }
  }

  @Test
  void explicitDlq_deadLetters() throws Exception {
    try (MessageBus bus = newBus()) {
      assumeTrue(bus.capabilities().supportsDeadLetterQueue(), "backend has no dead-letter path");
      bus.subscribe(TOPIC, SUB, attempt -> HandlerResult.DLQ, SubscriptionOptions.defaults());

      bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

      await(() -> bus.stats(TOPIC, SUB).deadLettered() >= 1);
    }
  }

  @Test
  void duplicateMessageId_isSuppressed() throws Exception {
    try (MessageBus bus = newBus()) {
      assumeTrue(bus.capabilities().supportsNativeDeduplication(), "backend has no native dedup");
      CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();
      bus.subscribe(TOPIC, SUB, attempt -> {
        received.add(attempt.envelope().messageId());
        return HandlerResult.ACK;
      }, SubscriptionOptions.defaults());

      bus.publish(TOPIC, envelope("dup"), PublishOptions.defaults());
      bus.publish(TOPIC, envelope("dup"), PublishOptions.defaults());

      await(() -> received.contains("dup"));
      assertThat(received).containsExactly("dup");
    }
  }

  /** Builds a minimal envelope with the given message id. */
  protected static MessageEnvelope envelope(String messageId) {
    return MessageEnvelope.of(messageId, messageId.getBytes(), Instant.now());
  }

  /** Polls {@code condition} until true or a short timeout elapses; fails the test on timeout. */
  protected static void await(BooleanSupplier condition) {
    long deadlineNanos = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (System.nanoTime() < deadlineNanos) {
      if (condition.getAsBoolean()) {
        return;
      }
      sleep(20);
    }
    if (!condition.getAsBoolean()) {
      throw new AssertionError("condition was not met within the timeout");
    }
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("interrupted while awaiting", e);
    }
  }
}
