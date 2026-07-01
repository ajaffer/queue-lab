package com.queuelab.bus.memory;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.bus.BusCapabilities;
import com.queuelab.bus.BusStats;
import com.queuelab.bus.HandlerResult;
import com.queuelab.bus.MessageBus;
import com.queuelab.bus.MessageEnvelope;
import com.queuelab.bus.PublishOptions;
import com.queuelab.bus.PublishReceipt;
import com.queuelab.bus.SubscriberId;
import com.queuelab.bus.Subscription;
import com.queuelab.bus.SubscriptionOptions;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Contract tests for the {@link MessageBus} port, exercised through {@link InMemoryMessageBus}.
 *
 * <p>These assert observable outcomes — handler invocations and {@link BusStats} — for ACK, RETRY,
 * DLQ, duplicate message ids, and multi-subscriber fan-out, so any backend adapter can later be
 * validated against the same expectations.
 */
class InMemoryMessageBusContractTest {

  private static final String TOPIC = "deliveries";
  private static final SubscriberId SUBSCRIBER = SubscriberId.of("delivery-workers");

  @Test
  void ackedDelivery_isAcknowledgedAndConsumedOnce() {
    MessageBus bus = new InMemoryMessageBus();
    bus.subscribe(TOPIC, SUBSCRIBER, attempt -> HandlerResult.ACK, SubscriptionOptions.defaults());

    bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

    BusStats stats = bus.stats(TOPIC, SUBSCRIBER);
    assertThat(stats.published()).isEqualTo(1);
    assertThat(stats.acknowledged()).isEqualTo(1);
    assertThat(stats.consumed()).isEqualTo(1);
    assertThat(stats.retried()).isZero();
    assertThat(stats.deadLettered()).isZero();
  }

  @Test
  void alwaysRetrying_exhaustsAttemptsWithoutExplicitDeadLetter() {
    MessageBus bus = new InMemoryMessageBus();
    AtomicInteger calls = new AtomicInteger();
    bus.subscribe(TOPIC, SUBSCRIBER, attempt -> {
      calls.incrementAndGet();
      return HandlerResult.RETRY;
    }, SubscriptionOptions.withMaxAttempts(3));

    bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

    assertThat(calls.get()).isEqualTo(3);
    BusStats stats = bus.stats(TOPIC, SUBSCRIBER);
    assertThat(stats.retried()).isEqualTo(3);
    assertThat(stats.retriesExhausted()).isEqualTo(1);
    assertThat(stats.deadLettered()).isZero();
    assertThat(stats.consumed()).isEqualTo(1);
    assertThat(stats.acknowledged()).isZero();
  }

  @Test
  void retryingThenAcking_stopsRedeliveringAndAcknowledges() {
    MessageBus bus = new InMemoryMessageBus();
    AtomicInteger calls = new AtomicInteger();
    bus.subscribe(TOPIC, SUBSCRIBER,
        attempt -> calls.incrementAndGet() < 3 ? HandlerResult.RETRY : HandlerResult.ACK,
        SubscriptionOptions.withMaxAttempts(5));

    bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

    assertThat(calls.get()).isEqualTo(3);
    BusStats stats = bus.stats(TOPIC, SUBSCRIBER);
    assertThat(stats.retried()).isEqualTo(2);
    assertThat(stats.acknowledged()).isEqualTo(1);
    assertThat(stats.deadLettered()).isZero();
    assertThat(stats.consumed()).isEqualTo(1);
  }

  @Test
  void dlqResult_deadLettersImmediatelyWithoutRetry() {
    MessageBus bus = new InMemoryMessageBus();
    AtomicInteger calls = new AtomicInteger();
    bus.subscribe(TOPIC, SUBSCRIBER, attempt -> {
      calls.incrementAndGet();
      return HandlerResult.DLQ;
    }, SubscriptionOptions.defaults());

    bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

    assertThat(calls.get()).isEqualTo(1);
    BusStats stats = bus.stats(TOPIC, SUBSCRIBER);
    assertThat(stats.deadLettered()).isEqualTo(1);
    assertThat(stats.retriesExhausted()).isZero();
    assertThat(stats.retried()).isZero();
    assertThat(stats.consumed()).isEqualTo(1);
  }

  @Test
  void duplicateMessageId_withNativeDedup_deliversOnceAndReportsDrop() {
    MessageBus bus = new InMemoryMessageBus("in-memory-dedup", dedupCapabilities());
    AtomicInteger calls = new AtomicInteger();
    bus.subscribe(TOPIC, SUBSCRIBER, attempt -> {
      calls.incrementAndGet();
      return HandlerResult.ACK;
    }, SubscriptionOptions.defaults());

    bus.publish(TOPIC, envelope("dup"), PublishOptions.defaults());
    PublishReceipt second = bus.publish(TOPIC, envelope("dup"), PublishOptions.defaults());

    assertThat(calls.get()).isEqualTo(1);
    assertThat(second.accepted()).isFalse();
    BusStats stats = bus.stats(TOPIC, SUBSCRIBER);
    assertThat(stats.consumed()).isEqualTo(1);
    assertThat(stats.published()).isEqualTo(1);
    assertThat(stats.backendReportedDropped()).isEqualTo(1);
  }

  @Test
  void duplicateMessageId_withoutDedup_deliversEveryPublish() {
    MessageBus bus = new InMemoryMessageBus();
    AtomicInteger calls = new AtomicInteger();
    bus.subscribe(TOPIC, SUBSCRIBER, attempt -> {
      calls.incrementAndGet();
      return HandlerResult.ACK;
    }, SubscriptionOptions.defaults());

    bus.publish(TOPIC, envelope("dup"), PublishOptions.defaults());
    PublishReceipt second = bus.publish(TOPIC, envelope("dup"), PublishOptions.defaults());

    assertThat(calls.get()).isEqualTo(2);
    assertThat(second.accepted()).isTrue();
    BusStats stats = bus.stats(TOPIC, SUBSCRIBER);
    assertThat(stats.consumed()).isEqualTo(2);
    assertThat(stats.published()).isEqualTo(2);
    assertThat(stats.backendReportedDropped()).isZero();
  }

  @Test
  void multipleSubscribers_eachReceiveEveryMessage() {
    MessageBus bus = new InMemoryMessageBus();
    SubscriberId other = SubscriberId.of("audit-log");
    bus.subscribe(TOPIC, SUBSCRIBER, attempt -> HandlerResult.ACK, SubscriptionOptions.defaults());
    bus.subscribe(TOPIC, other, attempt -> HandlerResult.ACK, SubscriptionOptions.defaults());

    bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

    assertThat(bus.stats(TOPIC, SUBSCRIBER).consumed()).isEqualTo(1);
    assertThat(bus.stats(TOPIC, other).consumed()).isEqualTo(1);
  }

  @Test
  void unsubscribe_stopsFurtherDeliveries() {
    MessageBus bus = new InMemoryMessageBus();
    AtomicInteger calls = new AtomicInteger();
    Subscription subscription = bus.subscribe(TOPIC, SUBSCRIBER, attempt -> {
      calls.incrementAndGet();
      return HandlerResult.ACK;
    }, SubscriptionOptions.defaults());

    bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());
    subscription.unsubscribe();
    bus.publish(TOPIC, envelope("m2"), PublishOptions.defaults());

    assertThat(calls.get()).isEqualTo(1);
    assertThat(subscription.active()).isFalse();
    assertThat(bus.stats(TOPIC, SUBSCRIBER).published()).isEqualTo(1);
  }

  @Test
  void statsForUnknownSubscriber_areEmpty() {
    MessageBus bus = new InMemoryMessageBus();

    assertThat(bus.stats(TOPIC, SubscriberId.of("nobody"))).isEqualTo(BusStats.empty());
  }

  @Test
  void publishToTopicWithNoSubscribers_isAcceptedAndDeliveredNowhere() {
    MessageBus bus = new InMemoryMessageBus();

    PublishReceipt receipt = bus.publish(TOPIC, envelope("m1"), PublishOptions.defaults());

    assertThat(receipt.accepted()).isTrue();
    assertThat(bus.stats(TOPIC, SUBSCRIBER)).isEqualTo(BusStats.empty());
  }

  @Test
  void backendNameAndCapabilities_areExposed() {
    MessageBus bus = new InMemoryMessageBus("in-memory-dedup", dedupCapabilities());

    assertThat(bus.backendName()).isEqualTo("in-memory-dedup");
    assertThat(bus.capabilities().supportsNativeDeduplication()).isTrue();
    assertThat(bus.capabilities().durable()).isFalse();
  }

  private static MessageEnvelope envelope(String messageId) {
    return MessageEnvelope.of(messageId, messageId.getBytes(), Instant.now());
  }

  private static BusCapabilities dedupCapabilities() {
    return BusCapabilities.builder().supportsNativeDeduplication(true).build();
  }
}