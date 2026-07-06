package com.queuelab.fanout;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.bus.HandlerResult;
import com.queuelab.bus.MessageEnvelope;
import com.queuelab.bus.PublishOptions;
import com.queuelab.bus.SubscriberId;
import com.queuelab.bus.SubscriptionOptions;
import com.queuelab.bus.memory.InMemoryMessageBus;
import com.queuelab.codec.JsonCodec;
import com.queuelab.domain.Delivery;
import com.queuelab.domain.Event;
import com.queuelab.domain.IdempotencyKey;
import com.queuelab.ledger.LedgerSnapshot;
import com.queuelab.ledger.ResultLedger;
import com.queuelab.pipeline.Topics;
import com.queuelab.subscriber.InMemorySubscriberRegistry;
import com.queuelab.subscriber.SubscriberRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Contract tests for {@link FanOutService}: an event becomes one delivery per subscriber, each with
 * a deterministic idempotency key, recorded as expected and published to the deliveries topic.
 *
 * <p>Runs on the synchronous in-memory bus, so publishing an event to the events topic drives fan-out
 * and the captured deliveries inline — no waiting.
 */
class FanOutServiceTest {

  private static final JsonCodec<Event> EVENT_CODEC = new JsonCodec<>(Event.class);
  private static final JsonCodec<Delivery> DELIVERY_CODEC = new JsonCodec<>(Delivery.class);

  @Test
  void fansEventOutToOneDeliveryPerSubscriber() {
    InMemoryMessageBus bus = new InMemoryMessageBus();
    InMemorySubscriberRegistry registry = new InMemorySubscriberRegistry();
    registry.addSubscribers("user-1", List.of("alice", "bob", "carol"));
    ResultLedger ledger = new ResultLedger();
    List<Delivery> delivered = captureDeliveries(bus);
    subscribeFanOut(bus, registry, ledger);

    publishEvent(bus, new Event("evt-1", "user-1", "signup", "{}", 3, Instant.now()));

    assertThat(delivered).hasSize(3);
    assertThat(delivered).extracting(Delivery::subscriberId)
        .containsExactlyInAnyOrder("alice", "bob", "carol");
    assertThat(delivered).extracting(Delivery::eventId).containsOnly("evt-1");
    assertThat(delivered).extracting(Delivery::deliveryId).doesNotHaveDuplicates();
    assertThat(ledger.snapshot().expected()).isEqualTo(3);
  }

  @Test
  void fanOutRecordsExpectedButNeverSuccessOrDeadLetter() {
    InMemoryMessageBus bus = new InMemoryMessageBus();
    InMemorySubscriberRegistry registry = new InMemorySubscriberRegistry();
    registry.addSubscribers("user-1", List.of("alice", "bob", "carol"));
    ResultLedger ledger = new ResultLedger();
    captureDeliveries(bus);
    subscribeFanOut(bus, registry, ledger);

    publishEvent(bus, new Event("evt-1", "user-1", "signup", "{}", 3, Instant.now()));

    // Success and dead-lettering are the delivery worker's job, not fan-out's. With no worker
    // recording outcomes, every expected delivery is still outstanding, i.e. counted as lost.
    LedgerSnapshot snapshot = ledger.snapshot();
    assertThat(snapshot.expected()).isEqualTo(3);
    assertThat(snapshot.uniqueSuccessful()).isZero();
    assertThat(snapshot.deadLettered()).isZero();
    assertThat(snapshot.lost()).isEqualTo(3);
  }

  @Test
  void deliveriesCarryDeterministicIdempotencyKeys() {
    InMemoryMessageBus bus = new InMemoryMessageBus();
    InMemorySubscriberRegistry registry = new InMemorySubscriberRegistry();
    registry.addSubscribers("user-1", List.of("alice", "bob"));
    ResultLedger ledger = new ResultLedger();
    List<Delivery> delivered = captureDeliveries(bus);
    subscribeFanOut(bus, registry, ledger);

    publishEvent(bus, new Event("evt-1", "user-1", "signup", "{}", 2, Instant.now()));

    assertThat(delivered).allSatisfy(delivery ->
        assertThat(delivery.idempotencyKey())
            .isEqualTo(IdempotencyKey.of(delivery.eventId(), delivery.subscriberId()).value()));
  }

  @Test
  void synthesizesSubscribersWhenFanOutExceedsRegistered() {
    InMemoryMessageBus bus = new InMemoryMessageBus();
    SubscriberRegistry registry = new InMemorySubscriberRegistry();
    ResultLedger ledger = new ResultLedger();
    List<Delivery> delivered = captureDeliveries(bus);
    subscribeFanOut(bus, registry, ledger);

    publishEvent(bus, new Event("evt-9", "vip", "post", "{}", 5, Instant.now()));

    assertThat(delivered).hasSize(5);
    assertThat(delivered).extracting(Delivery::subscriberId).doesNotHaveDuplicates();
    assertThat(ledger.snapshot().expected()).isEqualTo(5);
  }

  private static void subscribeFanOut(InMemoryMessageBus bus, SubscriberRegistry registry,
      ResultLedger ledger) {
    bus.subscribe(Topics.EVENTS, SubscriberId.of("fan-out"),
        new FanOutService(bus, registry, ledger, Clock.systemUTC()), SubscriptionOptions.defaults());
  }

  private static List<Delivery> captureDeliveries(InMemoryMessageBus bus) {
    List<Delivery> delivered = new ArrayList<>();
    bus.subscribe(Topics.DELIVERIES, SubscriberId.of("capture"), attempt -> {
      delivered.add(DELIVERY_CODEC.decode(attempt.envelope().payload()));
      return HandlerResult.ACK;
    }, SubscriptionOptions.defaults());
    return delivered;
  }

  private static void publishEvent(InMemoryMessageBus bus, Event event) {
    bus.publish(Topics.EVENTS,
        MessageEnvelope.of(event.eventId(), EVENT_CODEC.encode(event), event.createdAt()),
        PublishOptions.defaults());
  }
}
