package com.queuelab.fanout;

import com.queuelab.bus.*;
import com.queuelab.codec.JsonCodec;
import com.queuelab.domain.Delivery;
import com.queuelab.domain.Event;
import com.queuelab.domain.IdempotencyKey;
import com.queuelab.ledger.ResultLedger;
import com.queuelab.pipeline.Topics;
import com.queuelab.subscriber.SubscriberRegistry;
import java.time.Clock;

/**
 * Consumes events and fans each one out into per-subscriber deliveries.
 *
 * <p>For each event it asks the {@link SubscriberRegistry} for that event's subscribers, creates one
 * {@link com.queuelab.domain.Delivery} per subscriber with a stable delivery id and a deterministic
 * idempotency key, records each as expected in the {@link ResultLedger}, and publishes it to the
 * deliveries topic. It acknowledges the event only once the deliveries have been handed to the bus.
 */
public final class FanOutService implements MessageHandler {

  private static final JsonCodec<Event> EVENT_CODEC = new JsonCodec<>(Event.class);
  private static final JsonCodec<Delivery> DELIVERY_CODEC = new JsonCodec<>(Delivery.class);


  private final MessageBus bus;
  private final SubscriberRegistry registry;
  private final ResultLedger ledger;
  private final Clock clock;

  public FanOutService(MessageBus bus, SubscriberRegistry registry, ResultLedger ledger, Clock clock) {
    this.bus = bus;
    this.registry = registry;
    this.ledger = ledger;
    this.clock = clock;
  }

  @Override
  public HandlerResult handle(DeliveryAttempt attempt) {
    MessageEnvelope attemptEnvelope = attempt.envelope();
    Event event = EVENT_CODEC.decode(attemptEnvelope.payload());
    PublishOptions options = PublishOptions.defaults();

    for (var subscriber : registry.subscribersFor(event.userId(), event.fanOut())) {
      var now = clock.instant();
      var deliveryId =event.eventId() + "/" + subscriber;
      var idempotencyKey = IdempotencyKey.of(event.eventId(), subscriber).value();
      ledger.recordExpected(deliveryId);

      Delivery delivery = new Delivery(deliveryId, event.eventId(), subscriber, idempotencyKey, now);
      bus.publish(Topics.DELIVERIES, MessageEnvelope.of(deliveryId, DELIVERY_CODEC.encode(delivery), now), options);
    }
    return HandlerResult.ACK;
  }
}
