package com.queuelab.delivery;

import com.queuelab.bus.DeliveryAttempt;
import com.queuelab.bus.HandlerResult;
import com.queuelab.bus.MessageEnvelope;
import com.queuelab.bus.MessageHandler;
import com.queuelab.codec.JsonCodec;
import com.queuelab.domain.Delivery;
import com.queuelab.domain.IdempotencyKey;
import com.queuelab.ledger.ResultLedger;
import java.time.Duration;

/**
 * Consumes deliveries, suppresses duplicates, performs the simulated downstream delivery, and records
 * the actual outcome in the {@link ResultLedger}.
 *
 * <p>On entry it checks the {@link DeliveredIdStore}: a delivery whose key was already delivered is a
 * duplicate (recorded and acked without re-invoking the downstream). Otherwise it calls the
 * {@link Downstream} and maps the {@link DeliveryOutcome} to a {@link HandlerResult}: delivered →
 * ACK (marked delivered + recorded successful), retryable failure → RETRY (nothing recorded, so the
 * redelivery re-attempts), permanent failure → DLQ (recorded dead-lettered).
 */
public final class DeliveryWorker implements MessageHandler {

  private static final JsonCodec<Delivery> DELIVERY_CODEC = new JsonCodec<>(Delivery.class);

  private final DeliveredIdStore deliveredIds;
  private final ResultLedger ledger;
  private final Downstream downstream;

  public DeliveryWorker(DeliveredIdStore deliveredIds, ResultLedger ledger, Downstream downstream) {
    this.deliveredIds = deliveredIds;
    this.ledger = ledger;
    this.downstream = downstream;
  }

  @Override
  public HandlerResult handle(DeliveryAttempt attempt) {
    MessageEnvelope envelope = attempt.envelope();
    Delivery delivery = DELIVERY_CODEC.decode(envelope.payload());

    String deliveryId = delivery.deliveryId();
    String idempotencyKey = delivery.idempotencyKey();

    if (deliveredIds.wasDelivered(idempotencyKey)) {
      ledger.recordDuplicate(deliveryId);
      return HandlerResult.ACK;
    }

    return switch (downstream.deliver(delivery, attempt.attemptNumber())) {
      case DELIVERED -> {
        ledger.recordSuccessful(deliveryId);
        ledger.recordLatency(Duration.between(delivery.createdAt(), attempt.receivedAt()).toMillis());
        deliveredIds.recordDelivered(idempotencyKey);
        yield HandlerResult.ACK;
      }
      case RETRYABLE_FAILURE -> HandlerResult.RETRY;
      case PERMANENT_FAILURE -> {
        ledger.recordDeadLettered(deliveryId);
        yield HandlerResult.DLQ;
      }
    };
  }
}
