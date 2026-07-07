package com.queuelab.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.bus.DeliveryAttempt;
import com.queuelab.bus.HandlerResult;
import com.queuelab.bus.MessageEnvelope;
import com.queuelab.codec.JsonCodec;
import com.queuelab.domain.Delivery;
import com.queuelab.ledger.LedgerSnapshot;
import com.queuelab.ledger.ResultLedger;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Contract tests for {@link DeliveryWorker}: idempotent, mark-on-success delivery that records the
 * real success / dead-letter outcomes and only suppresses redeliveries of things that already
 * succeeded.
 */
class DeliveryWorkerTest {

  private static final JsonCodec<Delivery> DELIVERY_CODEC = new JsonCodec<>(Delivery.class);

  @Test
  void successfulDelivery_isAckedRecordedAndMarked() {
    ResultLedger ledger = new ResultLedger();
    DeliveredIdStore deliveredIds = new InMemoryDeliveredIdStore();
    DeliveryWorker worker = new DeliveryWorker(deliveredIds, ledger, (d, n) -> DeliveryOutcome.DELIVERED);
    ledger.recordExpected("d1");

    HandlerResult result = worker.handle(attemptFor(delivery("d1", "k1"), 1));

    assertThat(result).isEqualTo(HandlerResult.ACK);
    assertThat(deliveredIds.wasDelivered("k1")).isTrue();
    LedgerSnapshot snapshot = ledger.snapshot();
    assertThat(snapshot.uniqueSuccessful()).isEqualTo(1);
    assertThat(snapshot.lost()).isZero();
  }

  @Test
  void duplicateAfterSuccess_isSuppressedWithoutCallingDownstream() {
    ResultLedger ledger = new ResultLedger();
    DeliveredIdStore deliveredIds = new InMemoryDeliveredIdStore();
    AtomicInteger downstreamCalls = new AtomicInteger();
    DeliveryWorker worker = new DeliveryWorker(deliveredIds, ledger, (d, n) -> {
      downstreamCalls.incrementAndGet();
      return DeliveryOutcome.DELIVERED;
    });
    ledger.recordExpected("d1");

    worker.handle(attemptFor(delivery("d1", "k1"), 1));
    HandlerResult redelivery = worker.handle(attemptFor(delivery("d1", "k1"), 2));

    assertThat(redelivery).isEqualTo(HandlerResult.ACK);
    assertThat(downstreamCalls.get()).isEqualTo(1);
    LedgerSnapshot snapshot = ledger.snapshot();
    assertThat(snapshot.uniqueSuccessful()).isEqualTo(1);
    assertThat(snapshot.duplicates()).isEqualTo(1);
  }

  @Test
  void retryableFailure_returnsRetryAndIsRetriedNotSuppressed() {
    ResultLedger ledger = new ResultLedger();
    DeliveredIdStore deliveredIds = new InMemoryDeliveredIdStore();
    DeliveryWorker worker = new DeliveryWorker(deliveredIds, ledger,
        (d, n) -> n < 2 ? DeliveryOutcome.RETRYABLE_FAILURE : DeliveryOutcome.DELIVERED);
    ledger.recordExpected("d1");

    HandlerResult first = worker.handle(attemptFor(delivery("d1", "k1"), 1));
    HandlerResult second = worker.handle(attemptFor(delivery("d1", "k1"), 2));

    assertThat(first).isEqualTo(HandlerResult.RETRY);
    assertThat(second).isEqualTo(HandlerResult.ACK);
    LedgerSnapshot snapshot = ledger.snapshot();
    assertThat(snapshot.uniqueSuccessful()).isEqualTo(1);
    assertThat(snapshot.lost()).isZero();
  }

  @Test
  void permanentFailure_isDeadLetteredAndDlq() {
    ResultLedger ledger = new ResultLedger();
    DeliveredIdStore deliveredIds = new InMemoryDeliveredIdStore();
    DeliveryWorker worker = new DeliveryWorker(deliveredIds, ledger,
        (d, n) -> DeliveryOutcome.PERMANENT_FAILURE);
    ledger.recordExpected("d1");

    HandlerResult result = worker.handle(attemptFor(delivery("d1", "k1"), 1));

    assertThat(result).isEqualTo(HandlerResult.DLQ);
    LedgerSnapshot snapshot = ledger.snapshot();
    assertThat(snapshot.deadLettered()).isEqualTo(1);
    assertThat(snapshot.uniqueSuccessful()).isZero();
    assertThat(snapshot.lost()).isZero();
  }

  private static Delivery delivery(String deliveryId, String idempotencyKey) {
    return new Delivery(deliveryId, "evt-1", "sub-1", idempotencyKey,
        Instant.parse("2026-07-01T00:00:00Z"));
  }

  private static DeliveryAttempt attemptFor(Delivery delivery, int attemptNumber) {
    MessageEnvelope envelope = MessageEnvelope.of(delivery.deliveryId(),
        DELIVERY_CODEC.encode(delivery), delivery.createdAt());
    return new DeliveryAttempt(envelope, attemptNumber, Instant.now(), Duration.ofSeconds(30));
  }
}
