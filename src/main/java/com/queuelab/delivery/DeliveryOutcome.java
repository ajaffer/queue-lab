package com.queuelab.delivery;

/**
 * Outcome of a simulated downstream delivery attempt, expressed in downstream vocabulary.
 *
 * <p>The {@link DeliveryWorker} maps each outcome onto a bus {@link com.queuelab.bus.HandlerResult}
 * (ACK / RETRY / DLQ), keeping the "did the delivery work" question separate from the bus's
 * acknowledgement protocol.
 */
public enum DeliveryOutcome {

  /** The downstream accepted the delivery; it can be acknowledged and marked delivered. */
  DELIVERED,

  /** A transient failure; the delivery should be retried (redelivered later). */
  RETRYABLE_FAILURE,

  /** A permanent failure; the delivery should be dead-lettered. */
  PERMANENT_FAILURE
}
