package com.queuelab.delivery;

import com.queuelab.domain.Delivery;

/**
 * The simulated downstream target a {@link DeliveryWorker} delivers to.
 *
 * <p>Implementations model real-world delivery work — latency and failure rate — so scenarios like
 * the slow consumer are simply a slow {@link Downstream}. Tests supply deterministic behavior.
 * {@code attemptNumber} (1-based) lets an implementation behave differently across redeliveries, e.g.
 * fail the first attempt and succeed on the retry.
 */
@FunctionalInterface
public interface Downstream {

  /** Attempts to deliver {@code delivery} and reports the outcome. */
  DeliveryOutcome deliver(Delivery delivery, int attemptNumber);
}
