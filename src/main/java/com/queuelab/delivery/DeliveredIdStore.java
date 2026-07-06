package com.queuelab.delivery;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks which idempotency keys have already been <em>successfully</em> delivered, so a redelivery of
 * something that already succeeded can be suppressed without hiding genuine loss.
 *
 * <p>Delivery workers call {@link #wasDelivered(String)} on entry: a {@code true} result means
 * "already delivered — record a duplicate and ack without repeating the side effect." Only after the
 * downstream call succeeds do they call {@link #recordDelivered(String)}. Marking on success (not on
 * attempt) is what lets a retryable failure be re-attempted on redelivery instead of being mistaken
 * for a duplicate.
 *
 * <p>Backed by a concurrent set. Note that {@code wasDelivered} + {@code recordDelivered} is not a
 * single atomic operation, so two concurrent redeliveries of the same key could both deliver — a
 * non-issue with one consumer per key (the at-least-once model), and the classic reason at-least-once
 * is not exactly-once.
 */
public final class DeliveredIdStore {

  private final Set<String> seenKeys = ConcurrentHashMap.newKeySet();

  /** Whether {@code idempotencyKey} has already been recorded as successfully delivered. */
  public boolean wasDelivered(String idempotencyKey) {
    return seenKeys.contains(idempotencyKey);
  }

  /** Records that {@code idempotencyKey} has been successfully delivered. Safe to call more than once. */
  public void recordDelivered(String idempotencyKey) {
    seenKeys.add(idempotencyKey);
  }
}
