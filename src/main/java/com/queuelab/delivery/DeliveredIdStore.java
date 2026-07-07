package com.queuelab.delivery;

/**
 * Tracks which idempotency keys have already been <em>successfully</em> delivered, so a redelivered
 * attempt of something that already succeeded can be suppressed without hiding genuine loss.
 *
 * <p>Workers call {@link #wasDelivered(String)} on entry and {@link #recordDelivered(String)} only
 * after the downstream call succeeds (mark-on-success): a retryable failure is re-attempted on
 * redelivery, while a redelivery of an already-succeeded delivery is suppressed.
 *
 * <p>The store must be as durable as the guarantee you want. An in-memory store dedups only within a
 * process lifetime, so a redelivery arriving after a worker crash re-runs the side effect; a durable
 * store (e.g. Redis-backed) suppresses across restarts. Even then, the gap between performing the side
 * effect and recording the key is only fully closed when the side effect is itself idempotent or is
 * written atomically with the key.
 */
public interface DeliveredIdStore extends AutoCloseable {

  /** Whether {@code idempotencyKey} has already been recorded as successfully delivered. */
  boolean wasDelivered(String idempotencyKey);

  /** Records that {@code idempotencyKey} has been successfully delivered. Safe to call more than once. */
  void recordDelivered(String idempotencyKey);

  /** Releases any resources the store holds; a no-op for stores (like in-memory) that hold none. */
  @Override
  default void close() {}
}
