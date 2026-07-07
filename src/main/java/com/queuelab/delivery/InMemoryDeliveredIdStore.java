package com.queuelab.delivery;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory {@link DeliveredIdStore}: dedups redeliveries within a single process lifetime.
 *
 * <p>It forgets everything on restart, so it does <em>not</em> suppress a redelivery that arrives after
 * a worker crash — use a durable implementation where crash-safe idempotency is required.
 */
public final class InMemoryDeliveredIdStore implements DeliveredIdStore {

  private final Set<String> seenKeys = ConcurrentHashMap.newKeySet();

  @Override
  public boolean wasDelivered(String idempotencyKey) {
    return seenKeys.contains(idempotencyKey);
  }

  @Override
  public void recordDelivered(String idempotencyKey) {
    seenKeys.add(idempotencyKey);
  }
}
