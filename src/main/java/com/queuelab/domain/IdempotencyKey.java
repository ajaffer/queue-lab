package com.queuelab.domain;

import java.util.Objects;

/**
 * Deterministic idempotency key for a per-subscriber delivery, derived from the
 * {@code (eventId, subscriberId)} pair.
 *
 * <p>The key is a pure function of the pair: a redelivered attempt of the same logical delivery
 * yields the same key, while two distinct deliveries never share one. This lets delivery workers
 * suppress duplicate external effects without hiding genuine loss (loss is still measured from
 * expected-versus-observed delivery ids).
 *
 * @param value the composite key, {@code eventId + separator + subscriberId}
 */
// DESIGN INTENT: the key is a readable composite of (eventId, subscriberId), not a digest. A
// composite is deterministic, debuggable in the delivered-id store, and injective for ids that do
// not contain the separator, so it cannot false-positive a dedup and mis-record a real delivery as
// loss. Introduce a fixed-length hash (e.g. SHA-256 via HexFormat.of().formatHex(...)) only if a
// backend key format constrains length or the source ids must not be stored in the clear.
public record IdempotencyKey(String value) {

  private static final String FIELD_SEPARATOR = "\u001F";

  /** Derives the deterministic key for a delivery of {@code eventId} to {@code subscriberId}. */
  public static IdempotencyKey of(String eventId, String subscriberId) {
    Objects.requireNonNull(eventId, "eventId");
    Objects.requireNonNull(subscriberId, "subscriberId");
    return new IdempotencyKey(eventId + FIELD_SEPARATOR + subscriberId);
  }
}