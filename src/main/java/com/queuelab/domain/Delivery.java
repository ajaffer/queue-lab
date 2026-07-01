package com.queuelab.domain;

import java.time.Instant;

/**
 * A single per-subscriber delivery produced by fanning an {@link Event} out to its subscribers.
 *
 * <p>{@code deliveryId} is unique per expected subscriber delivery, so the result ledger can compute
 * loss as {@code expected - uniqueSuccessful - deadLettered}. {@code idempotencyKey} is deterministic
 * (normally {@code hash(eventId, subscriberId)}) so duplicate attempts are suppressed without hiding
 * genuine loss.
 *
 * @param deliveryId     unique identifier for this expected subscriber delivery
 * @param eventId        identifier of the originating {@link Event}
 * @param subscriberId   recipient this delivery targets
 * @param idempotencyKey deterministic key used to deduplicate redelivered attempts
 * @param createdAt      timestamp at which fan-out created this delivery
 */
public record Delivery(
    String deliveryId,
    String eventId,
    String subscriberId,
    String idempotencyKey,
    Instant createdAt
) {}