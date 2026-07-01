package com.queuelab.bus;

import java.time.Duration;
import java.time.Instant;

/**
 * One attempt to deliver a {@link MessageEnvelope} to a subscriber's {@link MessageHandler}.
 *
 * <p>{@code attemptNumber} starts at 1 and increases on each redelivery, letting a handler apply
 * attempt-aware logic (e.g. give up and return {@link HandlerResult#DLQ} after N tries).
 *
 * @param envelope      the message being delivered
 * @param attemptNumber 1-based delivery attempt count for this subscriber
 * @param receivedAt    time the attempt was handed to the handler
 * @param ackDeadline   time the handler has to acknowledge before the message may be redelivered
 */
public record DeliveryAttempt(
    MessageEnvelope envelope,
    int attemptNumber,
    Instant receivedAt,
    Duration ackDeadline
) {}