package com.queuelab.domain;

import java.time.Instant;

/**
 * An event accepted at the ingestion edge and published to the {@code events} topic.
 *
 * <p>Every event carries a stable {@code eventId} so end-to-end loss and duplicates can be measured
 * from expected-versus-observed identities in the result ledger rather than from backend counters.
 *
 * @param eventId   stable, unique identifier used to correlate downstream deliveries
 * @param userId    owner of the event; the subscriber registry expands this into recipients
 * @param eventType application-defined category of the event
 * @param payload   opaque event body
 * @param fanOut    number of per-subscriber deliveries this event should expand into
 * @param createdAt ingestion timestamp, used as the origin for publish-to-delivery latency
 */
public record Event(
    String eventId,
    String userId,
    String eventType,
    String payload,
    int fanOut,
    Instant createdAt
) {}