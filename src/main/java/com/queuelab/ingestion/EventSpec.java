package com.queuelab.ingestion;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

/**
 * Request body for {@code POST /events}: the caller-supplied fields of an event to ingest.
 *
 * <p>Server-owned fields — the event id and creation time — are minted at ingestion, not supplied by
 * the caller. {@code payload} is optional and treated as empty when omitted.
 *
 * @param userId    owner of the event; expanded into subscribers during fan-out
 * @param eventType application-defined category of the event
 * @param payload   optional opaque event body
 * @param fanOut    number of per-subscriber deliveries to produce; bounded to protect the harness
 */
public record EventSpec(
    @NotBlank String userId,
    @NotBlank String eventType,
    String payload,
    @Positive @Max(100_000) int fanOut
) {}
