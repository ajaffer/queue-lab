package com.queuelab.ingestion;

/**
 * {@code 202 Accepted} response body for {@code POST /events}.
 *
 * @param eventId the server-minted id the caller can use to correlate the resulting deliveries
 */
public record EventAccepted(String eventId) {}
