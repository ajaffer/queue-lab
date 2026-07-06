package com.queuelab.ledger;

/**
 * Point-in-time view of measured delivery outcomes, computed from the edge.
 *
 * @param expected         distinct deliveries fan-out expected to be delivered
 * @param uniqueSuccessful distinct deliveries confirmed delivered (each counted once)
 * @param deadLettered     distinct deliveries routed to the dead-letter path
 * @param duplicates       duplicate delivery attempts suppressed by idempotency
 * @param lost             {@code expected - uniqueSuccessful - deadLettered}
 */
public record LedgerSnapshot(
    long expected,
    long uniqueSuccessful,
    long deadLettered,
    long duplicates,
    long lost
) {}
