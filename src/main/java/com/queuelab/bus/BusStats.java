package com.queuelab.bus;

/**
 * Measured counters for one {@code (topic, subscriber)} pair.
 *
 * <p>These are per-subscriber observations, not the harness's authoritative loss figure: end-to-end
 * loss is computed by the result ledger from expected-versus-observed delivery ids.
 * {@code backendReportedDropped} is the backend's own dropped signal (e.g. deduplicated repeats or
 * zero-subscriber publishes) and is kept separate from measured loss on purpose.
 *
 * <p>Explicit dead-lettering and retry-exhaustion are counted separately so the two outcomes are not
 * conflated: {@code deadLettered} counts only messages a handler explicitly rejected with
 * {@link HandlerResult#DLQ}, while {@code retriesExhausted} counts messages that ran out of delivery
 * attempts. Messages ending in the DLQ path = {@code deadLettered + retriesExhausted}.
 *
 * @param published             messages published to the topic while this subscription existed
 * @param consumed              messages that reached a terminal outcome for this subscriber
 * @param acknowledged          messages acknowledged via {@link HandlerResult#ACK}
 * @param retried               retry outcomes observed (each {@link HandlerResult#RETRY} counts)
 * @param deadLettered          messages explicitly dead-lettered via {@link HandlerResult#DLQ}
 * @param retriesExhausted      messages dead-lettered by running out of delivery attempts
 * @param backendReportedDropped backend's own dropped count, distinct from measured loss
 * @param normalizedBacklog     normalized outstanding backlog for this subscriber
 * @param p99LatencyMs          99th-percentile publish-to-delivery latency, in milliseconds
 */
public record BusStats(
    long published,
    long consumed,
    long acknowledged,
    long retried,
    long deadLettered,
    long retriesExhausted,
    long backendReportedDropped,
    long normalizedBacklog,
    double p99LatencyMs
) {

  /** All-zero stats, returned for an unknown {@code (topic, subscriber)} pair. */
  public static BusStats empty() {
    return new BusStats(0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0.0);
  }
}