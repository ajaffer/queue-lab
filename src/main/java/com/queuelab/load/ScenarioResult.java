package com.queuelab.load;

/**
 * Measured outcome of running a {@link Scenario} against one backend, taken from the result ledger.
 *
 * <p>{@code lost} is the ledger's edge-measured shortfall ({@code expected - successful - deadLettered}).
 * At a fixed measurement window (before a durable backend has drained) part of that shortfall is
 * <em>recoverable backlog</em> rather than permanent loss; {@link #recoverableBacklog()} and
 * {@link #permanentLoss()} separate the two using the observed backlog.
 *
 * @param backend      the bus backend name (e.g. {@code kafka}, {@code redis-pubsub}, {@code in-memory})
 * @param scenario     the scenario name
 * @param expected     deliveries fan-out was expected to produce
 * @param successful   deliveries confirmed delivered
 * @param deadLettered deliveries routed to the dead-letter path
 * @param lost         {@code expected - successful - deadLettered}, measured from the edge
 * @param backlog      normalized backlog (consumer-group lag) observed for the run
 * @param p50LatencyMillis median publish-to-delivery latency of successful deliveries
 * @param p99LatencyMillis 99th-percentile publish-to-delivery latency
 */
public record ScenarioResult(
    String backend,
    String scenario,
    long expected,
    long successful,
    long deadLettered,
    long lost,
    long backlog,
    long p50LatencyMillis,
    long p99LatencyMillis
) {

  /** The portion of the shortfall still recoverable in a durable backlog. */
  public long recoverableBacklog() {
    return Math.min(lost, backlog);
  }

  /** The portion of the shortfall that is permanently gone (dropped, not waiting in a backlog). */
  public long permanentLoss() {
    return Math.max(0, lost - backlog);
  }

  /** Renders the result as a Markdown table row for the findings document. */
  public String toMarkdownRow() {
    return String.format("| %s | %s | %d | %d | %d | %d | %d | %d | %d |",
        backend, scenario, expected, successful, permanentLoss(), recoverableBacklog(),
        deadLettered, p50LatencyMillis, p99LatencyMillis);
  }
}
