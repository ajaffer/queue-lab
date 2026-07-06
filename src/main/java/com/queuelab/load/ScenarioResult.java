package com.queuelab.load;

/**
 * Measured outcome of running a {@link Scenario} against one backend, taken from the result ledger.
 *
 * @param backend      the bus backend name (e.g. {@code kafka}, {@code redis-pubsub}, {@code in-memory})
 * @param scenario     the scenario name
 * @param expected     deliveries fan-out was expected to produce
 * @param successful   deliveries confirmed delivered
 * @param deadLettered deliveries routed to the dead-letter path
 * @param lost         {@code expected - successful - deadLettered}, measured from the edge
 * @param peakBacklog  highest normalized backlog (consumer-group lag) observed during the run
 */
public record ScenarioResult(
    String backend,
    String scenario,
    long expected,
    long successful,
    long deadLettered,
    long lost,
    long peakBacklog
) {

  /** Renders the result as a Markdown table row for the findings document. */
  public String toMarkdownRow() {
    return String.format("| %s | %s | %d | %d | %d | %d | %d |",
        backend, scenario, expected, successful, deadLettered, lost, peakBacklog);
  }
}
