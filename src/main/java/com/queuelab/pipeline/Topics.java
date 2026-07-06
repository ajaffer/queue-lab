package com.queuelab.pipeline;

/**
 * Names of the two intentional bus crossings in the fan-out pipeline.
 *
 * <p>{@link #EVENTS} decouples ingestion from fan-out; {@link #DELIVERIES} decouples fan-out from
 * delivery. Keeping these fixed makes the celebrity-fan-out case (one event to many deliveries)
 * visible without the ingestion path blocking on delivery.
 */
public final class Topics {

  /** Ingestion publishes events here; the fan-out service consumes them. */
  public static final String EVENTS = "events";

  /** The fan-out service publishes per-subscriber deliveries here; delivery workers consume them. */
  public static final String DELIVERIES = "deliveries";

  private Topics() {}
}
