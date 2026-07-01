package com.queuelab.bus;

/**
 * Consumer-supplied callback invoked once per {@link DeliveryAttempt}.
 *
 * <p>The returned {@link HandlerResult} is the sole signal the bus uses to decide acknowledgement,
 * redelivery, or dead-lettering, so implementations must be idempotent under redelivery.
 */
@FunctionalInterface
public interface MessageHandler {

  /** Processes a single delivery attempt and reports its terminal outcome. */
  HandlerResult handle(DeliveryAttempt attempt);
}