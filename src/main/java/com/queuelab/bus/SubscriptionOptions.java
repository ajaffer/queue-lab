package com.queuelab.bus;

import java.time.Duration;

/**
 * Options governing how a subscription consumes and retries messages.
 *
 * @param maxDeliveryAttempts total delivery attempts before a repeatedly-retried message is
 *                            dead-lettered; must be at least 1
 * @param ackDeadline         time a handler has to acknowledge an attempt before redelivery
 */
public record SubscriptionOptions(int maxDeliveryAttempts, Duration ackDeadline) {

  private static final Duration DEFAULT_ACK_DEADLINE = Duration.ofSeconds(30);

  public SubscriptionOptions {
    if (maxDeliveryAttempts < 1) {
      throw new IllegalArgumentException("maxDeliveryAttempts must be >= 1");
    }
    ackDeadline = ackDeadline == null ? DEFAULT_ACK_DEADLINE : ackDeadline;
  }

  /** Default options: up to 3 attempts and a 30-second ack deadline. */
  public static SubscriptionOptions defaults() {
    return new SubscriptionOptions(3, DEFAULT_ACK_DEADLINE);
  }

  /** Default options with an explicit maximum number of delivery attempts. */
  public static SubscriptionOptions withMaxAttempts(int maxDeliveryAttempts) {
    return new SubscriptionOptions(maxDeliveryAttempts, DEFAULT_ACK_DEADLINE);
  }
}