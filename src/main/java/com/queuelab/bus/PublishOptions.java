package com.queuelab.bus;

import java.time.Duration;

/**
 * Per-publish options that request backend features where they are available.
 *
 * <p>Options are advisory: a backend that lacks a capability (see
 * {@link BusCapabilities#supportsNativeDelay()}) may ignore the corresponding option rather than
 * fail, keeping one workload runnable across heterogeneous backends.
 *
 * @param delay requested delay before the message becomes deliverable; {@link Duration#ZERO} for
 *              immediate delivery
 */
public record PublishOptions(Duration delay) {

  public PublishOptions {
    delay = delay == null ? Duration.ZERO : delay;
  }

  /** Options requesting immediate, undelayed delivery. */
  public static PublishOptions defaults() {
    return new PublishOptions(Duration.ZERO);
  }
}