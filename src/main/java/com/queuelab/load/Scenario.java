package com.queuelab.load;

import java.time.Duration;

/**
 * A load scenario: fan one event out into {@code fanOut} per-subscriber deliveries, each drained by a
 * worker that takes {@code workerDelay} to process. The same scenario is run unchanged against every
 * backend so their behavior is directly comparable.
 *
 * @param name       human-readable scenario name (appears in results)
 * @param fanOut     number of deliveries the event expands into
 * @param workerDelay simulated per-delivery processing time (zero for a fast consumer)
 */
public record Scenario(String name, int fanOut, Duration workerDelay) {

  /** A steady scenario with a fast consumer — the "does it work and stay stable" baseline. */
  public static Scenario baseline(int fanOut) {
    return new Scenario("baseline", fanOut, Duration.ZERO);
  }

  /** A scenario whose consumer is slow enough to fall behind the fan-out burst. */
  public static Scenario slowConsumer(int fanOut, Duration workerDelay) {
    return new Scenario("slow-consumer", fanOut, workerDelay);
  }
}
