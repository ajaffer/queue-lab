package com.queuelab.bus.memory;

import com.queuelab.bus.AbstractMessageBusContractTest;
import com.queuelab.bus.BusCapabilities;
import com.queuelab.bus.MessageBus;

/**
 * Runs the portable {@link AbstractMessageBusContractTest} against {@link InMemoryMessageBus} with
 * dead-letter and native-dedup capabilities enabled, so every capability-gated case executes. This
 * proves the shared contract before the same suite is pointed at real backends.
 */
class InMemoryMessageBusPortableContractTest extends AbstractMessageBusContractTest {

  @Override
  protected MessageBus newBus() {
    return new InMemoryMessageBus("in-memory-portable", BusCapabilities.builder()
        .supportsDeadLetterQueue(true)
        .supportsNativeDeduplication(true)
        .build());
  }
}
