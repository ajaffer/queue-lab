package com.queuelab.bus.redis;

import com.queuelab.TestImages;
import com.queuelab.bus.AbstractMessageBusContractTest;
import com.queuelab.bus.MessageBus;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Runs the portable {@link AbstractMessageBusContractTest} against a real Redis in a container.
 *
 * <p>The capability-gated cases (redelivery, dead-lettering, dedup) are skipped because Redis
 * Pub/Sub does not claim those capabilities — leaving the best-effort delivery behaviors that Redis
 * must still honor. Skipped automatically when no Docker daemon is available.
 */
@Testcontainers(disabledWithoutDocker = true)
class RedisPubSubMessageBusContractIT extends AbstractMessageBusContractTest {

  @Container
  private static final GenericContainer<?> REDIS =
      new GenericContainer<>(TestImages.REDIS).withExposedPorts(6379);

  @Override
  protected MessageBus newBus() {
    return new RedisPubSubMessageBus(REDIS.getHost(), REDIS.getFirstMappedPort());
  }
}
