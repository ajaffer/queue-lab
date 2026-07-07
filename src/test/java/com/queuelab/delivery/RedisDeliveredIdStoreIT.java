package com.queuelab.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.TestImages;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Runs the {@link DeliveredIdStoreContractTest} against a real Redis, plus the durability guarantee the
 * in-memory store lacks: a fresh instance pointed at the same Redis (a restarted worker) still
 * remembers, so a post-crash redelivery is suppressed.
 */
@Testcontainers(disabledWithoutDocker = true)
class RedisDeliveredIdStoreIT extends DeliveredIdStoreContractTest {

  @Container
  private static final GenericContainer<?> REDIS =
      new GenericContainer<>(TestImages.REDIS).withExposedPorts(6379);

  @Override
  protected DeliveredIdStore newStore() {
    return new RedisDeliveredIdStore(REDIS.getHost(), REDIS.getFirstMappedPort());
  }

  @Test
  void freshInstanceRemembers() throws Exception {
    try (DeliveredIdStore first = newStore()) {
      first.recordDelivered(key("a"));
    }

    // A new store on the same Redis (a restarted worker) still remembers — durable dedup.
    try (DeliveredIdStore restarted = newStore()) {
      assertThat(restarted.wasDelivered(key("a"))).isTrue();
    }
  }
}
