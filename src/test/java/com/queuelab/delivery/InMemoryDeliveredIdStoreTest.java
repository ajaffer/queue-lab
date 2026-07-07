package com.queuelab.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * Runs the {@link DeliveredIdStoreContractTest} against {@link InMemoryDeliveredIdStore}, plus the
 * durability gap that motivates a durable store: a fresh instance (simulating a worker restart) has
 * forgotten everything.
 */
class InMemoryDeliveredIdStoreTest extends DeliveredIdStoreContractTest {

  @Override
  protected DeliveredIdStore newStore() {
    return new InMemoryDeliveredIdStore();
  }

  @Test
  void freshInstanceDoesNotRemember() {
    new InMemoryDeliveredIdStore().recordDelivered(key("a"));

    // A new store (a restarted worker) has forgotten — in-memory dedup does not survive a crash.
    assertThat(new InMemoryDeliveredIdStore().wasDelivered(key("a"))).isFalse();
  }
}
