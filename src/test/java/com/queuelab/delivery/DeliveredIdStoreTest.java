package com.queuelab.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Contract tests for {@link DeliveredIdStore}: a key is delivered only once recorded. */
class DeliveredIdStoreTest {

  @Test
  void keyIsNotDeliveredUntilRecorded() {
    DeliveredIdStore store = new DeliveredIdStore();

    assertThat(store.wasDelivered("k1")).isFalse();
    store.recordDelivered("k1");
    assertThat(store.wasDelivered("k1")).isTrue();
  }

  @Test
  void recordingSameKeyTwiceKeepsItDelivered() {
    DeliveredIdStore store = new DeliveredIdStore();

    store.recordDelivered("k1");
    store.recordDelivered("k1");

    assertThat(store.wasDelivered("k1")).isTrue();
  }

  @Test
  void distinctKeysAreIndependent() {
    DeliveredIdStore store = new DeliveredIdStore();

    store.recordDelivered("k1");

    assertThat(store.wasDelivered("k1")).isTrue();
    assertThat(store.wasDelivered("k2")).isFalse();
  }
}
