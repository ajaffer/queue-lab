package com.queuelab.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Portable contract every {@link DeliveredIdStore} implementation must satisfy, driven by
 * {@link #newStore()}. Durability (whether the store survives a restart) is not part of this shared
 * contract — it differs by implementation and is asserted in the per-implementation subclasses.
 *
 * <p>Each test uses a run-unique key prefix so implementations that share a durable backend across
 * tests do not collide.
 */
public abstract class DeliveredIdStoreContractTest {

  private String keyPrefix;
  private DeliveredIdStore store;

  /** A fresh store under test (a durable implementation shares its backend across instances). */
  protected abstract DeliveredIdStore newStore();

  @BeforeEach
  void setUp() {
    keyPrefix = UUID.randomUUID().toString();
    store = newStore();
  }

  @AfterEach
  void tearDown() throws Exception {
    store.close();
  }

  /** A test-unique key so runs sharing a durable backend do not collide. */
  protected final String key(String suffix) {
    return keyPrefix + ":" + suffix;
  }

  @Test
  void keyIsNotDeliveredUntilRecorded() {
    assertThat(store.wasDelivered(key("a"))).isFalse();
    store.recordDelivered(key("a"));
    assertThat(store.wasDelivered(key("a"))).isTrue();
  }

  @Test
  void recordingSameKeyTwiceKeepsItDelivered() {
    store.recordDelivered(key("a"));
    store.recordDelivered(key("a"));
    assertThat(store.wasDelivered(key("a"))).isTrue();
  }

  @Test
  void distinctKeysAreIndependent() {
    store.recordDelivered(key("a"));
    assertThat(store.wasDelivered(key("a"))).isTrue();
    assertThat(store.wasDelivered(key("b"))).isFalse();
  }
}
