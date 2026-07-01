package com.queuelab.subscriber;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Contract tests for {@link SubscriberRegistry}, exercised through {@link InMemorySubscriberRegistry}. */
class SubscriberRegistryContractTest {

  @Test
  void synthesizesUpToFanOut_whenNoneRegistered() {
    SubscriberRegistry registry = new InMemorySubscriberRegistry();

    List<String> subscribers = registry.subscribersFor("user-1", 5);

    assertThat(subscribers).hasSize(5).doesNotHaveDuplicates();
  }

  @Test
  void subscribersFor_isDeterministicAcrossCalls() {
    SubscriberRegistry registry = new InMemorySubscriberRegistry();

    assertThat(registry.subscribersFor("user-1", 4))
        .isEqualTo(registry.subscribersFor("user-1", 4));
  }

  @Test
  void includesRegisteredThenSynthesizesRemainder() {
    SubscriberRegistry registry = new InMemorySubscriberRegistry();
    registry.addSubscribers("user-1", List.of("alice", "bob"));

    List<String> subscribers = registry.subscribersFor("user-1", 5);

    assertThat(subscribers).hasSize(5);
    assertThat(subscribers).startsWith("alice", "bob");
  }

  @Test
  void fanOutSmallerThanRegistered_returnsRequestedCount() {
    SubscriberRegistry registry = new InMemorySubscriberRegistry();
    registry.addSubscribers("user-1", List.of("alice", "bob", "carol"));

    assertThat(registry.subscribersFor("user-1", 2)).containsExactly("alice", "bob");
  }

  @Test
  void nonPositiveFanOut_returnsEmpty() {
    SubscriberRegistry registry = new InMemorySubscriberRegistry();

    assertThat(registry.subscribersFor("user-1", 0)).isEmpty();
  }
}