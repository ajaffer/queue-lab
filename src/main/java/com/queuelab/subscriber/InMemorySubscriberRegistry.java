package com.queuelab.subscriber;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory {@link SubscriberRegistry} that synthesizes deterministic subscriber ids to fill any
 * gap between registered subscribers and the requested fan-out.
 *
 * <p>Synthetic ids are stable across calls (of the form {@code <userId>-sub-<index>}) so expected
 * deliveries can be reproduced when measuring loss and duplicates.
 */
public final class InMemorySubscriberRegistry implements SubscriberRegistry {

  private final Map<String, List<String>> subscribersByUser = new ConcurrentHashMap<>();

  @Override
  public List<String> subscribersFor(String userId, int requestedFanOut) {
    if (requestedFanOut <= 0) {
      return List.of();
    }
    List<String> registered = subscribersByUser.getOrDefault(userId, List.of());
    List<String> result = new ArrayList<>(requestedFanOut);
    for (int i = 0; i < requestedFanOut; i++) {
      result.add(i < registered.size() ? registered.get(i) : synthesize(userId, i));
    }
    return List.copyOf(result);
  }

  @Override
  public void addSubscribers(String userId, List<String> subscriberIds) {
    subscribersByUser.merge(userId, List.copyOf(subscriberIds), InMemorySubscriberRegistry::concat);
  }

  private static List<String> concat(List<String> existing, List<String> added) {
    List<String> combined = new ArrayList<>(existing.size() + added.size());
    combined.addAll(existing);
    combined.addAll(added);
    return List.copyOf(combined);
  }

  private static String synthesize(String userId, int index) {
    return userId + "-sub-" + index;
  }
}