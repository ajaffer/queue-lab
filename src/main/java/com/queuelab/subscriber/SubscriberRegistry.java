package com.queuelab.subscriber;

import java.util.List;

/**
 * Maps a {@code userId} to the subscribers an event fans out to.
 *
 * <p>For load testing the registry may synthesize subscribers from the requested fan-out rather
 * than requiring a large pre-seeded set, so celebrity fan-out can be driven without a database.
 */
public interface SubscriberRegistry {

  /**
   * Returns exactly {@code requestedFanOut} subscriber ids for a user, drawing on any registered
   * subscribers first and deterministically synthesizing the remainder. Returns an empty list when
   * {@code requestedFanOut} is not positive.
   */
  List<String> subscribersFor(String userId, int requestedFanOut);

  /** Registers additional explicit subscribers for a user. */
  void addSubscribers(String userId, List<String> subscriberIds);
}