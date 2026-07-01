package com.queuelab.bus;

/**
 * Identity of a logical subscriber (consumer group) on a topic.
 *
 * <p>Modeled as a value type rather than a bare {@code String} so the contract cannot confuse a
 * subscriber with a topic or message id.
 *
 * @param value non-blank subscriber identifier
 */
public record SubscriberId(String value) {

  public SubscriberId {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException("subscriberId must not be blank");
    }
  }

  /** Creates a subscriber id from its string value. */
  public static SubscriberId of(String value) {
    return new SubscriberId(value);
  }
}