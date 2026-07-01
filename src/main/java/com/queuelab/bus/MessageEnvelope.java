package com.queuelab.bus;

import java.time.Instant;
import java.util.Map;

/**
 * A backend-neutral message as carried across a bus crossing.
 *
 * <p>The envelope keeps the identity and routing metadata every backend needs while hiding
 * backend-specific concepts (offsets, receipt handles, sequence numbers). {@code messageId} is
 * stable so duplicates and loss can be measured from the edge.
 *
 * @param messageId    stable, unique identifier for this message
 * @param partitionKey key used by partitioned/sharded backends to co-locate related messages
 * @param orderingKey  optional key requesting per-key ordering where the backend supports it
 * @param payload      opaque message body
 * @param createdAt    time the message was created, used as the origin for latency measurement
 * @param attributes   backend-neutral string metadata carried alongside the payload
 */
public record MessageEnvelope(
    String messageId,
    String partitionKey,
    String orderingKey,
    byte[] payload,
    Instant createdAt,
    Map<String, String> attributes
) {

  public MessageEnvelope {
    partitionKey = partitionKey == null ? messageId : partitionKey;
    orderingKey = orderingKey == null ? "" : orderingKey;
    payload = payload == null ? new byte[0] : payload;
    attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
  }

  /**
   * Creates an envelope with the partition key defaulted to the message id, no ordering key, and
   * no attributes — the common shape for fan-out deliveries.
   */
  public static MessageEnvelope of(String messageId, byte[] payload, Instant createdAt) {
    return new MessageEnvelope(messageId, messageId, "", payload, createdAt, Map.of());
  }
}