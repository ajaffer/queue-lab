package com.queuelab.bus;

/**
 * The one messaging contract every backend adapter implements.
 *
 * <p>This port is intentionally richer than publish/subscribe: it models acknowledgement, retry,
 * dead-lettering, ack deadlines, and backend capabilities so that Kafka, Redis, SQS, Kinesis,
 * RabbitMQ, and Pub/Sub can run the <em>same</em> fan-out workload while their semantic differences
 * stay visible rather than being flattened away.
 *
 * <p>Delivery model is at-least-once wherever the backend supports redelivery; handlers must be
 * idempotent. Acknowledgement and retry are driven solely by the {@link HandlerResult} a
 * {@link MessageHandler} returns.
 */
public interface MessageBus extends AutoCloseable {

  /**
   * Publishes a message to a topic.
   *
   * @return a receipt whose {@link PublishReceipt#accepted()} is {@code false} if the backend
   *     refused the message (e.g. native deduplication suppressed a repeat {@code messageId})
   */
  PublishReceipt publish(String topic, MessageEnvelope envelope, PublishOptions options);

  /**
   * Registers a handler to consume a topic as the given subscriber.
   *
   * @return a handle that can stop deliveries via {@link Subscription#unsubscribe()}
   */
  Subscription subscribe(String topic, SubscriberId subscriberId, MessageHandler handler,
      SubscriptionOptions options);

  /**
   * Returns the measured counters for a {@code (topic, subscriber)} pair, or
   * {@link BusStats#empty()} if no such subscription is known.
   */
  BusStats stats(String topic, SubscriberId subscriberId);

  /** Returns the backend's declared, static capabilities. */
  BusCapabilities capabilities();

  /** Returns a stable, human-readable backend name (e.g. {@code "kafka"}, {@code "in-memory"}). */
  String backendName();
}