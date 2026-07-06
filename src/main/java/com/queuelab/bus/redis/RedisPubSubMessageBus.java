package com.queuelab.bus.redis;

import com.queuelab.bus.MessageBus;
import com.queuelab.bus.Subscription;
import com.queuelab.bus.DeliveryAttempt;
import com.queuelab.bus.SubscriberId;
import com.queuelab.bus.SubscriptionOptions;
import com.queuelab.bus.BusStats;
import com.queuelab.bus.BusCapabilities;
import com.queuelab.bus.MessageHandler;
import com.queuelab.bus.HandlerResult;
import com.queuelab.bus.MessageEnvelope;
import com.queuelab.bus.PublishOptions;
import com.queuelab.bus.PublishReceipt;
import com.queuelab.codec.JsonCodec;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPubSub;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Redis Pub/Sub {@link MessageBus} adapter: best-effort push with no durable backlog.
 *
 * <p>DESIGN INTENT: Redis Pub/Sub is fire-and-forget. A message published to a channel is delivered
 * only to subscribers connected <em>at that moment</em> — there is no retention, replay, redelivery,
 * dead-letter path, or native deduplication. This is the intentional contrast with Kafka: under a
 * slow or absent consumer, Redis drops messages (measured as end-to-end loss in the result ledger),
 * whereas a durable log accumulates backlog without loss. Consequently a handler's {@code RETRY}/
 * {@code DLQ} result cannot be honored by the backend and is treated as a terminal ack; those
 * behaviors are gated off via {@link #capabilities()}.
 *
 * <p>Implementation note for the poll/subscribe model: {@code subscribe(...)} must block until the
 * Redis subscription is confirmed active before returning, so a message published immediately after
 * is not dropped.
 */
public final class RedisPubSubMessageBus implements MessageBus {

  private final JedisPool jedisPool;
  private final ExecutorService service;
  private final Clock clock;
  private final Map<String, Map<SubscriberId, Registration>> registrationsByTopic = new ConcurrentHashMap<>();

  private static final JsonCodec<MessageEnvelope> CODEC = new JsonCodec<>(MessageEnvelope.class);

  public RedisPubSubMessageBus(String host, int port, Clock clock) {
    this.clock = clock;
    this.jedisPool = new JedisPool(host, port);
    this.service = Executors.newCachedThreadPool();
  }

  public RedisPubSubMessageBus(String host, int port) {
    this(host, port, Clock.systemUTC());
  }

  @Override
  public PublishReceipt publish(String topic, MessageEnvelope envelope, PublishOptions options) {
    try(Jedis jedis = this.jedisPool.getResource()) {
      jedis.publish(topic, new String(CODEC.encode(envelope), StandardCharsets.UTF_8));
    }

    for (Registration registration : registrationsFor(topic)) {
      registration.stats.recordPublished();
    }

    return new PublishReceipt(envelope.messageId(), topic, true);
  }

  @Override
  public Subscription subscribe(String topic, SubscriberId subscriberId, MessageHandler handler,
      SubscriptionOptions options) {
    final Jedis jedis = this.jedisPool.getResource();
    final CountDownLatch ready = new CountDownLatch(1);
    MutableStats stats = new MutableStats();

    final JedisPubSub listener = new JedisPubSub() {
      @Override
      public void onSubscribe(String channel, int subscribedChannels) {
        ready.countDown();
      }

      @Override
      public void onMessage(String channel, String message) {
        MessageEnvelope env = CODEC.decode(message.getBytes(StandardCharsets.UTF_8));
        HandlerResult r = handler.handle(new DeliveryAttempt(env, 1, clock.instant(), Duration.ofSeconds(10)));
        stats.recordConsumed();
        if (r == HandlerResult.ACK) stats.recordAcknowledged();
      }
    };

    Future<?> future = service.submit(() -> {
      try(jedis) {
        jedis.subscribe(listener, topic);
      }
    });

    try {
      if (!ready.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("subscription did not become active");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }

    Registration registration = new Registration(topic, subscriberId, listener, stats, () -> removeRegistrationFor(topic, subscriberId));
    registrationsByTopic.computeIfAbsent(topic, k -> new ConcurrentHashMap<>()).put(subscriberId, registration);

    return registration;
  }

  private Collection<Registration> registrationsFor(String topic) {
    return registrationsByTopic.getOrDefault(topic, Map.of()).values();
  }


  private void removeRegistrationFor(String topic, SubscriberId subscriberId) {
    registrationsByTopic.getOrDefault(topic, Map.of()).remove(subscriberId);
  }

  @Override
  public BusStats stats(String topic, SubscriberId subscriberId) {
    Registration registration = registrationsByTopic.getOrDefault(topic, Map.of()).get(subscriberId);
    return (registration == null) ? BusStats.empty() : registration.stats.snapshot();
  }

  @Override
  public BusCapabilities capabilities() {
    return BusCapabilities.builder().build();
  }

  @Override
  public String backendName() {
    return "redis-pubsub";
  }

  @Override
  public void close() {
    service.shutdownNow();
    jedisPool.close();
  }

  private record Registration(String topic, SubscriberId subscriberId, JedisPubSub listener,
                              MutableStats stats, Runnable cleanup) implements Subscription {

    @Override
      public boolean active() {
        return listener.isSubscribed();
      }

      @Override
      public void unsubscribe() {
        listener.unsubscribe();
        cleanup.run();
      }
    }

  private static final class MutableStats {
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong consumed = new AtomicLong();
    private final AtomicLong acknowledged = new AtomicLong();

    private void recordPublished() {
      published.incrementAndGet();
    }

    private void recordConsumed() {
      consumed.incrementAndGet();
    }

    private void recordAcknowledged() {
      acknowledged.incrementAndGet();
    }

    private BusStats snapshot() {
      return new BusStats(published.get(), consumed.get(), acknowledged.get(), 0L,
              0L, 0L, 0L, 0L, 0.0);
    }
  }

}
