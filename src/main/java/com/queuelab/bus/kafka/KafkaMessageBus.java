package com.queuelab.bus.kafka;

import com.queuelab.bus.*;
import com.queuelab.codec.JsonCodec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Clock;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.kafka.clients.consumer.ConsumerConfig.*;
import static org.apache.kafka.clients.consumer.ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.*;

/**
 * Kafka {@link MessageBus} adapter over the raw {@code KafkaProducer}/{@code KafkaConsumer} clients:
 * a durable, replayable, partitioned log.
 *
 * <p>DESIGN INTENT: unlike Redis Pub/Sub, Kafka retains messages in a durable log, so a slow consumer
 * accumulates <em>backlog</em> (consumer-group lag) instead of losing messages — the log holds them
 * until the consumer catches up. The normalized backlog (log-end offset minus committed offset) is the
 * lag signal used later for autoscaling. This adapter deliberately uses the raw clients so offsets,
 * commits, the poll loop, and rebalances are explicit rather than hidden behind a framework.
 *
 * <p>Contract expectation for implementers: {@code subscribe(...)} must not return until the consumer
 * has joined its group and been assigned partitions, so a message published immediately afterward is
 * consumed rather than missed before assignment.
 */
public final class KafkaMessageBus implements MessageBus {

  private final String bootstrapServers;
  private final Clock clock;
  private final Producer<String, byte[]> producer;
  private final Map<String, Map<SubscriberId, Registration>> registrationsByTopic = new ConcurrentHashMap<>();
  private final ExecutorService service;

  private volatile boolean running = true;

  private static final JsonCodec<MessageEnvelope> CODEC = new JsonCodec<>(MessageEnvelope.class);

  public KafkaMessageBus(String bootstrapServers) {
    this(bootstrapServers, Clock.systemUTC());
  }

  public KafkaMessageBus(String bootstrapServers, Clock clock) {
    this.bootstrapServers = bootstrapServers;
    this.clock = clock;

    var props = new Properties();
    props.put(BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    this.producer = new KafkaProducer<>(props);
    this.service = Executors.newCachedThreadPool();
  }

  @Override
  public PublishReceipt publish(String topic, MessageEnvelope envelope, PublishOptions options) {
    this.producer.send(new ProducerRecord<>(topic, envelope.partitionKey(), CODEC.encode(envelope)));

    for (Registration registration : registrationsFor(topic)) {
      registration.stats.recordPublished();
    }
    return new PublishReceipt(envelope.messageId(), topic, true);
  }

  @Override
  public Subscription subscribe(String topic, SubscriberId subscriberId, MessageHandler handler,
      SubscriptionOptions options) {

    var props = new Properties();
    props.put(BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(GROUP_ID_CONFIG, subscriberId.value());
    props.put(KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    props.put(ENABLE_AUTO_COMMIT_CONFIG, false);
    props.put(AUTO_OFFSET_RESET_CONFIG, "earliest");

    MutableStats stats = new MutableStats();
    KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props);
    Runnable task = () -> {
      try {
        consumer.subscribe(List.of(topic));
        while (running) {
          var records = consumer.poll(Duration.ofMillis(200));
          for (var record : records) {
            stats.recordConsumed();
            MessageEnvelope env = CODEC.decode(record.value());
            HandlerResult r = handler.handle(
                new DeliveryAttempt(env, 1, clock.instant(), Duration.ofSeconds(1)));
            stats.recordAcknowledged();
            if (r == HandlerResult.ACK) {
              consumer.commitSync(Map.of(new TopicPartition(record.topic(), record.partition()),
                  new OffsetAndMetadata(record.offset() + 1)));
            }
            // TODO retry/DLQ
          }
          updateLag(consumer, stats);
        }
      } catch (WakeupException ignored) {
        /* expected on shutdown */
      } finally {
        consumer.close();
      }
    };

    this.service.submit(task);

    Registration registration = new Registration(topic, subscriberId, stats, consumer, () -> running, () -> {
      removeRegistrationFor(topic, subscriberId);
    });
    registrationsByTopic.computeIfAbsent(topic, k -> new ConcurrentHashMap<>()).put(subscriberId, registration);

    return registration;
  }

  private void updateLag(KafkaConsumer<String,byte[]> consumer, MutableStats stats) {
    Set<TopicPartition> assigned = consumer.assignment();
    if (assigned.isEmpty()) {
      stats.setBacklog(0);
      return;
    }

    Map<TopicPartition, Long> endOffsets = consumer.endOffsets(assigned);
    Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(assigned);
    long lag = 0;
    for (TopicPartition tp : assigned) {
      long end = endOffsets.getOrDefault(tp, 0L);
      OffsetAndMetadata offset = committed.get(tp);
      long committedOffset = (offset == null) ? 0L : offset.offset();
      lag += Math.max(0, end - committedOffset);
    }
    stats.setBacklog(lag);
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
    return BusCapabilities.builder()
        .durable(true)
        .replayable(true)
        .supportsOrderingKey(true)
        .build();
  }

  @Override
  public String backendName() {
    return "kafka";
  }

  @Override
  public void close() {
    running = false;
    for (Map<SubscriberId, Registration> topicMap : registrationsByTopic.values()) {
      for (Registration registration : topicMap.values()) {
        registration.consumer.wakeup();
      }
    }
    producer.close();
    service.shutdown();
    try {
      service.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private record Registration(String topic,
                              SubscriberId subscriberId,
                              MutableStats stats,
                              KafkaConsumer<String, byte[]> consumer,
                              Callable<Boolean> isActive,
                              Runnable cleanup) implements Subscription {

    @Override
    public boolean active() {
      try {
        return isActive.call();
      } catch (Exception e) {
        //TODO what is the right thing to do here?
        return false;
      }
    }

    @Override
    public void unsubscribe() {
      consumer.unsubscribe();
      consumer.close();
      cleanup.run();
    }
  }

  private static final class MutableStats {
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong consumed = new AtomicLong();
    private final AtomicLong acknowledged = new AtomicLong();
    private final AtomicLong backlog = new AtomicLong();

    private void setBacklog(long value) {
      backlog.set(value);
    }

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
              0L, 0L, 0L, backlog.get(), 0.0);
    }
  }
}
