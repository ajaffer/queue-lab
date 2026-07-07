package com.queuelab.config;

import com.queuelab.bus.MessageBus;
import com.queuelab.bus.memory.InMemoryMessageBus;
import com.queuelab.bus.redis.RedisPubSubMessageBus;
import com.queuelab.delivery.DeliveredIdStore;
import com.queuelab.delivery.InMemoryDeliveredIdStore;
import com.queuelab.delivery.RedisDeliveredIdStore;
import com.queuelab.delivery.DeliveryOutcome;
import com.queuelab.delivery.DeliveryWorker;
import com.queuelab.delivery.Downstream;
import com.queuelab.fanout.FanOutService;
import com.queuelab.ledger.ResultLedger;
import com.queuelab.subscriber.InMemorySubscriberRegistry;
import com.queuelab.subscriber.SubscriberRegistry;
import java.time.Clock;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires the pipeline's shared beans. Domain classes stay framework-free — the Spring annotations live
 * here — so the same objects run unchanged under a test harness or a different backend.
 *
 * <p>The active backend is chosen by the {@code queue-lab.backend} property ({@code in-memory} by
 * default, or {@code redis}); Kafka joins later. The default {@link Downstream} always delivers; the
 * failure-rate/latency implementation used by load scenarios comes with the scenario runner.
 */
@Configuration
public class PipelineConfig {

  @Bean
  Clock clock() {
    return Clock.systemUTC();
  }

  @Bean
  MessageBus messageBus(
      @Value("${queue-lab.backend:in-memory}") String backend,
      @Value("${queue-lab.redis.host:localhost}") String redisHost,
      @Value("${queue-lab.redis.port:6379}") int redisPort) {
    return switch (backend) {
      case "in-memory" -> new InMemoryMessageBus();
      case "redis" -> new RedisPubSubMessageBus(redisHost, redisPort);
      default -> throw new IllegalArgumentException(
          "unknown queue-lab.backend '" + backend + "' (expected 'in-memory' or 'redis')");
    };
  }

  @Bean
  SubscriberRegistry subscriberRegistry() {
    return new InMemorySubscriberRegistry();
  }

  @Bean
  ResultLedger resultLedger() {
    return new ResultLedger();
  }

  @Bean
  DeliveredIdStore deliveredIdStore(
      @Value("${queue-lab.backend:in-memory}") String backend,
      @Value("${queue-lab.redis.host:localhost}") String redisHost,
      @Value("${queue-lab.redis.port:6379}") int redisPort) {
    // A durable store is needed with a real backend so idempotency survives a worker restart;
    // in-memory is fine for the default in-process backend.
    return "in-memory".equals(backend)
        ? new InMemoryDeliveredIdStore()
        : new RedisDeliveredIdStore(redisHost, redisPort);
  }

  @Bean
  Downstream downstream() {
    return (delivery, attemptNumber) -> DeliveryOutcome.DELIVERED;
  }

  @Bean
  FanOutService fanOutService(MessageBus bus, SubscriberRegistry registry, ResultLedger ledger,
      Clock clock) {
    return new FanOutService(bus, registry, ledger, clock);
  }

  @Bean
  DeliveryWorker deliveryWorker(DeliveredIdStore deliveredIds, ResultLedger ledger,
      Downstream downstream) {
    return new DeliveryWorker(deliveredIds, ledger, downstream);
  }
}
