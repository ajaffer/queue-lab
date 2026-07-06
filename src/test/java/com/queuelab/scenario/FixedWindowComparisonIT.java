package com.queuelab.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.TestImages;
import com.queuelab.bus.kafka.KafkaMessageBus;
import com.queuelab.bus.redis.RedisPubSubMessageBus;
import com.queuelab.load.Scenario;
import com.queuelab.load.ScenarioResult;
import com.queuelab.load.ScenarioRunner;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Apples-to-apples comparison: the <em>identical</em> slow-consumer load, measured on Redis and Kafka
 * at the same fixed wall-clock window. This is the fair version of the load-suite table — the same
 * shortfall means opposite things: on Redis it is permanent loss (nothing to recover from), on Kafka
 * it is recoverable backlog (still in the durable log). Measuring at a fixed instant (rather than at
 * settle) is what lets both use the same load without Kafka needing minutes to fully drain.
 */
@Testcontainers(disabledWithoutDocker = true)
class FixedWindowComparisonIT {

  private static final int FAN_OUT = 4000;
  private static final Duration WORKER_DELAY = Duration.ofMillis(100);
  private static final Duration WINDOW = Duration.ofSeconds(30);

  @Container
  private static final GenericContainer<?> REDIS =
      new GenericContainer<>(TestImages.REDIS)
          .withExposedPorts(6379)
          .withCommand("redis-server", "--client-output-buffer-limit", "pubsub 16kb 0 0");

  @Container
  private static final KafkaContainer KAFKA =
      new KafkaContainer(TestImages.KAFKA).withStartupTimeout(Duration.ofSeconds(180));

  @Test
  void identicalLoad_redisLosesPermanently_kafkaHoldsAsBacklog() {
    ScenarioRunner runner = new ScenarioRunner();
    Scenario scenario = Scenario.slowConsumer(FAN_OUT, WORKER_DELAY);

    ScenarioResult redis;
    try (RedisPubSubMessageBus bus =
        new RedisPubSubMessageBus(REDIS.getHost(), REDIS.getFirstMappedPort())) {
      redis = runner.runFor(bus, scenario, WINDOW);
    }
    ScenarioResult kafka;
    try (KafkaMessageBus bus = new KafkaMessageBus(KAFKA.getBootstrapServers())) {
      kafka = runner.runFor(bus, scenario, WINDOW);
    }

    System.out.println(redis.toMarkdownRow());
    System.out.println(kafka.toMarkdownRow());

    assertThat(redis.permanentLoss()).isGreaterThan(0);
    assertThat(redis.recoverableBacklog()).isZero();
    assertThat(kafka.permanentLoss()).isZero();
    assertThat(kafka.recoverableBacklog()).isGreaterThan(0);
  }
}
