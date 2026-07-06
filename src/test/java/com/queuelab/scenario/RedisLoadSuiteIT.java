package com.queuelab.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.TestImages;
import com.queuelab.bus.redis.RedisPubSubMessageBus;
import com.queuelab.load.Scenario;
import com.queuelab.load.ScenarioResult;
import com.queuelab.load.ScenarioRunner;
import java.time.Clock;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Load suite against real Redis Pub/Sub. Baseline (fast consumer) delivers everything, but the
 * slow-consumer run drops messages: Redis has no durable backlog, so once the slow subscriber's
 * server-side output buffer overflows Redis disconnects it and the rest is lost. A tight
 * {@code client-output-buffer-limit pubsub} makes the overflow happen in a small burst.
 */
@Testcontainers(disabledWithoutDocker = true)
class RedisLoadSuiteIT {

  private static final int FAN_OUT = 500;

  @Container
  private static final GenericContainer<?> REDIS =
      new GenericContainer<>(TestImages.REDIS)
          .withExposedPorts(6379)
          .withCommand("redis-server", "--client-output-buffer-limit", "pubsub 16kb 0 0");

  @Test
  void baseline_deliversEverything() {
    ScenarioResult result = run(Scenario.baseline(FAN_OUT));
    assertThat(result.expected()).isEqualTo(FAN_OUT);
    assertThat(result.lost()).isZero();
  }

  // Redis only drops once its output buffer overflows, which needs a burst big enough to overwhelm it
  // decisively (a smaller/slower burst just drains and can be mistaken for pending-at-timeout). This is
  // larger than the Kafka suite, whose durable log makes even a small slow burst legible. The measured
  // loss is inherently nondeterministic — a property of best-effort pub/sub. Documented in FINDINGS.md.
  private static final int SLOW_FAN_OUT = 4000;

  @Test
  void slowConsumer_losesMessages() {
    ScenarioResult result = run(Scenario.slowConsumer(SLOW_FAN_OUT, Duration.ofMillis(100)));
    assertThat(result.expected()).isEqualTo(SLOW_FAN_OUT);
    assertThat(result.successful()).isLessThan(SLOW_FAN_OUT);
    assertThat(result.lost()).isGreaterThan(0);
  }

  private static ScenarioResult run(Scenario scenario) {
    // Cap the settle window: Redis either drops fast (buffer overflow) or drains steadily; there is no
    // durable backlog to wait on, so a short timeout keeps the run bounded.
    ScenarioRunner runner =
        new ScenarioRunner(Clock.systemUTC(), Duration.ofSeconds(30), Duration.ofSeconds(3));
    try (RedisPubSubMessageBus bus =
        new RedisPubSubMessageBus(REDIS.getHost(), REDIS.getFirstMappedPort())) {
      ScenarioResult result = runner.run(bus, scenario);
      System.out.println(result.toMarkdownRow());
      return result;
    }
  }
}
