package com.queuelab.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.TestImages;
import com.queuelab.bus.kafka.KafkaMessageBus;
import com.queuelab.load.Scenario;
import com.queuelab.load.ScenarioResult;
import com.queuelab.load.ScenarioRunner;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Load suite against real Kafka — the durable-log counterpart to {@link RedisLoadSuiteIT}. The same
 * slow-consumer run that makes Redis drop messages makes Kafka accumulate backlog (consumer-group lag)
 * and lose nothing: the log holds every delivery until the slow worker catches up.
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaLoadSuiteIT {

  private static final int FAN_OUT = 500;

  @Container
  private static final KafkaContainer KAFKA =
      new KafkaContainer(TestImages.KAFKA).withStartupTimeout(Duration.ofSeconds(180));

  @Test
  void baseline_deliversEverything() {
    ScenarioResult result = run(Scenario.baseline(FAN_OUT));
    assertThat(result.expected()).isEqualTo(FAN_OUT);
    assertThat(result.lost()).isZero();
  }

  @Test
  void slowConsumer_accumulatesBacklogButLosesNothing() {
    ScenarioResult result = run(Scenario.slowConsumer(FAN_OUT, Duration.ofMillis(50)));
    assertThat(result.expected()).isEqualTo(FAN_OUT);
    assertThat(result.successful()).isEqualTo(FAN_OUT);
    assertThat(result.lost()).isZero();
    assertThat(result.peakBacklog()).isGreaterThan(0);
  }

  private static ScenarioResult run(Scenario scenario) {
    try (KafkaMessageBus bus = new KafkaMessageBus(KAFKA.getBootstrapServers())) {
      ScenarioResult result = new ScenarioRunner().run(bus, scenario);
      System.out.println(result.toMarkdownRow());
      return result;
    }
  }
}
