package com.queuelab.load;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.bus.memory.InMemoryMessageBus;
import org.junit.jupiter.api.Test;

/**
 * Runs the load suite against the in-memory bus — the fast, Docker-free control. The in-memory bus is
 * synchronous, so it has no backlog and never loses a delivery; this fixes the "the pipeline works"
 * baseline the real backends are compared against.
 */
class InMemoryLoadSuiteTest {

  private static final int FAN_OUT = 500;

  @Test
  void baseline_deliversEverythingWithNoLoss() {
    ScenarioResult result = new ScenarioRunner().run(new InMemoryMessageBus(), Scenario.baseline(FAN_OUT));
    System.out.println(result.toMarkdownRow());

    assertThat(result.expected()).isEqualTo(FAN_OUT);
    assertThat(result.successful()).isEqualTo(FAN_OUT);
    assertThat(result.lost()).isZero();
    assertThat(result.deadLettered()).isZero();
  }
}
