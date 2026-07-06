package com.queuelab.bus.kafka;

import com.queuelab.TestImages;
import com.queuelab.bus.AbstractMessageBusContractTest;
import com.queuelab.bus.MessageBus;
import java.time.Duration;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Runs the portable {@link AbstractMessageBusContractTest} against a real Kafka in a container.
 *
 * <p>Kafka is durable, so as the adapter grows to support redelivery and dead-lettering, the
 * capability-gated cases (retry, exhaustion, DLQ) will begin to run here — the opposite of Redis,
 * where they stay skipped. A generous startup timeout tolerates slow KRaft broker startup on
 * resource-constrained machines. Skipped automatically when no Docker daemon is available.
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaMessageBusContractIT extends AbstractMessageBusContractTest {

  @Container
  private static final KafkaContainer KAFKA =
      new KafkaContainer(TestImages.KAFKA).withStartupTimeout(Duration.ofSeconds(180));

  @Override
  protected MessageBus newBus() {
    return new KafkaMessageBus(KAFKA.getBootstrapServers());
  }
}
