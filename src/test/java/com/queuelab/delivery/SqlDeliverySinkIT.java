package com.queuelab.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.TestImages;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Demonstrates the atomic idempotent-write pattern against a real Postgres: a delivery is applied
 * exactly once, and — the clincher the check-then-act model can't guarantee — even under a burst of
 * concurrent redeliveries of the same key, exactly one call performs the effect.
 */
@Testcontainers(disabledWithoutDocker = true)
class SqlDeliverySinkIT {

  @Container
  private static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>(TestImages.POSTGRES);

  private SqlDeliverySink sink;

  @BeforeEach
  void setUp() {
    sink = new SqlDeliverySink(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    sink.createSchema();
  }

  @Test
  void firstDeliveryApplies_duplicateIsNoOp() {
    String key = "evt-1/sub-1";

    assertThat(sink.deliver(key, "d1")).isTrue();
    assertThat(sink.deliver(key, "d1")).isFalse();
  }

  @Test
  void concurrentDuplicates_applyExactlyOnce() throws Exception {
    String key = "evt-hot/sub-1";
    int racers = 16;
    ExecutorService pool = Executors.newFixedThreadPool(racers);
    CountDownLatch start = new CountDownLatch(1);
    AtomicInteger applied = new AtomicInteger();

    List<Future<?>> futures = new ArrayList<>();
    for (int i = 0; i < racers; i++) {
      futures.add(pool.submit(() -> {
        start.await();
        if (sink.deliver(key, "d")) {
          applied.incrementAndGet();
        }
        return null;
      }));
    }
    start.countDown();
    for (Future<?> future : futures) {
      future.get();
    }
    pool.shutdown();

    // Atomic INSERT ... ON CONFLICT: exactly one racer performed the effect.
    assertThat(applied.get()).isEqualTo(1);
  }
}
