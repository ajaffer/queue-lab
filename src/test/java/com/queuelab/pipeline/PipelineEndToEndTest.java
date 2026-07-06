package com.queuelab.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.queuelab.delivery.DeliveryOutcome;
import com.queuelab.delivery.Downstream;
import com.queuelab.ledger.LedgerSnapshot;
import com.queuelab.ledger.ResultLedger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

/**
 * End-to-end tests: {@code POST /events} drives ingestion → fan-out → delivery on the in-memory bus,
 * and the result ledger measures the outcome from the edge. The delivery behavior is swapped per test
 * via an overridable {@link Downstream}; ledger assertions use snapshot deltas because the ledger bean
 * accumulates across a shared context.
 */
@SpringBootTest
@AutoConfigureMockMvc
class PipelineEndToEndTest {

  private static final int FAN_OUT = 10;

  @Autowired
  private MockMvc mockMvc;

  @Autowired
  private ResultLedger ledger;

  @Test
  void allDelivered_recordsNoLoss() throws Exception {
    Behavior.DELEGATE.set((delivery, attempt) -> DeliveryOutcome.DELIVERED);
    LedgerSnapshot before = ledger.snapshot();

    postEvent();

    LedgerSnapshot after = ledger.snapshot();
    assertThat(after.expected() - before.expected()).isEqualTo(FAN_OUT);
    assertThat(after.uniqueSuccessful() - before.uniqueSuccessful()).isEqualTo(FAN_OUT);
    assertThat(after.lost() - before.lost()).isZero();
  }

  @Test
  void neverDelivered_isMeasuredAsLoss() throws Exception {
    Behavior.DELEGATE.set((delivery, attempt) -> DeliveryOutcome.RETRYABLE_FAILURE);
    LedgerSnapshot before = ledger.snapshot();

    postEvent();

    LedgerSnapshot after = ledger.snapshot();
    assertThat(after.expected() - before.expected()).isEqualTo(FAN_OUT);
    assertThat(after.uniqueSuccessful() - before.uniqueSuccessful()).isZero();
    assertThat(after.lost() - before.lost()).isEqualTo(FAN_OUT);
  }

  @Test
  void permanentFailures_areDeadLetteredNotLost() throws Exception {
    Behavior.DELEGATE.set((delivery, attempt) -> DeliveryOutcome.PERMANENT_FAILURE);
    LedgerSnapshot before = ledger.snapshot();

    postEvent();

    LedgerSnapshot after = ledger.snapshot();
    assertThat(after.deadLettered() - before.deadLettered()).isEqualTo(FAN_OUT);
    assertThat(after.lost() - before.lost()).isZero();
  }

  private void postEvent() throws Exception {
    mockMvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON).content(
            "{\"userId\":\"u1\",\"eventType\":\"signup\",\"fanOut\":" + FAN_OUT + "}"))
        .andExpect(status().isAccepted());
  }

  @TestConfiguration
  static class Behavior {
    private static final AtomicReference<Downstream> DELEGATE =
        new AtomicReference<>((delivery, attempt) -> DeliveryOutcome.DELIVERED);

    @Bean
    @Primary
    Downstream overridableDownstream() {
      return (delivery, attempt) -> DELEGATE.get().deliver(delivery, attempt);
    }
  }
}
