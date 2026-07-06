package com.queuelab.ledger;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Contract tests for {@link ResultLedger}: edge-measured expected/successful/dead-lettered/loss. */
class ResultLedgerTest {

  @Test
  void expectedButNotDelivered_isAllLost() {
    ResultLedger ledger = new ResultLedger();
    ledger.recordExpected("d1");
    ledger.recordExpected("d2");

    LedgerSnapshot snapshot = ledger.snapshot();
    assertThat(snapshot.expected()).isEqualTo(2);
    assertThat(snapshot.uniqueSuccessful()).isZero();
    assertThat(snapshot.lost()).isEqualTo(2);
  }

  @Test
  void allDelivered_hasNoLoss() {
    ResultLedger ledger = new ResultLedger();
    ledger.recordExpected("d1");
    ledger.recordExpected("d2");
    ledger.recordSuccessful("d1");
    ledger.recordSuccessful("d2");

    LedgerSnapshot snapshot = ledger.snapshot();
    assertThat(snapshot.uniqueSuccessful()).isEqualTo(2);
    assertThat(snapshot.lost()).isZero();
  }

  @Test
  void deadLettered_countsAsHandledNotLost() {
    ResultLedger ledger = new ResultLedger();
    ledger.recordExpected("d1");
    ledger.recordExpected("d2");
    ledger.recordSuccessful("d1");
    ledger.recordDeadLettered("d2");

    LedgerSnapshot snapshot = ledger.snapshot();
    assertThat(snapshot.deadLettered()).isEqualTo(1);
    assertThat(snapshot.lost()).isZero();
  }

  @Test
  void repeatedSuccessForSameDelivery_countsOnce() {
    ResultLedger ledger = new ResultLedger();
    ledger.recordExpected("d1");
    ledger.recordSuccessful("d1");
    ledger.recordSuccessful("d1");

    LedgerSnapshot snapshot = ledger.snapshot();
    assertThat(snapshot.uniqueSuccessful()).isEqualTo(1);
    assertThat(snapshot.lost()).isZero();
  }

  @Test
  void successForUnexpectedDelivery_cannotMaskLoss() {
    ResultLedger ledger = new ResultLedger();
    ledger.recordExpected("d1");
    ledger.recordSuccessful("never-expected");

    // Loss is a set difference, not count arithmetic: a success for an id that was never expected
    // does not cancel out the genuinely lost "d1". (Count-based loss would have wrongly reported 0.)
    LedgerSnapshot snapshot = ledger.snapshot();
    assertThat(snapshot.expected()).isEqualTo(1);
    assertThat(snapshot.lost()).isEqualTo(1);
  }

  @Test
  void deadLetterForUnexpectedDelivery_cannotMaskLoss() {
    ResultLedger ledger = new ResultLedger();
    ledger.recordExpected("d1");
    ledger.recordDeadLettered("never-expected");

    LedgerSnapshot snapshot = ledger.snapshot();
    assertThat(snapshot.lost()).isEqualTo(1);
  }

  @Test
  void duplicateAttempts_areCounted() {
    ResultLedger ledger = new ResultLedger();
    ledger.recordDuplicate("k1");
    ledger.recordDuplicate("k1");

    assertThat(ledger.snapshot().duplicates()).isEqualTo(2);
  }
}
