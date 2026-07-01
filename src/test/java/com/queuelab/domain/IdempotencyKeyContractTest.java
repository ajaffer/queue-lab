package com.queuelab.domain;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Contract tests for the deterministic {@link IdempotencyKey#of(String, String)} function. */
class IdempotencyKeyContractTest {

  @Test
  void sameInputs_produceSameKey() {
    assertThat(IdempotencyKey.of("evt-1", "sub-1"))
        .isEqualTo(IdempotencyKey.of("evt-1", "sub-1"));
  }

  @Test
  void differentSubscriber_producesDifferentKey() {
    assertThat(IdempotencyKey.of("evt-1", "sub-1"))
        .isNotEqualTo(IdempotencyKey.of("evt-1", "sub-2"));
  }

  @Test
  void differentEvent_producesDifferentKey() {
    assertThat(IdempotencyKey.of("evt-1", "sub-1"))
        .isNotEqualTo(IdempotencyKey.of("evt-2", "sub-1"));
  }

  @Test
  void fieldBoundaryIsUnambiguous() {
    assertThat(IdempotencyKey.of("a", "bc")).isNotEqualTo(IdempotencyKey.of("ab", "c"));
  }

  @Test
  void keyValue_isNonBlank() {
    assertThat(IdempotencyKey.of("evt-1", "sub-1").value()).isNotBlank();
  }
}