package com.queuelab.ledger;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Source of truth for measured delivery outcomes across a run.
 *
 * <p>Loss is measured from the edge, not from backend counters: fan-out records every delivery it
 * <em>expected</em> to produce, delivery workers record what actually <em>succeeded</em> or was
 * <em>dead-lettered</em>, and loss is the count of expected delivery ids that were neither
 * successfully delivered nor dead-lettered (the set difference
 * {@code expected \ (successful ∪ deadLettered)}). Because it is computed by set
 * membership rather than by subtracting counts, a success or dead-letter recorded for an id that was
 * never expected cannot mask a genuinely lost delivery, and loss can never go negative. Ids are held
 * in sets, so a redelivered attempt of the same id does not double-count.
 *
 * <p>Implementations must be safe for concurrent use: fan-out and many delivery workers write here
 * at the same time.
 */
public final class ResultLedger {
  private final Set<String> expected;
  private final Set<String> success;
  private final Set<String> deadLettered;
  private final ConcurrentMap<String, Integer> duplicatedCounts;

  public ResultLedger() {
    this.expected = ConcurrentHashMap.newKeySet();
    this.success = ConcurrentHashMap.newKeySet();
    this.deadLettered = ConcurrentHashMap.newKeySet();
    this.duplicatedCounts = new ConcurrentHashMap<>();
  }

  /** Records that fan-out created an expected delivery with this id. */
  public void recordExpected(String deliveryId) {
    expected.add(deliveryId);
  }

  /** Records a confirmed delivery; repeat ids for the same delivery are counted once. */
  public void recordSuccessful(String deliveryId) {
    success.add(deliveryId);
  }

  /** Records that a delivery was dead-lettered (explicit DLQ or exhausted retries). */
  public void recordDeadLettered(String deliveryId) {
    deadLettered.add(deliveryId);
  }

  /** Records a duplicate delivery attempt suppressed by idempotency. */
  public void recordDuplicate(String idempotencyKey) {
    duplicatedCounts.merge(idempotencyKey, 1, Integer::sum);
  }

  /** Returns a point-in-time snapshot; loss is the expected ids neither delivered nor dead-lettered. */
  public LedgerSnapshot snapshot() {
    long duplicates = duplicatedCounts.values().stream().mapToInt(Integer::intValue).sum();
    Set<String> lost = new HashSet<>(expected);
    lost.removeAll(success);
    lost.removeAll(deadLettered);
    return new LedgerSnapshot(expected.size(), success.size(), deadLettered.size(), duplicates, lost.size());
  }
}
