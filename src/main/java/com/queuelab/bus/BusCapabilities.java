package com.queuelab.bus;

/**
 * Static, declared semantics of a backend, independent of any measured run.
 *
 * <p>The harness keeps these promises separate from measured behavior: capabilities describe what a
 * backend claims to support, while {@link BusStats} and the result ledger describe what actually
 * happened. Callers consult capabilities to decide, for example, whether lag-based autoscaling or
 * native deduplication is meaningful for a backend.
 *
 * @param durable                                      messages survive broker restart
 * @param replayable                                   past messages can be re-read within retention
 * @param supportsOrderingKey                          per-key ordering can be requested
 * @param supportsNativeDelay                          publish delay is honored by the backend
 * @param supportsDeadLetterQueue                      exhausted messages route to a DLQ natively
 * @param supportsNativeDeduplication                  repeat {@code messageId}s are suppressed
 * @param supportsTransactionalConsumeTransformProduce consume-transform-produce can commit atomically
 */
public record BusCapabilities(
    boolean durable,
    boolean replayable,
    boolean supportsOrderingKey,
    boolean supportsNativeDelay,
    boolean supportsDeadLetterQueue,
    boolean supportsNativeDeduplication,
    boolean supportsTransactionalConsumeTransformProduce
) {

  /** Starts a builder with every capability defaulting to {@code false}. */
  public static Builder builder() {
    return new Builder();
  }

  /** Fluent builder for {@link BusCapabilities}; avoids error-prone positional boolean arguments. */
  public static final class Builder {
    private boolean durable;
    private boolean replayable;
    private boolean supportsOrderingKey;
    private boolean supportsNativeDelay;
    private boolean supportsDeadLetterQueue;
    private boolean supportsNativeDeduplication;
    private boolean supportsTransactionalConsumeTransformProduce;

    public Builder durable(boolean value) {
      this.durable = value;
      return this;
    }

    public Builder replayable(boolean value) {
      this.replayable = value;
      return this;
    }

    public Builder supportsOrderingKey(boolean value) {
      this.supportsOrderingKey = value;
      return this;
    }

    public Builder supportsNativeDelay(boolean value) {
      this.supportsNativeDelay = value;
      return this;
    }

    public Builder supportsDeadLetterQueue(boolean value) {
      this.supportsDeadLetterQueue = value;
      return this;
    }

    public Builder supportsNativeDeduplication(boolean value) {
      this.supportsNativeDeduplication = value;
      return this;
    }

    public Builder supportsTransactionalConsumeTransformProduce(boolean value) {
      this.supportsTransactionalConsumeTransformProduce = value;
      return this;
    }

    public BusCapabilities build() {
      return new BusCapabilities(durable, replayable, supportsOrderingKey, supportsNativeDelay,
          supportsDeadLetterQueue, supportsNativeDeduplication,
          supportsTransactionalConsumeTransformProduce);
    }
  }
}