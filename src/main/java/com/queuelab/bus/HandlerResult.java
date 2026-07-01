package com.queuelab.bus;

/**
 * Terminal outcome a {@link MessageHandler} reports for a single {@link DeliveryAttempt}.
 *
 * <p>The bus uses this to drive acknowledgement, redelivery, and dead-lettering. It deliberately
 * models more than publish/subscribe so that visibility timeouts, ack deadlines, and DLQs can be
 * represented uniformly across backends.
 */
public enum HandlerResult {

  /** Processing succeeded; the message is acknowledged and not redelivered. */
  ACK,

  /** Processing failed transiently; the bus should redeliver until attempts are exhausted. */
  RETRY,

  /** Processing failed permanently; the message is routed to the dead-letter path immediately. */
  DLQ
}