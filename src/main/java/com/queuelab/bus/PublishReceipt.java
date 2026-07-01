package com.queuelab.bus;

/**
 * Result of a publish call.
 *
 * <p>{@code accepted} is {@code false} when the backend refused to enqueue the message — for
 * example when native deduplication (see {@link BusCapabilities#supportsNativeDeduplication()})
 * suppressed a repeat of an already-seen {@code messageId}.
 *
 * @param messageId the published message's id
 * @param topic     the topic the message was published to
 * @param accepted  whether the backend enqueued the message for delivery
 */
public record PublishReceipt(String messageId, String topic, boolean accepted) {}