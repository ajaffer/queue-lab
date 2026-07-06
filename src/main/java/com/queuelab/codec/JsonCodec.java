package com.queuelab.codec;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;

/**
 * Serializes a domain object to and from the byte payload carried in a
 * {@link com.queuelab.bus.MessageEnvelope}.
 *
 * <p>The bus deals only in bytes so it stays domain-agnostic; application services own the codec
 * that turns an {@code Event} or {@code Delivery} into a payload and back. Encoding is UTF-8 JSON;
 * {@link java.time.Instant} fields serialize as ISO-8601 strings, and unknown properties are ignored
 * on read so a producer can add fields without breaking existing consumers.
 *
 * @param <T> the domain type this codec encodes and decodes
 */
public final class JsonCodec<T> {

  private final Class<T> type;
  private final ObjectMapper mapper;

  /** Creates a codec for {@code type} using a mapper configured for the harness's conventions. */
  public JsonCodec(Class<T> type) {
    this(type, defaultMapper());
  }

  /** Creates a codec for {@code type} using a caller-supplied mapper. */
  public JsonCodec(Class<T> type, ObjectMapper mapper) {
    this.type = type;
    this.mapper = mapper;
  }

  /** Encodes a value to its JSON byte payload. */
  public byte[] encode(T value) {
    try {
      return mapper.writeValueAsBytes(value);
    } catch (IOException e) {
      throw new CodecException("failed to encode " + type.getSimpleName(), e);
    }
  }

  /** Decodes a JSON byte payload back into a value of this codec's type. */
  public T decode(byte[] payload) {
    try {
      return mapper.readValue(payload, type);
    } catch (IOException e) {
      throw new CodecException("failed to decode " + type.getSimpleName(), e);
    }
  }

  private static ObjectMapper defaultMapper() {
    return new ObjectMapper()
        .registerModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
  }
}
