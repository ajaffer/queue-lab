package com.queuelab.codec;

import static org.assertj.core.api.Assertions.assertThat;

import com.queuelab.domain.Delivery;
import com.queuelab.domain.Event;
import java.time.Instant;
import org.junit.jupiter.api.Test;

/** Contract tests for {@link JsonCodec}: domain records survive an encode/decode round trip. */
class JsonCodecTest {

  @Test
  void eventRoundTrips() {
    JsonCodec<Event> codec = new JsonCodec<>(Event.class);
    Event event = new Event("evt-1", "user-1", "signup", "{\"k\":\"v\"}", 10,
        Instant.parse("2026-07-01T00:00:00Z"));

    assertThat(codec.decode(codec.encode(event))).isEqualTo(event);
  }

  @Test
  void deliveryRoundTrips() {
    JsonCodec<Delivery> codec = new JsonCodec<>(Delivery.class);
    Delivery delivery = new Delivery("del-1", "evt-1", "sub-1", "evt-1sub-1",
        Instant.parse("2026-07-01T00:00:00Z"));

    assertThat(codec.decode(codec.encode(delivery))).isEqualTo(delivery);
  }
}
