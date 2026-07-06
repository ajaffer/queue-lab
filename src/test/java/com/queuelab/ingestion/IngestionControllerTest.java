package com.queuelab.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.queuelab.bus.HandlerResult;
import com.queuelab.bus.MessageBus;
import com.queuelab.bus.SubscriberId;
import com.queuelab.bus.SubscriptionOptions;
import com.queuelab.codec.JsonCodec;
import com.queuelab.domain.Event;
import com.queuelab.pipeline.Topics;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

/**
 * Contract tests for {@code POST /events}: valid requests are accepted and published to the events
 * topic; malformed requests are rejected. Publication is verified through the bus contract (a real
 * capturing subscriber), not by asserting interactions on a mock.
 */
@SpringBootTest
@AutoConfigureMockMvc
class IngestionControllerTest {

  private static final JsonCodec<Event> EVENT_CODEC = new JsonCodec<>(Event.class);

  @Autowired
  private MockMvc mockMvc;

  @Autowired
  private MessageBus bus;

  @Test
  void validEvent_isAcceptedAndPublishedToEventsTopic() throws Exception {
    List<Event> published = captureEvents();

    mockMvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON).content(
            "{\"userId\":\"u1\",\"eventType\":\"signup\",\"payload\":\"{}\",\"fanOut\":10}"))
        .andExpect(status().isAccepted())
        .andExpect(jsonPath("$.eventId").isNotEmpty());

    assertThat(published).hasSize(1);
    Event event = published.get(0);
    assertThat(event.userId()).isEqualTo("u1");
    assertThat(event.eventType()).isEqualTo("signup");
    assertThat(event.fanOut()).isEqualTo(10);
    assertThat(event.eventId()).isNotBlank();
  }

  @Test
  void blankUserId_isRejected() throws Exception {
    mockMvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON).content(
            "{\"userId\":\"\",\"eventType\":\"signup\",\"fanOut\":10}"))
        .andExpect(status().isBadRequest());
  }

  @Test
  void nonPositiveFanOut_isRejected() throws Exception {
    mockMvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON).content(
            "{\"userId\":\"u1\",\"eventType\":\"signup\",\"fanOut\":0}"))
        .andExpect(status().isBadRequest());
  }

  private List<Event> captureEvents() {
    List<Event> published = new ArrayList<>();
    bus.subscribe(Topics.EVENTS, SubscriberId.of("ingestion-test-" + published.hashCode()),
        attempt -> {
          published.add(EVENT_CODEC.decode(attempt.envelope().payload()));
          return HandlerResult.ACK;
        }, SubscriptionOptions.defaults());
    return published;
  }
}
