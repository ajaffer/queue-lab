package com.queuelab.ingestion;

import com.queuelab.bus.MessageBus;
import com.queuelab.bus.MessageEnvelope;
import com.queuelab.bus.PublishOptions;
import com.queuelab.codec.JsonCodec;
import com.queuelab.domain.Event;
import com.queuelab.pipeline.Topics;
import jakarta.validation.Valid;
import java.time.Clock;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Accepts events over HTTP and publishes them to the {@code events} topic.
 *
 * <p>Ingestion is deliberately thin: it validates the request, mints a stable {@code eventId} and
 * creation time, publishes one {@link Event} envelope, and returns {@code 202 Accepted}. It never
 * fans out or delivers synchronously — that is the downstream fan-out service's job, so a celebrity
 * event with a huge fan-out cannot block the request thread.
 */
@RestController
@RequestMapping("/events")
public final class IngestionController {

  private static final JsonCodec<Event> EVENT_CODEC = new JsonCodec<>(Event.class);

  private final MessageBus bus;
  private final Clock clock;

  public IngestionController(MessageBus bus, Clock clock) {
    this.bus = bus;
    this.clock = clock;
  }

  /** Ingests one event, publishes it to the events topic, and returns its minted id. */
  @PostMapping
  public ResponseEntity<EventAccepted> ingest(@Valid @RequestBody EventSpec spec) {
    Event event = toEvent(spec);
    bus.publish(Topics.EVENTS,
        MessageEnvelope.of(event.eventId(), EVENT_CODEC.encode(event), event.createdAt()),
        PublishOptions.defaults());
    return ResponseEntity.status(HttpStatus.ACCEPTED).body(new EventAccepted(event.eventId()));
  }

  private Event toEvent(EventSpec spec) {
    String payload = spec.payload() == null ? "" : spec.payload();
    return new Event(UUID.randomUUID().toString(), spec.userId(), spec.eventType(), payload,
        spec.fanOut(), clock.instant());
  }
}
