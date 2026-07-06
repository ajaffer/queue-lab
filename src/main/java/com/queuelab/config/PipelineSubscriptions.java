package com.queuelab.config;

import com.queuelab.bus.MessageBus;
import com.queuelab.bus.SubscriberId;
import com.queuelab.bus.SubscriptionOptions;
import com.queuelab.delivery.DeliveryWorker;
import com.queuelab.fanout.FanOutService;
import com.queuelab.pipeline.Topics;
import jakarta.annotation.PostConstruct;
import org.springframework.stereotype.Component;

/**
 * Subscribes the pipeline handlers to their topics at startup: the fan-out service consumes the
 * events topic, the delivery workers consume the deliveries topic. This is the glue that turns the
 * beans into a running pipeline; it is the one Spring-lifecycle-aware piece, kept out of the domain.
 */
@Component
public final class PipelineSubscriptions {

  private final MessageBus bus;
  private final FanOutService fanOutService;
  private final DeliveryWorker deliveryWorker;

  public PipelineSubscriptions(MessageBus bus, FanOutService fanOutService,
      DeliveryWorker deliveryWorker) {
    this.bus = bus;
    this.fanOutService = fanOutService;
    this.deliveryWorker = deliveryWorker;
  }

  @PostConstruct
  void subscribe() {
    bus.subscribe(Topics.EVENTS, SubscriberId.of("fan-out"), fanOutService,
        SubscriptionOptions.defaults());
    bus.subscribe(Topics.DELIVERIES, SubscriberId.of("delivery-workers"), deliveryWorker,
        SubscriptionOptions.defaults());
  }
}
