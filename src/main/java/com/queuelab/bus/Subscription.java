package com.queuelab.bus;

/**
 * Handle to an active subscription, returned by
 * {@link MessageBus#subscribe(String, SubscriberId, MessageHandler, SubscriptionOptions)}.
 *
 * <p>Once {@link #unsubscribe()} is called the subscription stops receiving deliveries; its
 * accumulated {@link BusStats} remain observable so a run's outcomes can still be read afterward.
 */
public interface Subscription {

  /** The topic this subscription consumes from. */
  String topic();

  /** The subscriber this subscription belongs to. */
  SubscriberId subscriberId();

  /** Whether the subscription is still receiving deliveries. */
  boolean active();

  /** Stops further deliveries to this subscription; safe to call more than once. */
  void unsubscribe();
}