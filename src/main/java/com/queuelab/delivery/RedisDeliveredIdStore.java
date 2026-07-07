package com.queuelab.delivery;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

/**
 * Redis-backed {@link DeliveredIdStore}: durable idempotency that survives worker restarts.
 *
 * <p>DESIGN INTENT: the set of delivered idempotency keys lives in Redis rather than process memory, so
 * a redelivery of an already-succeeded message is suppressed even after the worker crashes and
 * restarts. A bounded TTL on each key is appropriate — keys only need to outlive the redelivery window,
 * so the dedup set does not grow without bound.
 */
public final class RedisDeliveredIdStore implements DeliveredIdStore {

  private final JedisPool jedisPool;

  public RedisDeliveredIdStore(String host, int port) {
    this.jedisPool = new JedisPool(host, port);
  }

  @Override
  public boolean wasDelivered(String idempotencyKey) {
    try (Jedis jedis = jedisPool.getResource()) {
      return jedis.exists(idempotencyKey);
    }
  }

  @Override
  public void recordDelivered(String idempotencyKey) {
    try (Jedis jedis = jedisPool.getResource()) {
      jedis.setex(idempotencyKey, 300, "1");
    }
  }

  @Override
  public void close() {
    jedisPool.close();
  }
}
