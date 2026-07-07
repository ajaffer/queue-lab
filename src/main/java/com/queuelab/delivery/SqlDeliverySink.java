package com.queuelab.delivery;


import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.DriverManager;

/**
 * A downstream delivery sink whose effect is an <em>atomic idempotent write</em> — the
 * {@code INSERT ... ON CONFLICT DO NOTHING} pattern.
 *
 * <p>DESIGN INTENT: this is the gold-standard alternative to the {@link DeliveredIdStore} model. There,
 * dedup is three separate steps — check {@code wasDelivered}, perform the effect, then
 * {@code recordDelivered} — with a crash window between the effect and the mark. Here the effect
 * <em>is</em> the dedup: inserting the delivery row keyed by the idempotency key. A duplicate conflicts
 * and does nothing, so the effect is applied <b>exactly once even under concurrent redelivery</b> — no
 * window, and no separate dedup store to keep durable. The trade-off is that it only works when the
 * business effect can be expressed as a single conditional write carrying the idempotency key.
 */
public final class SqlDeliverySink implements AutoCloseable {

  private final String jdbcUrl;
  private final String username;
  private final String password;

  public SqlDeliverySink(String jdbcUrl, String username, String password) {
    this.jdbcUrl = jdbcUrl;
    this.username = username;
    this.password = password;
  }

  /** Creates the table the sink writes to, with the idempotency key as the primary key. */
  public void createSchema() {
    String ddl = "CREATE TABLE IF NOT EXISTS applied_deliveries ("
        + "idempotency_key TEXT PRIMARY KEY, "
        + "delivery_id TEXT NOT NULL, "
        + "applied_at TIMESTAMPTZ NOT NULL DEFAULT now())";
    try (Connection connection = connection(); Statement statement = connection.createStatement()) {
      statement.execute(ddl);
    } catch (SQLException e) {
      throw new IllegalStateException("failed to create schema", e);
    }
  }

  /**
   * Applies a delivery exactly once.
   *
   * @return {@code true} if this call performed the delivery (first time); {@code false} if it was a
   *     duplicate that conflicted on the idempotency key and did nothing
   */
  public boolean deliver(String idempotencyKey, String deliveryId) {
    String sql = "INSERT INTO applied_deliveries (idempotency_key, delivery_id) VALUES (?, ?) "
            + "ON CONFLICT (idempotency_key) DO NOTHING";

    try (Connection connection = connection(); PreparedStatement statement = connection.prepareStatement(sql)) {
      statement.setString(1, idempotencyKey);
      statement.setString(2, deliveryId);
      return statement.executeUpdate() == 1;
    } catch (SQLException e) {
        throw new IllegalStateException("failed to apply delivery " + deliveryId, e);
    }
  }

  @Override
  public void close() {
    // Connections are opened per call via DriverManager; nothing long-lived to release.
  }

  private Connection connection() throws SQLException {
    return DriverManager.getConnection(jdbcUrl, username, password);
  }
}
