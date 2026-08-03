package tokenbench;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;

/**
 * Per-route persistence into the {@code fulfillment_events} table. Inserts are
 * idempotent on {@code event_id}: replaying an event leaves exactly one row.
 */
public final class EventStore {
    private static final String INSERT_SQL =
            "INSERT INTO fulfillment_events "
                    + "(event_id, order_id, occurred_at, customer_id, total_amount, currency, payload) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?::jsonb) "
                    + "ON CONFLICT (event_id) DO NOTHING";

    private final String jdbcUrl;
    private Connection connection;

    public EventStore(String jdbcUrl) {
        this.jdbcUrl = jdbcUrl;
    }

    private synchronized Connection connection() throws SQLException {
        if (connection == null || connection.isClosed()) {
            connection = DriverManager.getConnection(jdbcUrl, Config.DB_USER, Config.DB_PASSWORD);
            connection.setAutoCommit(true);
        }
        return connection;
    }

    /** Opens (or reuses) a connection and runs a trivial query to prove readiness. */
    public synchronized boolean verify() {
        try (Statement st = connection().createStatement()) {
            st.execute("SELECT 1");
            return true;
        } catch (SQLException e) {
            reset();
            return false;
        }
    }

    /**
     * Idempotently persist the event. Throws on any failure so the caller can
     * retry without committing the Kafka offset.
     */
    public synchronized void insert(EventValidator.ValidatedEvent ev) throws SQLException {
        try (PreparedStatement ps = connection().prepareStatement(INSERT_SQL)) {
            ps.setString(1, ev.eventId);
            ps.setString(2, ev.orderId);
            ps.setObject(3, ev.occurredAt);
            ps.setString(4, ev.customerId);
            ps.setBigDecimal(5, ev.totalAmount);
            ps.setString(6, ev.currency);
            ps.setObject(7, ev.rawPayload, Types.OTHER);
            ps.executeUpdate();
        } catch (SQLException e) {
            // Drop the connection so the next attempt establishes a fresh one.
            reset();
            throw e;
        }
    }

    private synchronized void reset() {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignore) {
                // best effort
            }
            connection = null;
        }
    }

    public synchronized void close() {
        reset();
    }
}
