package tokenbench;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * A single-threaded connection to one route's PostgreSQL database. Each
 * consumer owns its own {@code Db}; the connection is lazily (re)opened so a
 * transient outage is recovered on the next attempt.
 */
public final class Db {

    private static final String INSERT_SQL =
            "INSERT INTO fulfillment_events "
                    + "(event_id, order_id, occurred_at, customer_id, total_amount, currency, payload) "
                    + "VALUES (?, ?, ?, ?, ?, ?, CAST(? AS jsonb)) "
                    + "ON CONFLICT (event_id) DO NOTHING";

    private final String jdbcUrl;
    private Connection connection;

    public Db(String jdbcUrl) {
        this.jdbcUrl = jdbcUrl;
    }

    private synchronized Connection connection() throws SQLException {
        if (connection == null || connection.isClosed()) {
            connection = DriverManager.getConnection(jdbcUrl, Config.DB_USER, Config.DB_PASSWORD);
            connection.setAutoCommit(true);
        }
        return connection;
    }

    /** Opens the connection and runs a trivial query to confirm readiness. */
    public void verifyConnectivity() throws SQLException {
        try (Statement st = connection().createStatement()) {
            st.execute("SELECT 1");
        }
    }

    /**
     * Idempotently inserts an event. Using {@code event_id} as the primary key
     * with {@code ON CONFLICT DO NOTHING} guarantees a duplicate delivery leaves
     * exactly one row. Throws {@link SQLException} on failure so the caller can
     * retry without committing the Kafka offset.
     */
    public void insert(Event event) throws SQLException {
        try {
            doInsert(event);
        } catch (SQLException e) {
            // Drop a possibly-broken connection so the next attempt reconnects.
            closeQuietly();
            throw e;
        }
    }

    private void doInsert(Event event) throws SQLException {
        Connection conn = connection();
        try (PreparedStatement ps = conn.prepareStatement(INSERT_SQL)) {
            ps.setString(1, event.eventId);
            ps.setString(2, event.orderId);
            ps.setObject(3, event.occurredAt);
            ps.setString(4, event.customerId);
            ps.setBigDecimal(5, event.totalAmount);
            ps.setString(6, event.currency);
            ps.setString(7, event.rawJson);
            ps.executeUpdate();
        }
    }

    private synchronized void closeQuietly() {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignore) {
                // ignore
            }
            connection = null;
        }
    }

    public void close() {
        closeQuietly();
    }
}
