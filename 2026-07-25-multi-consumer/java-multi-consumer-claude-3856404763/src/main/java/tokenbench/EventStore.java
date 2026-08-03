package tokenbench;

import org.postgresql.util.PGobject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Types;

/**
 * Per-route access to the {@code fulfillment_events} table. Inserts are made
 * idempotent by {@code event_id} using {@code ON CONFLICT DO NOTHING}, so a
 * duplicate event leaves exactly one row. A single connection is maintained and
 * transparently reopened after a failure.
 */
public final class EventStore implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(EventStore.class);

    private static final String INSERT_SQL =
            "INSERT INTO fulfillment_events "
                    + "(event_id, order_id, occurred_at, customer_id, total_amount, currency, payload) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?) "
                    + "ON CONFLICT (event_id) DO NOTHING";

    private final Config.Route route;
    private Connection connection;

    public EventStore(Config.Route route) {
        this.route = route;
    }

    /** Opens and verifies the connection; used for startup readiness. */
    public synchronized void verifyConnection() throws Exception {
        Connection c = connection();
        try (PreparedStatement ps = c.prepareStatement("SELECT 1")) {
            ps.execute();
        }
    }

    private Connection connection() throws Exception {
        if (connection == null || connection.isClosed() || !connection.isValid(2)) {
            if (connection != null) {
                try {
                    connection.close();
                } catch (Exception ignore) {
                    // best effort
                }
            }
            connection = DriverManager.getConnection(route.jdbcUrl, Config.DB_USER, Config.DB_PASSWORD);
            connection.setAutoCommit(true);
        }
        return connection;
    }

    /**
     * Inserts the validated event with the complete raw event stored in the
     * {@code payload} jsonb column. Throws on any failure so the caller can
     * retry without advancing the Kafka offset.
     */
    public synchronized void insert(EventValidator.Result event, String rawJson) throws Exception {
        Connection c = connection();
        PGobject payload = new PGobject();
        payload.setType("jsonb");
        payload.setValue(rawJson);

        try (PreparedStatement ps = c.prepareStatement(INSERT_SQL)) {
            ps.setString(1, event.eventId);
            ps.setString(2, event.orderId);
            ps.setObject(3, event.occurredAt);
            ps.setString(4, event.customerId);
            ps.setBigDecimal(5, event.totalAmount);
            ps.setString(6, event.currency);
            ps.setObject(7, payload, Types.OTHER);
            ps.executeUpdate();
        } catch (Exception e) {
            // Drop the connection so the next attempt reconnects cleanly.
            closeQuietly();
            throw e;
        }
    }

    private void closeQuietly() {
        if (connection != null) {
            try {
                connection.close();
            } catch (Exception ignore) {
                // best effort
            }
            connection = null;
        }
    }

    @Override
    public synchronized void close() {
        closeQuietly();
    }
}
