package tokenbench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** Unit tests for event validation. */
public class AppTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void acceptsValidShipmentEvent() {
        String json = "{\"eventId\":\"evt-1\",\"orderId\":\"ORD-1\",\"occurredAt\":\"2025-03-08T10:15:30Z\","
                + "\"customerId\":\"CUS-1\",\"fulfillmentType\":\"shipment\",\"totalAmount\":129.90,"
                + "\"currency\":\"USD\",\"extra\":{\"k\":\"v\"}}";
        EventValidator.Result r = EventValidator.validate(b(json));
        assertTrue(r.valid, r.error);
        assertEquals(Config.Route.SHIPMENT, r.route);
        assertEquals("evt-1", r.eventId);
    }

    @Test
    void rejectsBadFulfillmentType() {
        String json = "{\"eventId\":\"evt-1\",\"orderId\":\"ORD-1\",\"occurredAt\":\"2025-03-08T10:15:30Z\","
                + "\"customerId\":\"CUS-1\",\"fulfillmentType\":\"warehouse\",\"totalAmount\":1,"
                + "\"currency\":\"USD\"}";
        assertFalse(EventValidator.validate(b(json)).valid);
    }

    @Test
    void rejectsNegativeAmountAndBadCurrency() {
        String neg = "{\"eventId\":\"e\",\"orderId\":\"o\",\"occurredAt\":\"2025-03-08T10:15:30Z\","
                + "\"customerId\":\"c\",\"fulfillmentType\":\"digital\",\"totalAmount\":-1,\"currency\":\"USD\"}";
        assertFalse(EventValidator.validate(b(neg)).valid);

        String cur = "{\"eventId\":\"e\",\"orderId\":\"o\",\"occurredAt\":\"2025-03-08T10:15:30Z\","
                + "\"customerId\":\"c\",\"fulfillmentType\":\"digital\",\"totalAmount\":1,\"currency\":\"usd\"}";
        assertFalse(EventValidator.validate(b(cur)).valid);
    }

    @Test
    void rejectsEmptyRequiredStringsAndBadTimestamp() {
        String empty = "{\"eventId\":\"\",\"orderId\":\"o\",\"occurredAt\":\"2025-03-08T10:15:30Z\","
                + "\"customerId\":\"c\",\"fulfillmentType\":\"digital\",\"totalAmount\":1,\"currency\":\"EUR\"}";
        assertFalse(EventValidator.validate(b(empty)).valid);

        String ts = "{\"eventId\":\"e\",\"orderId\":\"o\",\"occurredAt\":\"not-a-date\","
                + "\"customerId\":\"c\",\"fulfillmentType\":\"digital\",\"totalAmount\":1,\"currency\":\"EUR\"}";
        assertFalse(EventValidator.validate(b(ts)).valid);
    }

    @Test
    void rejectsNonObjectBody() {
        assertFalse(EventValidator.validate(b("[1,2,3]")).valid);
        assertFalse(EventValidator.validate(b("not json")).valid);
    }

    @Test
    void rejectsTrailingContentAfterJsonValue() {
        String trailing = "{\"eventId\":\"e\",\"orderId\":\"o\",\"occurredAt\":\"2025-01-01T00:00:00Z\","
                + "\"customerId\":\"c\",\"fulfillmentType\":\"shipment\",\"totalAmount\":1,\"currency\":\"USD\"} {}";
        assertFalse(EventValidator.validate(b(trailing)).valid);
    }
}
