package tokenbench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;

import org.junit.jupiter.api.Test;

/** Unit tests for the event schema validation (no external infrastructure). */
class AppTest {

    private static final String SHIPMENT = "{\"eventId\":\"evt-01JNX2T4A8FQ\",\"orderId\":\"ORD-2025-1042\","
            + "\"occurredAt\":\"2025-03-08T10:15:30Z\",\"customerId\":\"CUS-8821\","
            + "\"fulfillmentType\":\"shipment\",\"totalAmount\":129.90,\"currency\":\"USD\","
            + "\"destination\":{\"country\":\"US\",\"postalCode\":\"98101\"},"
            + "\"items\":[{\"sku\":\"SHOE-RUN-BLK-42\",\"quantity\":1}]}";

    @Test
    void parsesValidShipment() throws Exception {
        Event e = Event.parse(SHIPMENT);
        assertEquals("evt-01JNX2T4A8FQ", e.eventId);
        assertEquals(Route.SHIPMENT, e.route);
        assertEquals(0, new BigDecimal("129.90").compareTo(e.totalAmount));
        assertEquals("USD", e.currency);
        assertNotNull(e.occurredAt);
        assertEquals(SHIPMENT, e.rawJson);
    }

    @Test
    void routesByType() {
        assertEquals(Route.STORE_PICKUP, Route.byType("store_pickup"));
        assertEquals(Route.DIGITAL, Route.byType("digital"));
        assertEquals(null, Route.byType("unknown"));
    }

    @Test
    void rejectsUnknownFulfillmentType() {
        assertThrows(ValidationException.class, () -> Event.parse(
                "{\"eventId\":\"e\",\"orderId\":\"o\",\"occurredAt\":\"2025-03-08T10:15:30Z\","
                        + "\"customerId\":\"c\",\"fulfillmentType\":\"nope\",\"totalAmount\":1,\"currency\":\"USD\"}"));
    }

    @Test
    void rejectsNegativeAmount() {
        assertThrows(ValidationException.class, () -> Event.parse(
                "{\"eventId\":\"e\",\"orderId\":\"o\",\"occurredAt\":\"2025-03-08T10:15:30Z\","
                        + "\"customerId\":\"c\",\"fulfillmentType\":\"digital\",\"totalAmount\":-1,\"currency\":\"USD\"}"));
    }

    @Test
    void rejectsBadCurrency() {
        assertThrows(ValidationException.class, () -> Event.parse(
                "{\"eventId\":\"e\",\"orderId\":\"o\",\"occurredAt\":\"2025-03-08T10:15:30Z\","
                        + "\"customerId\":\"c\",\"fulfillmentType\":\"digital\",\"totalAmount\":1,\"currency\":\"usd\"}"));
    }

    @Test
    void rejectsEmptyEventId() {
        assertThrows(ValidationException.class, () -> Event.parse(
                "{\"eventId\":\"\",\"orderId\":\"o\",\"occurredAt\":\"2025-03-08T10:15:30Z\","
                        + "\"customerId\":\"c\",\"fulfillmentType\":\"digital\",\"totalAmount\":1,\"currency\":\"USD\"}"));
    }

    @Test
    void rejectsNonObject() {
        assertThrows(ValidationException.class, () -> Event.parse("[1,2,3]"));
        assertThrows(ValidationException.class, () -> Event.parse("not json"));
    }

    @Test
    void rejectsTrailingJson() {
        assertThrows(ValidationException.class, () -> Event.parse(SHIPMENT + " {}"));
    }

    @Test
    void rejectsBadTimestamp() {
        assertThrows(ValidationException.class, () -> Event.parse(
                "{\"eventId\":\"e\",\"orderId\":\"o\",\"occurredAt\":\"not-a-date\","
                        + "\"customerId\":\"c\",\"fulfillmentType\":\"digital\",\"totalAmount\":1,\"currency\":\"USD\"}"));
    }
}
