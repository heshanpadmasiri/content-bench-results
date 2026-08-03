package tokenbench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class AppTest {

    private static String classify(String json) {
        return App.classify(json.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void routesOrder() {
        assertEquals(App.ORDERS_BACKEND,
                classify("{\"messageType\":\"order\",\"id\":\"order-1042\",\"payload\":{\"amount\":42}}"));
    }

    @Test
    void routesInvoice() {
        assertEquals(App.INVOICES_BACKEND,
                classify("{\"messageType\":\"invoice\",\"id\":\"invoice-73\"}"));
    }

    @Test
    void rejectsUnknownMessageType() {
        assertNull(classify("{\"messageType\":\"shipment\"}"));
    }

    @Test
    void rejectsMissingMessageType() {
        assertNull(classify("{\"id\":\"x\"}"));
    }

    @Test
    void rejectsNonStringMessageType() {
        assertNull(classify("{\"messageType\":123}"));
    }

    @Test
    void rejectsNonObject() {
        assertNull(classify("[\"order\"]"));
        assertNull(classify("\"order\""));
    }

    @Test
    void rejectsInvalidJson() {
        assertNull(classify("{not json"));
        assertNull(classify(""));
        assertNull(classify("{\"messageType\":\"order\"} trailing"));
    }
}
