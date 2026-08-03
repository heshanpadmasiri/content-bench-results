package tokenbench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class AppTest {

    private static String route(String json) {
        return App.selectBackend(json.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void ordersRouteToOrdersBackend() {
        assertEquals(App.ORDERS_BACKEND,
                route("{\"messageType\":\"order\",\"id\":\"order-1042\",\"payload\":{\"amount\":42}}"));
    }

    @Test
    void invoicesRouteToInvoicesBackend() {
        assertEquals(App.INVOICES_BACKEND, route("{\"messageType\":\"invoice\",\"id\":\"invoice-73\"}"));
    }

    @Test
    void unknownMessageTypeIsRejected() {
        assertNull(route("{\"messageType\":\"shipment\"}"));
    }

    @Test
    void missingMessageTypeIsRejected() {
        assertNull(route("{\"id\":\"x\"}"));
    }

    @Test
    void nonStringMessageTypeIsRejected() {
        assertNull(route("{\"messageType\":123}"));
    }

    @Test
    void nonObjectIsRejected() {
        assertNull(route("[1,2,3]"));
        assertNull(route("\"order\""));
    }

    @Test
    void invalidJsonIsRejected() {
        assertNull(route("{not json"));
        assertNull(route(""));
        assertNull(route("{\"messageType\":\"order\""));
    }
}
