package tokenbench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class AppTest {

    @Test
    void portIsConfigured() {
        assertEquals(60537, App.PORT);
    }

    @Test
    void downstreamUrlIsConfigured() {
        assertTrue(App.DOWNSTREAM_URL.endsWith("/enriched-messages"));
    }
}
