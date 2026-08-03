package tokenbench;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

/**
 * Basic sanity checks for configuration constants.
 */
class AppTest {

    @Test
    void serverListensOnExpectedPort() {
        assertEquals(60378, App.PORT);
    }

    @Test
    void downstreamUrlIsConfigured() {
        assertEquals("http://127.0.0.1:60380/enriched-messages", App.DOWNSTREAM_URL);
    }
}
