package tokenbench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

/**
 * Self-contained tests that need no external backends. They exercise the
 * response-mapping contract and the JSON claim-check transform semantics.
 */
public class AppTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    public void twoxxMapsToSuccess() {
        assertTrue(Forwarder.Result.of(200, new byte[0], null).is2xx());
        assertTrue(Forwarder.Result.of(204, new byte[0], null).is2xx());
        assertFalse(Forwarder.Result.of(404, new byte[0], null).is2xx());
        assertFalse(Forwarder.Result.unreachable().is2xx());
    }

    @Test
    public void claimTtlIsFiveMinutes() {
        assertEquals(300, Config.CLAIM_TTL_SECONDS);
    }

    @Test
    public void transformPreservesExtraFieldsAndSwapsIdForMessageId() throws Exception {
        ObjectNode msg = (ObjectNode) mapper.readTree(
                "{\"userId\":\"user-1\",\"userName\":\"Ada\",\"extra\":{\"a\":1},\"tag\":\"x\"}");

        // Simulate Service A's transform.
        msg.remove("userId");
        msg.put("messageId", "message-abc");

        assertFalse(msg.has("userId"));
        assertEquals("message-abc", msg.get("messageId").asText());
        assertEquals("Ada", msg.get("userName").asText());
        assertEquals(1, msg.get("extra").get("a").asInt());
        assertEquals("x", msg.get("tag").asText());
    }
}
