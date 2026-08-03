package tokenbench;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

class AppTest {

    private static boolean shouldAck(String json) {
        return App.shouldAck(json.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void positiveAmountIsAcked() {
        assertTrue(shouldAck("{\"messageId\":\"m1\",\"payload\":{\"amount\":42}}"));
    }

    @Test
    void zeroAmountIsAcked() {
        assertTrue(shouldAck("{\"messageId\":\"m1\",\"payload\":{\"amount\":0}}"));
    }

    @Test
    void negativeAmountIsRejected() {
        assertFalse(shouldAck("{\"messageId\":\"m1\",\"payload\":{\"amount\":-5}}"));
    }

    @Test
    void missingAmountIsRejected() {
        assertFalse(shouldAck("{\"messageId\":\"m1\",\"payload\":{}}"));
    }

    @Test
    void nonNumericAmountIsRejected() {
        assertFalse(shouldAck("{\"messageId\":\"m1\",\"payload\":{\"amount\":\"x\"}}"));
    }

    @Test
    void malformedJsonIsRejected() {
        assertFalse(shouldAck("{not json"));
        assertFalse(shouldAck(""));
    }
}
