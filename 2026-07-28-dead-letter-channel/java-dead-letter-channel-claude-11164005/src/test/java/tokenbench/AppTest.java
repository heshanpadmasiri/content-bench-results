package tokenbench;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AppTest {

    private static boolean accepts(String json) {
        return App.accepts(json.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void positiveAmountIsAccepted() {
        assertTrue(accepts("{\"messageId\":\"m1\",\"payload\":{\"amount\":42}}"));
    }

    @Test
    void zeroAmountIsAccepted() {
        assertTrue(accepts("{\"messageId\":\"m2\",\"payload\":{\"amount\":0}}"));
    }

    @Test
    void negativeAmountIsRejected() {
        assertFalse(accepts("{\"messageId\":\"m3\",\"payload\":{\"amount\":-5}}"));
    }

    @Test
    void missingAmountIsRejected() {
        assertFalse(accepts("{\"messageId\":\"m4\",\"payload\":{}}"));
    }

    @Test
    void nonNumericAmountIsRejected() {
        assertFalse(accepts("{\"messageId\":\"m5\",\"payload\":{\"amount\":\"oops\"}}"));
    }

    @Test
    void malformedJsonIsRejected() {
        assertFalse(accepts("not json at all"));
    }

    @Test
    void missingPayloadIsRejected() {
        assertFalse(accepts("{\"messageId\":\"m6\"}"));
    }
}
