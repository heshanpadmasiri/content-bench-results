package tokenbench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Unit tests for the message validation logic. These do not require the database or the
 * downstream endpoint to be running.
 */
class AppTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static String validate(String json) throws Exception {
        JsonNode root = MAPPER.readTree(json);
        Method m = App.class.getDeclaredMethod("validate", JsonNode.class);
        m.setAccessible(true);
        return (String) m.invoke(null, root);
    }

    private static JsonNode parseStrict(String json) throws Exception {
        Method m = App.class.getDeclaredMethod("parseStrict", byte[].class);
        m.setAccessible(true);
        try {
            return (JsonNode) m.invoke(null, (Object) json.getBytes());
        } catch (java.lang.reflect.InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }

    @Test
    void strictParseAcceptsSingleValue() throws Exception {
        assertNotNull(parseStrict("{\"user\":{\"id\":\"user-1042\"}}"));
    }

    @Test
    void strictParseRejectsTrailingContent() {
        org.junit.jupiter.api.Assertions.assertThrows(java.io.IOException.class,
                () -> parseStrict("{\"user\":{\"id\":\"user-1042\"}} {}"));
    }

    @Test
    void acceptsValidMessage() throws Exception {
        assertNull(validate("{\"user\":{\"id\":\"user-1\",\"name\":\"Ada\"},\"payload\":{\"a\":1}}"));
    }

    @Test
    void rejectsMissingUser() throws Exception {
        assertNotNull(validate("{\"payload\":{\"a\":1}}"));
    }

    @Test
    void rejectsMissingUserId() throws Exception {
        assertNotNull(validate("{\"user\":{\"name\":\"Ada\"}}"));
    }

    @Test
    void rejectsEmptyUserId() throws Exception {
        assertNotNull(validate("{\"user\":{\"id\":\"\"}}"));
    }

    @Test
    void rejectsNonTextualUserId() throws Exception {
        assertNotNull(validate("{\"user\":{\"id\":123}}"));
    }

    @Test
    void rejectsTopLevelAddress() throws Exception {
        assertNotNull(validate("{\"user\":{\"id\":\"user-1\"},\"address\":{\"city\":\"X\"}}"));
    }

    @Test
    void rejectsNestedUserAddress() throws Exception {
        assertNotNull(validate("{\"user\":{\"id\":\"user-1\",\"address\":{\"city\":\"X\"}}}"));
    }

    @Test
    void rejectsNonObjectBody() throws Exception {
        assertNotNull(validate("[1,2,3]"));
    }
}
