package tokenbench;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;

/**
 * Shared Jackson mapper. A single {@link ObjectMapper} instance is thread-safe once configured.
 */
final class Json {

    private Json() {
    }

    static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * Parse the request body as a single JSON value, rejecting empty input and any trailing content
     * after that value (e.g. {@code {...} {}}). Throws {@link IOException} for anything malformed so
     * callers can uniformly map failures onto HTTP 400.
     */
    static JsonNode parseStrict(byte[] body) throws IOException {
        try (JsonParser parser = MAPPER.getFactory().createParser(body)) {
            JsonNode node = MAPPER.readTree(parser);
            if (node == null || node.isMissingNode()) {
                throw new IOException("empty JSON input");
            }
            if (parser.nextToken() != null) {
                throw new IOException("trailing content after JSON value");
            }
            return node;
        }
    }

    /**
     * A JSON node is treated as a non-empty string only when it is textual and has at least one
     * non-whitespace character.
     */
    static boolean isNonEmptyString(JsonNode node) {
        return node != null && node.isTextual() && !node.asText().isBlank();
    }
}
