package tokenbench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * End-to-end flow tests for both claim-check services against mock downstream
 * backends. Uses the real Redis the benchmark provides on 127.0.0.1:53746; the
 * whole class is skipped if that Redis is not reachable so the build never
 * fails in an environment without it.
 */
class ClaimCheckFlowTest {

    private static final String REDIS_HOST = "127.0.0.1";
    private static final int REDIS_PORT = 53746;

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient CLIENT = HttpClient.newHttpClient();

    private static JedisPool pool;

    private HttpServer mockDownstream;
    private final AtomicReference<byte[]> lastReceived = new AtomicReference<>();
    private final AtomicInteger responseStatus = new AtomicInteger(200);
    private final AtomicReference<byte[]> responseBody = new AtomicReference<>("{\"ok\":true}".getBytes(StandardCharsets.UTF_8));

    @BeforeAll
    static void checkRedis() {
        boolean up;
        try (Jedis jedis = new Jedis(REDIS_HOST, REDIS_PORT)) {
            up = "PONG".equalsIgnoreCase(jedis.ping());
        } catch (Exception e) {
            up = false;
        }
        assumeTrue(up, "Redis not reachable on " + REDIS_HOST + ":" + REDIS_PORT + " - skipping flow tests");
        pool = new JedisPool(REDIS_HOST, REDIS_PORT);
    }

    @BeforeEach
    void startMock() throws IOException {
        mockDownstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mockDownstream.createContext("/", (HttpExchange ex) -> {
            lastReceived.set(ex.getRequestBody().readAllBytes());
            byte[] body = responseBody.get();
            ex.sendResponseHeaders(responseStatus.get(), body.length == 0 ? -1 : body.length);
            if (body.length > 0) {
                try (OutputStream os = ex.getResponseBody()) {
                    os.write(body);
                }
            }
            ex.close();
        });
        mockDownstream.start();
    }

    @AfterEach
    void stopMock() {
        if (mockDownstream != null) {
            mockDownstream.stop(0);
        }
    }

    private String mockUrl() {
        return "http://127.0.0.1:" + mockDownstream.getAddress().getPort() + "/x";
    }

    private static HttpResponse<String> post(int port, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/messages"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return CLIENT.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private static final String VALID_A = "{"
            + "\"userId\":\"user-1042\","
            + "\"userName\":\"Ada Lovelace\","
            + "\"userAddress\":{\"street\":\"12 Example Street\",\"city\":\"London\","
            + "\"state\":\"Greater London\",\"postalCode\":\"SW1A 1AA\",\"country\":\"GB\"},"
            + "\"deliveryAddress2\":{\"street\":\"500 Delivery Road\"},"
            + "\"extraField\":\"keep-me\"}";

    @Test
    void serviceA_happyPath_storesClaim_stripsUserId_forwards_and_returns202() throws Exception {
        responseStatus.set(200);
        ServiceA a = new ServiceA(0, pool, mockUrl());
        a.start();
        try {
            HttpResponse<String> resp = post(a.boundPort(), VALID_A);
            assertEquals(202, resp.statusCode());
            assertTrue(resp.body().isEmpty(), "202 must have empty body");

            JsonNode forwarded = MAPPER.readTree(lastReceived.get());
            assertFalse(forwarded.has("userId"), "userId must not be forwarded");
            assertTrue(forwarded.has("messageId"), "messageId must be added");
            String messageId = forwarded.get("messageId").asText();
            assertFalse(messageId.isEmpty());
            assertNotEqualsUserId(messageId);
            // extra fields preserved
            assertEquals("keep-me", forwarded.get("extraField").asText());
            assertEquals("Ada Lovelace", forwarded.get("userName").asText());
            assertEquals("500 Delivery Road",
                    forwarded.get("deliveryAddress2").get("street").asText());

            // claim stored with only the userId and a ~5 minute TTL
            try (Jedis jedis = pool.getResource()) {
                assertEquals("user-1042", jedis.get("claim:" + messageId));
                long ttl = jedis.ttl("claim:" + messageId);
                assertTrue(ttl > 240 && ttl <= 300, "TTL should be ~300s but was " + ttl);
                jedis.del("claim:" + messageId);
            }
        } finally {
            a.stop();
        }
    }

    private static void assertNotEqualsUserId(String messageId) {
        assertFalse(messageId.equals("user-1042"), "messageId must not equal userId");
        assertFalse(messageId.contains("user-1042"), "messageId must not be derived from userId");
    }

    @Test
    void serviceA_rejectsTrailingJson_with400_withoutContactingDownstream() throws Exception {
        ServiceA a = new ServiceA(0, pool, mockUrl());
        a.start();
        try {
            HttpResponse<String> resp = post(a.boundPort(), VALID_A + " {}");
            assertEquals(400, resp.statusCode());
            assertNull(lastReceived.get(), "intermediary must not be contacted on malformed input");
        } finally {
            a.stop();
        }
    }

    @Test
    void serviceB_rejectsTrailingJson_with400() throws Exception {
        ServiceB b = new ServiceB(0, pool, mockUrl());
        b.start();
        try {
            HttpResponse<String> resp = post(b.boundPort(), "{\"messageId\":\"m1\"} garbage");
            assertEquals(400, resp.statusCode());
            assertNull(lastReceived.get(), "final endpoint must not be contacted on malformed input");
        } finally {
            b.stop();
        }
    }

    @Test
    void serviceA_relaysDownstream4xxStatusAndBody() throws Exception {
        responseStatus.set(422);
        responseBody.set("{\"error\":\"nope\"}".getBytes(StandardCharsets.UTF_8));
        ServiceA a = new ServiceA(0, pool, mockUrl());
        a.start();
        try {
            HttpResponse<String> resp = post(a.boundPort(), VALID_A);
            assertEquals(422, resp.statusCode());
            assertEquals("{\"error\":\"nope\"}", resp.body());
        } finally {
            a.stop();
        }
    }

    @Test
    void serviceA_returns502WhenIntermediaryUnreachable() throws Exception {
        // Point at a port with nothing listening.
        ServiceA a = new ServiceA(0, pool, "http://127.0.0.1:1/claimed-messages");
        a.start();
        try {
            HttpResponse<String> resp = post(a.boundPort(), VALID_A);
            assertEquals(502, resp.statusCode());
        } finally {
            a.stop();
        }
    }

    @Test
    void serviceB_happyPath_restoresUserId_forwards_deletesClaim_returns202() throws Exception {
        responseStatus.set(200);
        String messageId = "message-test-" + boundNonce();
        try (Jedis jedis = pool.getResource()) {
            jedis.setex("claim:" + messageId, 300, "user-9999");
        }
        String payload = "{\"messageId\":\"" + messageId + "\",\"userName\":\"Ada\",\"keep\":\"yes\"}";

        ServiceB b = new ServiceB(0, pool, mockUrl());
        b.start();
        try {
            HttpResponse<String> resp = post(b.boundPort(), payload);
            assertEquals(202, resp.statusCode());
            assertTrue(resp.body().isEmpty());

            JsonNode forwarded = MAPPER.readTree(lastReceived.get());
            assertFalse(forwarded.has("messageId"), "messageId must be removed");
            assertEquals("user-9999", forwarded.get("userId").asText(), "userId restored");
            assertEquals("yes", forwarded.get("keep").asText());

            try (Jedis jedis = pool.getResource()) {
                assertNull(jedis.get("claim:" + messageId), "claim must be deleted after 2xx");
            }
        } finally {
            b.stop();
        }
    }

    @Test
    void serviceB_retainsClaim_andRelays_whenDownstreamFails() throws Exception {
        responseStatus.set(500);
        responseBody.set("boom".getBytes(StandardCharsets.UTF_8));
        String messageId = "message-test-" + boundNonce();
        try (Jedis jedis = pool.getResource()) {
            jedis.setex("claim:" + messageId, 300, "user-keep");
        }
        String payload = "{\"messageId\":\"" + messageId + "\"}";

        ServiceB b = new ServiceB(0, pool, mockUrl());
        b.start();
        try {
            HttpResponse<String> resp = post(b.boundPort(), payload);
            assertEquals(500, resp.statusCode());
            assertEquals("boom", resp.body());
            try (Jedis jedis = pool.getResource()) {
                assertEquals("user-keep", jedis.get("claim:" + messageId), "claim retained after failure");
                jedis.del("claim:" + messageId);
            }
        } finally {
            b.stop();
        }
    }

    @Test
    void serviceB_returns502_andRetainsClaim_whenUnreachable() throws Exception {
        String messageId = "message-test-" + boundNonce();
        try (Jedis jedis = pool.getResource()) {
            jedis.setex("claim:" + messageId, 300, "user-keep2");
        }
        ServiceB b = new ServiceB(0, pool, "http://127.0.0.1:1/deliveries");
        b.start();
        try {
            HttpResponse<String> resp = post(b.boundPort(), "{\"messageId\":\"" + messageId + "\"}");
            assertEquals(502, resp.statusCode());
            try (Jedis jedis = pool.getResource()) {
                assertEquals("user-keep2", jedis.get("claim:" + messageId), "claim retained when unreachable");
                jedis.del("claim:" + messageId);
            }
        } finally {
            b.stop();
        }
    }

    @Test
    void serviceB_returns404_whenClaimMissing() throws Exception {
        ServiceB b = new ServiceB(0, pool, mockUrl());
        b.start();
        try {
            HttpResponse<String> resp = post(b.boundPort(), "{\"messageId\":\"does-not-exist-" + boundNonce() + "\"}");
            assertEquals(404, resp.statusCode());
            assertNull(lastReceived.get(), "final endpoint must not be contacted on 404");
        } finally {
            b.stop();
        }
    }

    /** Deterministic-ish nonce without Math.random / clock, unique per mock port. */
    private long boundNonce() {
        return mockDownstream.getAddress().getPort();
    }
}
