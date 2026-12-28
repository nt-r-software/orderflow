package dev.orderflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;

import dev.orderflow.fulfilment.OrderPlacedConsumer;
import dev.orderflow.outbox.Outbox;
import dev.orderflow.outbox.OutboxRelay;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** API, concurrency and outbox behaviour against real PostgreSQL and Kafka. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "orderflow.outbox.scheduled=false")
@Import(OrderFlowTest.Containers.class)
class OrderFlowTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Containers {
        @Bean
        @ServiceConnection
        PostgreSQLContainer postgres() {
            return new PostgreSQLContainer("postgres:17-alpine");
        }

        @Bean
        @ServiceConnection
        KafkaContainer kafka() {
            return new KafkaContainer("apache/kafka:4.2.1");
        }
    }

    @LocalServerPort int port;
    @Autowired JdbcClient jdbc;
    @Autowired OutboxRelay relay;
    @Autowired OrderPlacedConsumer consumer;
    @Autowired JsonMapper json;
    @SuppressWarnings("rawtypes")
    @MockitoSpyBean KafkaTemplate kafka;

    private final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void cleanSlate() {
        jdbc.sql("TRUNCATE picking_ticket, processed_event, outbox, order_line, orders").update();
        jdbc.sql("UPDATE stock SET available = 20").update();
    }

    @Test
    void placesAnOrderReservingStockAndRecordingTheEventTogether() {
        var response = order(newKey(), body("Ada", "TEE-SAND-M", 2));

        assertThat(response.statusCode()).isEqualTo(201);
        assertThat(json.readTree(response.body()).get("totalCents").asInt()).isEqualTo(3600);
        assertThat(stock("TEE-SAND-M")).isEqualTo(18);
        assertThat(count("outbox WHERE published_at IS NULL")).isEqualTo(1);
        assertThat(get("/api/orders").body()).contains("\"Ada\"");
    }

    @Test
    void repeatingAKeyReplaysAndReusingItForSomethingElseIsRejected() {
        String key = newKey();
        var first = order(key, body("Ada", "TEE-SAND-M", 1));
        var again = order(key, body("Ada", "TEE-SAND-M", 1));
        var different = order(key, body("Ada", "TEE-SAND-M", 3));

        assertThat(again.statusCode()).isEqualTo(200);
        assertThat(again.headers().firstValue("Idempotent-Replay")).contains("true");
        assertThat(id(again)).isEqualTo(id(first));
        assertThat(different.statusCode()).isEqualTo(422);
        assertThat(stock("TEE-SAND-M")).isEqualTo(19);
        assertThat(count("outbox")).isEqualTo(1);
    }

    @Test
    void oneShortLineRollsBackTheWholeOrderAndFreesTheKey() {
        jdbc.sql("UPDATE stock SET available = 1 WHERE sku = 'TEE-SAND-M'").update();
        String key = newKey();
        String two = """
                {"customerName":"Ada","lines":[{"sku":"CAP-CLAY-U","quantity":1},{"sku":"TEE-SAND-M","quantity":2}]}""";

        assertThat(order(key, two).statusCode()).isEqualTo(409);
        assertThat(stock("CAP-CLAY-U")).isEqualTo(20);
        assertThat(count("orders")).isZero();
        assertThat(count("outbox")).isZero();
        assertThat(order(key, body("Ada", "TEE-SAND-M", 1)).statusCode()).isEqualTo(201);
    }

    @Test
    void rejectsInvalidInput() {
        assertThat(order(newKey(), body("", "TEE-SAND-M", 1)).statusCode()).isEqualTo(400);
        assertThat(order(newKey(), body("Ada", "TEE-SAND-M", 0)).statusCode()).isEqualTo(400);
        assertThat(order(newKey(), "{\"customerName\":\"Ada\",\"lines\":[]}").statusCode()).isEqualTo(400);
        assertThat(order("short", body("Ada", "TEE-SAND-M", 1)).statusCode()).isEqualTo(400);
        assertThat(order(null, body("Ada", "TEE-SAND-M", 1)).statusCode()).isEqualTo(400);
        assertThat(order(newKey(), body("Ada", "NOPE", 1)).statusCode()).isEqualTo(422);
        assertThat(get("/api/orders/" + UUID.randomUUID()).statusCode()).isEqualTo(404);
        assertThat(count("orders")).isZero();
    }

    @Test
    void concurrentBuyersNeverOversell() throws Exception {
        jdbc.sql("UPDATE stock SET available = 5 WHERE sku = 'JKT-NAVY-M'").update();

        var statuses = race(20, i -> order(newKey(), body("Buyer " + i, "JKT-NAVY-M", 1)).statusCode());

        assertThat(statuses).filteredOn(s -> s == 201).hasSize(5);
        assertThat(statuses).filteredOn(s -> s == 409).hasSize(15);
        assertThat(stock("JKT-NAVY-M")).isZero();
        assertThat(count("outbox")).isEqualTo(5);
    }

    @Test
    void concurrentRetriesOfOneKeyCreateOneOrder() throws Exception {
        String key = newKey();

        var statuses = race(10, i -> order(key, body("Ada", "TEE-INK-L", 1)).statusCode());

        assertThat(statuses).filteredOn(s -> s == 201).hasSize(1);
        assertThat(statuses).filteredOn(s -> s == 200).hasSize(9);
        assertThat(stock("TEE-INK-L")).isEqualTo(19);
        assertThat(count("orders")).isEqualTo(1);
    }

    @Test
    void eventSurvivesABrokerFailureThenReachesTheConsumerOnce() throws Exception {
        order(newKey(), body("Ada", "TEE-SAND-M", 1));
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")))
                .when(kafka).send(anyString(), org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());

        assertThat(relay.publishPending()).isZero();
        assertThat(count("outbox WHERE published_at IS NULL AND attempts = 1")).isEqualTo(1);

        org.mockito.Mockito.reset(kafka);
        assertThat(relay.publishPending()).isEqualTo(1);
        assertThat(relay.publishPending()).isZero();
        awaitCount("picking_ticket", 1);
    }

    @Test
    void redeliveredEventsAreIgnored() throws Exception {
        order(newKey(), body("Ada", "TEE-SAND-M", 1));
        String payload = jdbc.sql("SELECT payload FROM outbox").query(String.class).single();

        consumer.on(payload);
        consumer.on(payload);
        kafka.send(Outbox.TOPIC, "duplicate", payload).get();

        awaitCount("picking_ticket", 1);
        assertThat(count("processed_event")).isEqualTo(1);
    }

    @Test
    void servesTheSourceFilesQuotedByTheDesignPages() {
        assertThat(get("/source/src/main/java/dev/orderflow/orders/OrderService.java").body()).contains("snippet:place");
        assertThat(get("/source/.github/workflows/ci.yml").body()).contains("workflow_dispatch");
    }

    private interface Attempt {
        int run(int i) throws Exception;
    }

    private List<Integer> race(int threads, Attempt attempt) throws Exception {
        var start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(threads)) {
            List<Future<Integer>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                int n = i;
                futures.add(pool.submit(() -> {
                    start.await();
                    return attempt.run(n);
                }));
            }
            start.countDown();
            List<Integer> results = new ArrayList<>();
            for (var future : futures) {
                results.add(future.get());
            }
            return results;
        }
    }

    private void awaitCount(String from, int expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (count(from) < expected && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
        Thread.sleep(1000); // leave time for an unwanted second delivery
        assertThat(count(from)).isEqualTo(expected);
    }

    private static String newKey() {
        return UUID.randomUUID().toString();
    }

    private static String body(String name, String sku, int quantity) {
        return """
                {"customerName":"%s","lines":[{"sku":"%s","quantity":%d}]}""".formatted(name, sku, quantity);
    }

    private HttpResponse<String> order(String key, String body) {
        var request = HttpRequest.newBuilder(uri("/api/orders"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (key != null) {
            request.header("Idempotency-Key", key);
        }
        return send(request.build());
    }

    private HttpResponse<String> get(String path) {
        return send(HttpRequest.newBuilder(uri(path)).build());
    }

    private HttpResponse<String> send(HttpRequest request) {
        try {
            return http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (java.io.IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    private String id(HttpResponse<String> response) {
        JsonNode node = json.readTree(response.body());
        return node.get("id").asString();
    }

    private int stock(String sku) {
        return jdbc.sql("SELECT available FROM stock WHERE sku = ?").param(sku).query(Integer.class).single();
    }

    private int count(String from) {
        return jdbc.sql("SELECT count(*) FROM " + from).query(Integer.class).single();
    }
}
